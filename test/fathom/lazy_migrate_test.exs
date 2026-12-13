defmodule Fathom.LazyMigrateTest do
  # Migrate-then-serve on checkout: a behind-HEAD shard is migrated inline before
  # it serves. Real shard machinery + storage + directory; not async.
  use Fathom.DataCase, async: false

  # These build fixtures by releasing versions with a capture template configured, which is
  # exactly the configuration `Migrator.release/6` warns about (novel tenants born empty).
  # The warning is correct here and not what these tests are about, so capture it: ExUnit
  # still prints captured logs when a test FAILS, so this hides noise without hiding signal.
  @moduletag :capture_log
  use Oban.Testing, repo: Fathom.Repo

  alias Fathom.{Directory, Migrator, ShardExecutor}
  alias Fathom.Migrator.ShardMigrationJob
  alias Fathom.Shard.{Connection, Storage}
  alias Fathom.Test.Env
  alias Filo.{Stmt, StmtResult}

  # `app_thing` as v1 creates it, with the declared types Hrana now carries.
  @thing_cols [%{name: "id", decltype: "INTEGER"}, %{name: "name", decltype: "TEXT"}]

  @v2_statements [
    "ALTER TABLE app_thing ADD COLUMN created_at TEXT",
    "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0002', 'now')"
  ]

  setup do
    shard = "lazy_#{System.unique_integer([:positive])}"
    Env.delete!(:migrate_on_touch)

    on_exit(fn ->
      for path <- Path.wildcard(Path.join(remote_dir(), "#{shard}*")), do: File.rm(path)

      for path <- Path.wildcard(Path.join([Fathom.Shard.data_dir(), "#{shard}*"])),
          do: File.rm(path)
    end)

    %{shard: shard}
  end

  defp seed_v1!(shard) do
    seed = Path.join(System.tmp_dir!(), "seedl_#{shard}_#{System.unique_integer([:positive])}.db")
    {:ok, conn} = Connection.open(seed)
    :ok = Connection.exec(conn, "CREATE TABLE app_thing (id INTEGER PRIMARY KEY, name TEXT)")
    :ok = Connection.exec(conn, "INSERT INTO app_thing (id, name) VALUES (1, 'alice')")

    :ok =
      Connection.exec(
        conn,
        "CREATE TABLE django_migrations (id INTEGER PRIMARY KEY, app TEXT, name TEXT, applied TEXT)"
      )

    :ok =
      Connection.exec(
        conn,
        "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0001', 'now')"
      )

    :ok = Connection.exec(conn, "PRAGMA user_version = 1")
    :ok = Connection.exec(conn, "PRAGMA wal_checkpoint(TRUNCATE)")
    Connection.close(conn)

    :ok = Storage.flush(shard, seed)
    for s <- ["", "-wal", "-shm"], do: File.rm(seed <> s)

    {:ok, _} = Directory.resolve(shard)
    {:ok, _} = Directory.cutover(shard, 1)
    :ok
  end

  defp exec(conn, sql), do: ShardExecutor.execute(conn, %Stmt{sql: sql, args: []})

  test "checkout migrates a behind-HEAD shard before serving", %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :inline)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    # HEAD is read from the TTL cache on the checkout path; force it fresh so the test
    # doesn't race the background refresh window (see Fathom.Migrator.HeadCache).
    Migrator.HeadCache.refresh()

    {:ok, conn} = ShardExecutor.open(shard)

    # The shard was migrated to v2 before serving.
    assert {:ok, %{schema_version: 2}} = Directory.get(shard)

    # And the connection serves v2 (new column present, original row preserved).
    assert {:ok, %StmtResult{rows: [[1, "alice", nil]]}} =
             exec(conn, "SELECT id, name, created_at FROM app_thing")

    ShardExecutor.close(conn)
  end

  # Round-2 #23 (the client-visible half): when HEAD drops on a yank, other nodes
  # read a stale-HIGH head from their TTL cache for up to one TTL. The lazy path
  # then targets the yanked version, gets {:error, {:unknown_version, _}}, and
  # pre-fix FAILED THE CLIENT CHECKOUT — for a shard that is perfectly healthy at
  # its old version, which is exactly what the fleet wants it to serve.
  test "a stale-high HEAD after a yank serves the old version instead of failing checkout",
       %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :inline)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    assert :ok = Migrator.yank(2)

    # Another node's stale cache window: HEAD still reads 2 for up to one TTL.
    pt_key = {Fathom.Migrator.HeadCache, :head}
    prev_head = :persistent_term.get(pt_key, 0)
    on_exit(fn -> :persistent_term.put(pt_key, prev_head) end)
    :persistent_term.put(pt_key, 2)

    {:ok, conn} = ShardExecutor.open(shard)

    # Served at the old version — no failure, no migration to the yanked target.
    assert {:ok, %{schema_version: 1}} = Directory.get(shard)
    assert {:ok, %StmtResult{cols: @thing_cols}} = exec(conn, "SELECT * FROM app_thing")

    ShardExecutor.close(conn)
  end

  test "with migrate-on-touch off, checkout serves the shard as-is", %{shard: shard} do
    # :migrate_on_touch stays unset (the :off default).
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)

    {:ok, conn} = ShardExecutor.open(shard)

    assert {:ok, %{schema_version: 1}} = Directory.get(shard)
    # No new column — the shard is still v1.
    assert {:ok, %StmtResult{cols: @thing_cols}} = exec(conn, "SELECT * FROM app_thing")

    ShardExecutor.close(conn)
  end

  # Expert review #40: the enqueue-on-touch (:async) middle mode — spot the laggard on checkout,
  # ENQUEUE its migration (deduped), and serve vN-1 THIS request (expand-contract makes that safe),
  # instead of either the up-to-an-hour stale window (:off) or the multi-second inline block
  # (:inline). The first request is not blocked; the tenant converges on the next job cycle.
  test "migrate_on_touch: :async enqueues the migration and serves vN-1 this request",
       %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :async)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    {:ok, conn} = ShardExecutor.open(shard)

    # Served as-is (v1) — the checkout did NOT block on the migration.
    assert {:ok, %{schema_version: 1}} = Directory.get(shard)
    assert {:ok, %StmtResult{cols: @thing_cols}} = exec(conn, "SELECT * FROM app_thing")

    # But the migration to HEAD was enqueued for the async rollout to converge it.
    assert_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard, target: 2})

    ShardExecutor.close(conn)
  end

  test "migrate_on_touch: :async does not enqueue for a shard already at HEAD", %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :async)
    seed_v1!(shard)
    # No release beyond v1 → HEAD is (at most) 1, the shard is not behind.
    Migrator.HeadCache.refresh()

    {:ok, conn} = ShardExecutor.open(shard)
    refute_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard})
    ShardExecutor.close(conn)
  end

  # Symptom (expert review 2026-10-10 #16): behind?/2 checked only the version, so a suspended or
  # quarantined (migration_failed) laggard read as "behind" on every touch: :async inserted a job
  # per checkout that cancels `:not_active`, and :inline ran a doomed migration and logged an ERROR
  # plus `inline_migrate_failed` telemetry on each cold touch. Invariant: only an `active` row is a
  # migrate-on-touch candidate.
  for mode <- [:async, :inline], status <- ["suspended", "migration_failed"] do
    test "migrate_on_touch: #{mode} ignores a #{status} laggard", %{shard: shard} do
      Application.put_env(:fathom, :migrate_on_touch, unquote(mode))
      seed_v1!(shard)
      {:ok, _} = Migrator.release(2, "v2", @v2_statements)
      Migrator.HeadCache.refresh()

      case unquote(status) do
        "suspended" -> {:ok, _} = Directory.suspend(shard)
        "migration_failed" -> {:ok, _} = Directory.mark_failed(shard)
      end

      test_pid = self()
      handler = "lazy-status-#{System.unique_integer([:positive])}"

      :telemetry.attach(
        handler,
        [:fathom, :migrator, :inline_migrate_failed],
        fn _, _, meta, _ -> send(test_pid, {:inline_failed, meta.shard_id}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      {:ok, conn} = ShardExecutor.open(shard)

      refute_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard})
      refute_received {:inline_failed, ^shard}
      assert {:ok, %{schema_version: 1, status: unquote(status)}} = Directory.get(shard)

      ShardExecutor.close(conn)
    end
  end

  # Expert review 2026-10-08 #16 (a): `:inline` read the directory unrescued on every checkout, so a
  # Postgres outage raised through `Shards.checkout/1` and failed every request on every shard —
  # while the rest of the data path is built never to fail on the directory. The sandbox in manual
  # mode with nothing checked out makes every Repo call raise, the same shape as an exhausted pool.
  test "migrate_on_touch: :inline still serves when the directory is unreachable", %{
    shard: shard
  } do
    Application.put_env(:fathom, :migrate_on_touch, :inline)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    Ecto.Adapters.SQL.Sandbox.mode(Fathom.Repo, :manual)

    result =
      try do
        ShardExecutor.open(shard)
      after
        :ok = Ecto.Adapters.SQL.Sandbox.checkout(Fathom.Repo)
        Ecto.Adapters.SQL.Sandbox.mode(Fathom.Repo, {:shared, self()})
      end

    assert {:ok, conn} = result, "a directory outage failed the checkout: #{inspect(result)}"
    assert {:ok, %StmtResult{cols: @thing_cols}} = exec(conn, "SELECT * FROM app_thing")
    ShardExecutor.close(conn)
  end

  # Expert review 2026-10-08 #16 (b): a laggard already OPEN here was drained inline on the next
  # checkout. With a stream still held, the drain held the coordinator `draining` — refusing that
  # checkout and every sibling's — for the whole drain window, then aborted `:busy` and failed the
  # checkout, on every new stream. An open shard is served and handed to the async rollout.
  test "migrate_on_touch: :inline serves a shard already open and enqueues its migration", %{
    shard: shard
  } do
    seed_v1!(shard)
    {:ok, held} = ShardExecutor.open(shard)
    on_exit(fn -> ShardExecutor.close(held) end)

    Application.put_env(:fathom, :migrate_on_touch, :inline)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    {us, result} = :timer.tc(fn -> ShardExecutor.open(shard) end)

    assert {:ok, conn} = result,
           "a second stream on an open laggard was refused: #{inspect(result)}"

    assert us < 2_000_000,
           "the second stream waited #{div(us, 1000)} ms — it sat behind an inline drain"

    assert {:ok, %{schema_version: 1}} = Directory.get(shard)
    assert_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard, target: 2})
    ShardExecutor.close(conn)
  end

  # The reserved capture template must NEVER be migrate-on-touched. Django migrates it directly, so
  # its directory stamp never advances and it always reads as a laggard — but replaying its own
  # captured DDL back onto itself is "already exists", and a drain racing an in-flight
  # `manage.py migrate` can drop the capture buffer and fork the fleet from the template.
  #
  # `Directory.laggard_query/1` already excluded it from the reconcile/rollout sweep (expert review
  # 2026-07-14 #8), but migrate-on-touch (#40) added a SECOND independent behind-HEAD check that
  # never inherited the exclusion — reopening the same bug through a different door. Caught by
  # running a real `manage.py migrate` against a stack with MIGRATE_ON_TOUCH=inline: the template's
  # own migration silently stopped being captured, so the fleet stopped receiving versions.
  #
  # Both modes are pinned because they take different branches (:inline migrates in-band, :async
  # enqueues a job), and both were broken.
  defp as_template(shard) do
    Env.put!(:template_shard_id, shard)
  end

  test "migrate_on_touch: :inline never migrates the capture template", %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :inline)
    as_template(shard)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    {:ok, conn} = ShardExecutor.open(shard)

    # Untouched at v1: Django owns this shard's schema, not the rollout.
    assert {:ok, %{schema_version: 1}} = Directory.get(shard)

    assert {:ok, %StmtResult{cols: @thing_cols}} = exec(conn, "SELECT * FROM app_thing"),
           "the capture template must not have HEAD's DDL replayed onto itself"

    ShardExecutor.close(conn)
  end

  test "migrate_on_touch: :async never enqueues a migration for the capture template",
       %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :async)
    as_template(shard)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    {:ok, conn} = ShardExecutor.open(shard)

    refute_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard})
    assert {:ok, %{schema_version: 1}} = Directory.get(shard)

    ShardExecutor.close(conn)
  end

  # Normalization (finding #19): a mixed-case :template_shard_id must still match the canonical id,
  # or the exclusion silently misses and the bug is back for anyone who typed capitals.
  test "the template exclusion compares normalized ids", %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :async)
    as_template(String.upcase(shard))
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    {:ok, conn} = ShardExecutor.open(shard)
    refute_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard})
    ShardExecutor.close(conn)
  end

  # A FAILING inline migration must not take the tenant offline.
  #
  # Reported live 2026-07-31: a demo fleet whose tenants had been provisioned by a direct per-shard
  # `manage.py migrate` — so each shard's schema was ahead of fathom's version stamp — had every one
  # of its pages fail with an opaque `STREAM_NOT_FOUND` the moment a version was released. The
  # replay hit "table already exists", `lazy_migrate` returned that error, and it failed the
  # CHECKOUT. Every subsequent request retried the same doomed multi-second copy, so the tenant was
  # permanently down with no useful error.
  #
  # The shard is intact at its current version, and serving vN-1 is safe by the same expand-contract
  # argument that makes `:off` and `:async` correct modes — `{:unknown_version, _}` above already
  # reasons exactly this way. So a failure degrades to `:async` behavior: hand the shard to the
  # rollout (which owns retry and quarantine) and serve it now.
  test "an inline migration that FAILS still serves the shard, and hands it to the rollout",
       %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :inline)
    seed_v1!(shard)

    # A version whose replay cannot succeed against this shard: `app_thing` already exists, which is
    # exactly the shape a directly-migrated tenant produces.
    {:ok, _} =
      Migrator.release(2, "v2", [
        "CREATE TABLE app_thing (id INTEGER PRIMARY KEY, name TEXT)",
        "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0002', 'now')"
      ])

    Migrator.HeadCache.refresh()

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, conn} = ShardExecutor.open(shard),
               "a failed migration must not fail the checkout — that takes the tenant offline"

        # Served at its EXISTING version, with its data intact.
        assert {:ok, %StmtResult{rows: [[1, "alice"]]}} =
                 exec(conn, "SELECT id, name FROM app_thing")

        ShardExecutor.close(conn)
      end)

    # Loud, not silent: an operator has to be able to find this.
    assert log =~ "inline migrate-on-touch"

    # Still at v1, and handed to the async rollout rather than retried on the next request.
    assert {:ok, %{schema_version: 1}} = Directory.get(shard)
    assert_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard, target: 2})
  end

  # Expert review 2026-12-04 #9: `remote_drain: false` returns a remotely held lease at once and the
  # comment promises "the async job does the asking", but nothing queued that job: the laggard waited
  # for the rollout sweep or a touch after the holder idled out.
  test "an inline migration that finds the lease held elsewhere hands the shard to the async job",
       %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :inline)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    {:ok, lease} = Storage.acquire_lease(shard, "other@node#1", 60_000)
    on_exit(fn -> Storage.release_lease(shard, lease) end)

    assert {:error, {:shard_migrating, {:held, _}}} = Fathom.Shards.checkout(shard)

    assert {:ok, %{schema_version: 1}} = Directory.get(shard)
    assert_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard, target: 2})
  end

  # Expert review 2026-10-29 #3: the inline migration's replay and verify take a BackgroundScanGate
  # permit. A TENANT is waiting on this checkout, so with every permit taken it waits a few seconds
  # (`@inline_scan_wait_ms`), not an Oban job's two minutes, and then degrades like `:shard_busy`:
  # serve the shard at its current version and hand it to the async rollout. Not an ERROR log: the
  # shard is healthy and the node is merely busy scanning.
  test "an inline migration that finds the scan gate full serves the shard and hands it to the rollout",
       %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :inline)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    Env.put!(:background_scan_permits, 1)

    test_pid = self()

    holder =
      spawn(fn ->
        :ok = Fathom.Shard.BackgroundScanGate.acquire(:infinity)
        send(test_pid, :holding)

        receive do
          :stop -> :ok
        end
      end)

    on_exit(fn -> Process.exit(holder, :kill) end)
    assert_receive :holding

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, conn} = ShardExecutor.open(shard),
               "a busy scan gate must not fail the tenant's checkout"

        assert {:ok, %StmtResult{rows: [[1, "alice"]]}} =
                 exec(conn, "SELECT id, name FROM app_thing")

        ShardExecutor.close(conn)
      end)

    # Scoped to this shard: capture_log sees every process's lines, and CI OTP 29 (2026-11-04)
    # caught another test's lingering coordinator logging "fence quarantine FAILED".
    refute log =~ ~r/shard #{Regex.escape(shard)}: .*FAILED/,
           "a busy gate is a deferral, not a failed migration"

    assert {:ok, %{schema_version: 1, status: "active"}} = Directory.get(shard)
    assert_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard, target: 2})
  end

  # `mark_migrating/1` runs just before the copy and had no counterpart, so a failed migration left
  # the row `migrating` forever. Every laggard/reconcile query filters `status == "active"`, so the
  # shard went invisible to every sweep until the hourly `reclaim_stuck_migrating` — it self-healed
  # an hour late instead of immediately. Observed live as `home-00001: v=0 status=migrating` after a
  # replay hit "table already exists".
  test "a failed migration restores the shard to active instead of wedging it in migrating",
       %{shard: shard} do
    seed_v1!(shard)

    # A version whose replay cannot succeed against this shard.
    {:ok, _} =
      Migrator.release(2, "v2", ["CREATE TABLE app_thing (id INTEGER PRIMARY KEY, name TEXT)"])

    assert {:error, _} = Fathom.Migrator.ShardMigration.run(shard, 2)

    # Untouched at v1 — nothing was applied (the copy is to a temp file, the replay is one
    # transaction) — and visible to the sweeps again rather than stuck.
    assert {:ok, %{schema_version: 1, status: "active", migrating_since: nil}} =
             Directory.get(shard)
  end

  test "the restore never resurrects a tenant that was deleted mid-copy", %{shard: shard} do
    seed_v1!(shard)
    {:ok, _} = Directory.mark_migrating(shard)
    # Whatever else happened to the row during the copy window wins — unmark is conditional.
    {:ok, _} = Directory.tombstone(shard)

    assert Directory.unmark_migrating(shard) == 0
    assert {:ok, %{status: "deleted"}} = Directory.get(shard)
  end

  # perf review 2026-10-14 #9: with migrate-on-touch ON and head > 0, EVERY checkout (warm included)
  # read the shard's directory row (`behind?/2`), and a laggard also ran `Oban.insert` each time.
  # Postgres reads on the calling process are counted through the Repo query telemetry (the handler
  # runs in the process that issued the query, so `self()` filters out Oban/Recorder noise).
  defp count_repo_queries do
    test_pid = self()
    ref = make_ref()
    id = "lazy-q-#{System.unique_integer([:positive])}"
    {:ok, agent} = Agent.start_link(fn -> 0 end)

    :telemetry.attach(
      id,
      [:fathom, :repo, :query],
      fn _, _, _, _ -> if self() == test_pid, do: Agent.update(agent, &(&1 + 1)) end,
      ref
    )

    on_exit(fn -> :telemetry.detach(id) end)
    fn -> Agent.get(agent, & &1) end
  end

  defp open_close(shard, n) do
    for _ <- 1..n do
      {:ok, conn} = ShardExecutor.open(shard)
      ShardExecutor.close(conn)
    end
  end

  for mode <- [:async, :inline] do
    test "migrate_on_touch: #{mode} reads the directory once per head, not once per warm checkout",
         %{shard: shard} do
      Application.put_env(:fathom, :migrate_on_touch, unquote(mode))
      seed_v1!(shard)
      {:ok, _} = Migrator.release(2, "v2", @v2_statements)
      {:ok, _} = Directory.cutover(shard, 2)
      Migrator.HeadCache.refresh()
      assert Migrator.HeadCache.get() == 2

      queries = count_repo_queries()
      open_close(shard, 1_000)

      # Before the cache: 1,000 (one behind?/2 read each). Now: the first checkout only.
      assert queries.() <= 1,
             "expected <= 1 Postgres read per 1,000 warm checkouts, got #{queries.()}"
    end
  end

  # The cache must not hide a laggard or a version bump. Invalidation is keyed on HEAD.
  test "migrate_on_touch: :async enqueues a laggard once per head, and a head bump re-checks",
       %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :async)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    queries = count_repo_queries()
    open_close(shard, 50)
    assert_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard, target: 2})
    first = queries.()
    # 1 directory read + 1 Oban insert (a transaction) -- a constant, not 50x.
    assert first <= 10, "laggard touched 50x cost #{first} Postgres statements"

    # A new release: the settled entry is keyed on head 2, so it misses and the shard is re-checked.
    Fathom.Repo.delete_all(Oban.Job)
    {:ok, _} = Migrator.release(3, "v3", ["SELECT 1"])
    Migrator.HeadCache.refresh()
    open_close(shard, 1)
    assert_enqueued(worker: ShardMigrationJob, args: %{shard_id: shard, target: 3})
  end

  test "a shard settled at head N is re-checked after the recheck TTL", %{shard: shard} do
    Application.put_env(:fathom, :migrate_on_touch, :async)
    Env.put!(:migrate_on_touch_recheck_ms, 0)
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "v2", @v2_statements)
    Migrator.HeadCache.refresh()

    queries = count_repo_queries()
    open_close(shard, 5)
    assert queries.() >= 5, "with a 0 ms TTL every checkout re-reads (the cache entry is expired)"
  end

  defp remote_dir, do: Fathom.Shard.Storage.Local.dir()
end
