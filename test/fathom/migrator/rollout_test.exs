defmodule Fathom.Migrator.RolloutTest do
  use Fathom.DataCase, async: false

  # These build fixtures by releasing versions with a capture template configured, which is
  # exactly the configuration `Migrator.release/6` warns about (novel tenants born empty).
  # The warning is correct here and not what these tests are about, so capture it: ExUnit
  # still prints captured logs when a test FAILS, so this hides noise without hiding signal.
  @moduletag :capture_log
  use Oban.Testing, repo: Fathom.Repo

  alias Fathom.Migrator
  alias Fathom.Migrator.{ReconcileJob, RevertJob, ShardMigration, ShardMigrationJob}
  alias Fathom.Shard.{Connection, Storage}
  alias Fathom.Directory
  alias Fathom.Test.Env

  # Fixtures below release v1 before v2 even where the test is about v2: a shard stamped v0 needs a
  # BUILDABLE chain (1, 2) to be selected at all (audit 2026-11-22 #14; `run/3` would cancel it as
  # `unknown_version` otherwise). A fixture with only v2 released described a rollout nothing can run.
  describe "rollout/1" do
    test "enqueues a migration job for each active shard behind HEAD" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("a")
      {:ok, _} = resolve_flushed("b")
      {:ok, _} = resolve_flushed("c")
      {:ok, _} = Directory.cutover("c", 2)

      assert {:ok, 2} = Migrator.rollout()
      assert_enqueued(migration_job_args("a"))
      assert_enqueued(migration_job_args("b"))
      refute_enqueued(worker: Fathom.Migrator.ShardMigrationJob, args: %{"shard_id" => "c"})
    end

    # Expert review 2026-07-14 #8: the capture template (config :template_shard_id) is migrated
    # directly by Django, so its directory stamp never advances and it perpetually reads as a
    # laggard. Left in the sweep, the reconcile job drains it + replays its OWN captured DDL onto
    # itself → quarantine (and a drain racing an in-flight migrate can fork the fleet). It must be
    # excluded. Pre-fix rollout enqueues it too ({:ok, 2}, and refute below fails).
    test "the capture template is excluded from the rollout sweep" do
      Env.put!(:template_shard_id, "tmpl_ex")

      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("tmpl_ex")
      {:ok, _} = resolve_flushed("tenant_x")

      assert {:ok, 1} = Migrator.rollout()
      assert_enqueued(migration_job_args("tenant_x"))
      refute_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "tmpl_ex"})
      assert Directory.count_laggards(2) == 1
    end

    # Audit 2026-11-22 #14. v2 is yanked AFTER v3 was captured on top of it, so it is not skippable and
    # every shard still at v1 has no buildable chain (`run/3`'s pre-flight cancels each one as
    # `unknown_version`, and a cancelled job is not a live state). The selection used to offer them
    # anyway, hottest first: each reconcile run re-inserted the same doomed jobs, the loop never saw a
    # short chunk, and the buildable tail (shards at v2, one step from v3) sat behind them. Buildability
    # depends only on (version, HEAD), so the unbuildable versions are left out of the SELECTION.
    test "the sweep skips shards whose chain cannot be built, so the buildable tail is reached (#14)" do
      dm = "INSERT INTO django_migrations (app, name, applied) VALUES "
      {:ok, _} = Migrator.release(1, "v1", [], 1)
      {:ok, _} = Migrator.release(2, "v2", [dm <> "('app', '0002', 'now')"], 2)
      {:ok, _} = Migrator.release(3, "v3", [dm <> "('app', '0003', 'now')"], 3)
      :ok = Migrator.yank(2)
      assert Migrator.head() == 3

      # Cold and buildable (v2 -> v3 needs only v3), created FIRST so they are the least active.
      for id <- ~w(buildable_a buildable_b) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      # Hot and unbuildable (v1 -> v3 needs the yanked v2), created LAST so they sort first.
      for id <- ~w(doomed_a doomed_b doomed_c) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 1)
      end

      assert {:ok, 2} = Migrator.rollout(2)

      for id <- ~w(buildable_a buildable_b),
          do: assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => id, "target" => 3})

      for id <- ~w(doomed_a doomed_b doomed_c),
          do: refute_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => id})

      # The gauge still counts them: an unbuildable shard IS behind, and `converged` must not lie.
      assert Directory.count_laggards(3) == 5
    end

    # Audit 2026-11-28 #18. The #14 filter keeps the unbuildable shards out of the selection, so the job
    # that used to cancel them (the only producer of `[:fathom, :migrator, :unbuildable_chain]`) never
    # runs, and on a default fleet (migrate-on-touch off) the metric documented as THE signal for a
    # permanently non-converging shard stayed at 0 through exactly that event. The sweep reports it.
    #
    # Audit 2026-11-28 #19. Each ask reads the whole release chain under FOR SHARE, and the reconcile run
    # asked on every chunk (about ten per run). It asks once per run: one event per unbuildable version
    # per RUN, however many chunks the run took.
    test "the sweep reports unbuildable versions once per run, however many chunks it takes (#18, #19)" do
      dm = "INSERT INTO django_migrations (app, name, applied) VALUES "
      {:ok, _} = Migrator.release(1, "v1", [], 1)
      {:ok, _} = Migrator.release(2, "v2", [dm <> "('app', '0002', 'now')"], 2)
      {:ok, _} = Migrator.release(3, "v3", [dm <> "('app', '0003', 'now')"], 3)
      :ok = Migrator.yank(2)

      for n <- 1..6 do
        id = "chunk_#{n}"
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      {:ok, _} = resolve_flushed("doomed")
      {:ok, _} = Directory.cutover("doomed", 1)

      test = self()

      :telemetry.attach(
        "rollout-unbuildable-#{inspect(self())}",
        [:fathom, :migrator, :unbuildable_chain],
        fn _, m, meta, _ -> send(test, {:unbuildable, m, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("rollout-unbuildable-#{inspect(test)}") end)

      # Six buildable laggards in chunks of 2: three chunks, one ask.
      Env.put!(:reconcile_batch_size, 2)
      Env.put!(:reconcile_watermark, 1_000)
      assert :ok = perform_job(ReconcileJob, %{})
      assert length(all_enqueued(worker: ShardMigrationJob)) == 6

      assert_received {:unbuildable, %{count: 1}, %{version: 1, target: 3, source: :rollout}}
      refute_received {:unbuildable, _, _}, "the run asked once per chunk, not once per run"

      # The direct sweep reports too (the same answer for the same (version, HEAD)).
      assert {:ok, 0} = Migrator.rollout()
      assert_received {:unbuildable, %{count: 1}, %{version: 1, target: 3, source: :rollout}}
    end

    # Audit 2026-11-30 #6. The per-run cache was keyed on HEAD alone, and yanking a MIDDLE version moves
    # neither HEAD nor any shard, so a yank landing mid-run left the run offering shards whose jobs then
    # cancel `unknown_version` (not a live state), chunk after chunk. The key now includes which releases
    # are yanked, read from Postgres, so a yank from any node invalidates a run in flight.
    test "a middle-version yank during a run invalidates the cached unbuildable set (#6)" do
      dm = "INSERT INTO django_migrations (app, name, applied) VALUES "
      {:ok, _} = Migrator.release(1, "v1", [], 1)
      {:ok, _} = Migrator.release(2, "v2", [dm <> "('app', '0002', 'now')"], 2)
      {:ok, _} = Migrator.release(3, "v3", [dm <> "('app', '0003', 'now')"], 3)

      for id <- ~w(late_a late_b) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      for id <- ~w(doomed_a doomed_b) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 1)
      end

      # The run starts: every chain is buildable, so the cached set is empty.
      cached = Migrator.unbuildable_versions(3)
      assert {_key, []} = cached

      # ... and a middle version is yanked while it is running. HEAD does not move.
      :ok = Migrator.yank(2)
      assert Migrator.head() == 3

      assert {:ok, 2} = Migrator.rollout(10, unbuildable: cached)

      for id <- ~w(late_a late_b),
          do: assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => id, "target" => 3})

      for id <- ~w(doomed_a doomed_b),
          do: refute_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => id})
    end

    # The same filter must not strand a shard that CAN jump a yanked version: v2 walked back before
    # v3 was captured is skippable, so v1 -> v3 is buildable and v1 shards stay in the selection.
    test "a yanked version that is skippable does not hide the shards below it (#14)" do
      dm = "INSERT INTO django_migrations (app, name, applied) VALUES "
      {:ok, _} = Migrator.release(1, "v1", [], 1)
      {:ok, _} = Migrator.release(2, "v2", [dm <> "('app', '0002', 'now')"], 2)
      :ok = Migrator.yank(2)

      # Template walked back to v1 and the fix captured again: post-capture count 2, pre-capture 1.
      {:ok, _} =
        Migrator.release(
          3,
          "v3",
          ["ALTER TABLE app_thing ADD COLUMN good TEXT", dm <> "('app', '0003', 'now')"],
          2
        )

      assert Migrator.skippable_yanked(1, 3) == MapSet.new([2]),
             "fixture: v2 must be skippable for this test to mean anything"

      {:ok, _} = resolve_flushed("jumper")
      {:ok, _} = Directory.cutover("jumper", 1)

      assert {:ok, 1} = Migrator.rollout()
      assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "jumper", "target" => 3})
    end

    test "is a no-op when no version is released (HEAD 0)" do
      {:ok, _} = resolve_flushed("a")
      assert {:ok, 0} = Migrator.rollout()
      refute_enqueued(worker: Fathom.Migrator.ShardMigrationJob)
    end

    # Expert review 2026-07-18 #19: the hourly ReconcileJob swept a hardcoded 100 shards/run, so a
    # deep cold tail took months to converge. The cap is now :reconcile_batch_size (default 100) so
    # an operator can size convergence to the fleet.
    test "the reconcile sweep honors :reconcile_batch_size" do
      Env.put!(:reconcile_batch_size, 2)
      # Watermark <= batch size is the pre-2026-10-14 one-chunk-per-run behaviour.
      Env.put!(:reconcile_watermark, 2)

      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      for id <- ~w(rb_a rb_b rb_c rb_d), do: resolve_flushed(id)

      assert :ok = perform_job(ReconcileJob, %{})

      # Only the configured 2 are enqueued this run, not all four laggards.
      assert length(all_enqueued(worker: ShardMigrationJob)) == 2
    end

    # Perf review 2026-10-14 #14: ONE rollout(batch) per hourly run drained the cold tail at a flat
    # 100/hour. The run now loops chunks while the live migration-job backlog is below the
    # watermark. Pre-fix this enqueues 2 (one chunk) where the assertion below wants 6.
    test "the reconcile run loops chunks up to the watermark, then stops" do
      Env.put!(:reconcile_batch_size, 2)
      Env.put!(:reconcile_watermark, 5)

      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      for n <- 1..10, do: resolve_flushed("wm_#{n}")

      assert :ok = perform_job(ReconcileJob, %{})

      # chunks of 2: live 0 -> 2 -> 4 -> 6; the third chunk starts at 4 < 5, then 6 >= 5 stops.
      # The bound is watermark + one chunk - 1, NOT the 10 laggards.
      assert length(all_enqueued(worker: ShardMigrationJob)) == 6

      # A backlog at/over the mark adds nothing (the queue is the throttle across runs).
      assert :ok = perform_job(ReconcileJob, %{})
      assert length(all_enqueued(worker: ShardMigrationJob)) == 6
    end

    test "the chunk loop ends when the laggards run out, and the time budget cuts it after chunk 1" do
      Env.put!(:reconcile_batch_size, 2)
      Env.put!(:reconcile_watermark, 1_000)
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      for n <- 1..5, do: resolve_flushed("ex_#{n}")

      assert :ok = perform_job(ReconcileJob, %{})
      assert length(all_enqueued(worker: ShardMigrationJob)) == 5

      for n <- 1..5, do: resolve_flushed("tb_#{n}")
      Env.put!(:reconcile_rollout_budget_ms, 0)
      assert :ok = perform_job(ReconcileJob, %{})
      # Budget 0: the first chunk still goes (no starvation), the second is cut.
      assert length(all_enqueued(worker: ShardMigrationJob)) == 7
    end

    # Finding #21: the sweep bulk-enqueues with Oban.insert_all, whose basic-engine variant
    # does NOT honor the worker's per-shard :unique. Without the manual dedup, every hourly
    # reconcile would re-enqueue already-queued shards and pile up jobs. Pin idempotency.
    test "is idempotent: a second sweep re-enqueues nothing while jobs are in flight" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("a")
      {:ok, _} = resolve_flushed("b")

      assert {:ok, 2} = Migrator.rollout()
      assert {:ok, 0} = Migrator.rollout()

      assert length(all_enqueued(worker: ShardMigrationJob)) == 2
    end

    # Expert review 2026-09-05 #13: the sweep applies `limit` BEFORE the in-flight dedup, so a hot
    # shard whose job snoozes forever on :shard_busy stays `active` at the old version, sorts to the
    # top of every batch (most-recently-active first), fills the whole `limit`, gets deduped away,
    # and inserts ZERO jobs — the cold tail behind it is never reached and the deploy gate never
    # turns green. Excluding already-queued shards from the SELECTION lets LIMIT skip past them.
    test "a shard with a live job does not starve the cold tail: rollout skips past it (limit before dedup)" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

      # panel_hot is MORE recently active (sorts first); panel_cold is an hour older.
      Repo.insert_all("shards", [
        %{
          shard_id: "panel_hot",
          schema_version: 0,
          status: "active",
          last_active_at: now,
          # Flushed once, as a real cold-tail shard is: a never-flushed v0 row is skipped (#51).
          last_flushed_at: now,
          inserted_at: now,
          updated_at: now
        },
        %{
          shard_id: "panel_cold",
          schema_version: 0,
          status: "active",
          last_active_at: DateTime.add(now, -3600, :second),
          last_flushed_at: now,
          inserted_at: now,
          updated_at: now
        }
      ])

      # panel_hot already has a live migration job (the snoozing one).
      {:ok, _} = Oban.insert(ShardMigrationJob.new(%{shard_id: "panel_hot", target: 1}))

      # With batch_size 1, the OLD selection returns [panel_hot], dedups it, and inserts 0 —
      # panel_cold is never reached. The fix skips panel_hot in the SELECT and reaches panel_cold.
      assert {:ok, 1} = Migrator.rollout(1)

      assert_enqueued(
        worker: ShardMigrationJob,
        args: %{"shard_id" => "panel_cold", "target" => 1}
      )

      # panel_hot still has exactly its one pre-existing job — the sweep did not touch it.
      assert length(all_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "panel_hot"})) ==
               1
    end

    # Found by scripts/directory_scale.exs at 3.1M directory rows: Postgres caps a statement
    # at 65,535 bind parameters, so one unpartitioned Oban.insert_all crashed past ~7,281
    # jobs (9 params each) — which a fleet revert (unbounded: every shard at a version) or a
    # rollout limit above that hits at real fleet size. `BulkEnqueue.unique/1` must chunk both the
    # dedup pre-check and the insert.
    test "a sweep bigger than the bind-parameter cap enqueues in chunks, not one statement" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

      rows =
        for i <- 1..8_000 do
          %{
            shard_id: "bulk#{i}",
            schema_version: 0,
            status: "active",
            last_active_at: now,
            last_flushed_at: now,
            inserted_at: now,
            updated_at: now
          }
        end

      rows |> Enum.chunk_every(4_000) |> Enum.each(&Repo.insert_all("shards", &1))

      assert {:ok, 8_000} = Migrator.rollout(8_000)
      assert length(all_enqueued(worker: ShardMigrationJob)) == 8_000
    end
  end

  describe "reconcile" do
    test "re-runs the rollout sweep" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("a")

      assert :ok = perform_job(ReconcileJob, %{})
      assert_enqueued(migration_job_args("a"))
    end
  end

  # Expert review #12: a revert flipped shard pointers back but HEAD never dropped
  # (max(version) over Release rows), so every reverted shard was immediately a laggard
  # — the hourly ReconcileJob re-enqueued migrations to the same bad version within the
  # hour, and lazy migrate re-applied it on the next checkout. Revert was effectively
  # unusable without hand-deleting the shard_migrations row. The invariant: a fleet
  # revert yanks the release — HEAD drops, the sweep re-applies nothing, and the yanked
  # version's statements can never be replayed again.
  describe "yank/1" do
    test "a fleet revert yanks the release so the sweep cannot re-apply it" do
      {:ok, _} = Migrator.release(1, "good", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "bad", ["SELECT 1"])

      for id <- ~w(a b) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      assert Migrator.head() == 2
      assert {:ok, 2} = Migrator.revert(2, 1)

      assert Migrator.head() == 1, "the revert must yank the from-version out of HEAD"
      assert Migrator.statements(2) == nil, "a yanked version must never be appliable again"

      # The shards flip back (the revert jobs' effect, applied here directly)…
      for id <- ~w(a b), do: {:ok, _} = Directory.cutover(id, 1)

      # …and the hourly sweep must NOT re-enqueue forward migrations to the yanked v2.
      assert {:ok, 0} = Migrator.rollout()
      refute_enqueued(worker: ShardMigrationJob)
    end

    test "yank cancels pending forward jobs targeting the version" do
      {:ok, _} = Migrator.release(1, "good", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "bad", ["SELECT 1"])
      {:ok, _} = resolve_flushed("c")
      assert {:ok, 1} = Migrator.rollout()
      assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "c", "target" => 2})

      assert :ok = Migrator.yank(2)

      refute_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "c", "target" => 2})
      assert Migrator.yank(9) == {:error, :unknown_version}
    end

    test "revert with yank: false keeps the release live" do
      {:ok, _} = Migrator.release(2, "canary", ["SELECT 1"])
      {:ok, _} = resolve_flushed("d")
      {:ok, _} = Directory.cutover("d", 2)

      assert {:ok, 1} = Migrator.revert(2, 1, yank: false)
      assert Migrator.head() == 2, "a canary revert must be able to keep the release live"
    end

    # Expert review 2026-09-05 #22 REVERSES round-2 #22's decision to cancel executing jobs. An Oban
    # cancel of an executing job is a brutal Task.Supervisor exit — the non-trapping job process
    # never runs its copy `after`, so the lease leaks to its TTL, the temp files leak, the row stays
    # `migrating` for the 1 h reclaim, and a kill between the fenced flush and the cutover strands the
    # object at the yanked version with a stale directory stamp. So yank must LEAVE an executing job
    # to complete cleanly; the completed-in-the-window strand is the ordinary case revert_stranded +
    # status.above_head (#19) handle. This test previously asserted the OPPOSITE, on a FAKE
    # `executing` state (a bare Repo.update_all, no running Task) that could not exercise the brutal
    # kill it claimed was safe.
    test "yank does NOT cancel an executing forward job (it completes cleanly), only pending ones" do
      {:ok, _} = Migrator.release(1, "good", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "bad", ["SELECT 1"])
      {:ok, _} = resolve_flushed("e")
      {:ok, _} = resolve_flushed("p")
      assert {:ok, 2} = Migrator.rollout()

      # 'e' is mid-copy (executing) just before the yank; 'p' is still pending.
      {1, _} =
        Repo.update_all(
          from(j in Oban.Job,
            where: j.worker == "Fathom.Migrator.ShardMigrationJob",
            where: fragment("?->>'shard_id' = 'e'", j.args)
          ),
          set: [state: "executing", attempted_at: DateTime.utc_now()]
        )

      assert :ok = Migrator.yank(2)

      # The executing job is LEFT to complete cleanly (so its `after` releases the lease).
      assert [%{state: "executing"}] =
               Repo.all(
                 from(j in Oban.Job,
                   where: j.worker == "Fathom.Migrator.ShardMigrationJob",
                   where: fragment("?->>'shard_id' = 'e'", j.args)
                 )
               ),
             "a brutal cancel would skip the copy's `after` and leak the lease — let it finish"

      # A not-yet-started job to the yanked version is still cancelled.
      assert [%{state: "cancelled"}] =
               Repo.all(
                 from(j in Oban.Job,
                   where: j.worker == "Fathom.Migrator.ShardMigrationJob",
                   where: fragment("?->>'shard_id' = 'p'", j.args)
                 )
               ),
             "a pending forward job to the yanked version must still be cancelled"
    end

    # Round-2 #22 (the belt): a migration that completed IN the yank-cancel race
    # window leaves its shard active at the yanked version, above HEAD — invisible
    # to shards_at_version at revert time and to every laggard sweep after. The
    # reconcile sweep must enqueue its revert.
    test "the reconcile sweep enqueues reverts for shards stranded on a yanked version" do
      {:ok, _} = Migrator.release(1, "good", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "bad", ["SELECT 1"])

      # The fleet reverted 2 → 1 (yanking 2) while this shard's migration was
      # completing: it lands on v2 AFTER the revert's shard-set read.
      assert :ok = Migrator.yank(2)
      {:ok, _} = resolve_flushed("stranded")
      {:ok, _} = Directory.cutover("stranded", 2)
      assert Migrator.head() == 1

      assert :ok = perform_job(ReconcileJob, %{})

      assert_enqueued(
        worker: RevertJob,
        args: %{"shard_id" => "stranded", "to_version" => 1}
      )
    end
  end

  # Expert review #32: after a fleet revert (yank vN, HEAD → vN-1) the TEMPLATE still has vN's
  # Django migration applied, so the next makemigrations builds on schema the fleet reverted away
  # from → fleet-wide replay failure. The check compares the template's captured django_migrations
  # count (recorded per release) against HEAD's, and yank/1 alarms when the template is left ahead.
  # Expert review #1: a captured version carrying template-literal DATA migrations is flagged
  # requires_review, which must CAP the fleet HEAD below it (blocking the rollout from replaying the
  # dangerous DML fleet-wide) until an operator reviews and approves it — then HEAD advances.
  describe "requires_review (data-migration review gate)" do
    test "a flagged version caps HEAD below it until approved, then HEAD advances" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      # v2 carries a data migration → flagged requires_review (5th arg).
      {:ok, _} = Migrator.release(2, "v2-data", ["UPDATE app_thing SET x = 1"], nil, true)
      {:ok, _} = Migrator.release(3, "v3", ["SELECT 1"])

      # HEAD is capped at v1 — the flagged v2 blocks v2 AND v3 (linear graph, no skipping past it).
      assert Migrator.head() == 1
      assert [%{version: 2}] = Migrator.pending_review()

      # The operator reviews and approves v2 → HEAD advances to v3, review queue clears.
      assert :ok = Migrator.approve_review(2)
      assert Migrator.head() == 3
      assert Migrator.pending_review() == []
    end

    test "approve_review on an unknown version errors" do
      assert Migrator.approve_review(99) == {:error, :unknown_version}
    end
  end

  describe "template_drift/0" do
    test "reports :aligned when no yanked version is above HEAD" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"], 10)
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"], 11)

      assert Migrator.head() == 2
      assert Migrator.template_drift() == :aligned
    end

    test "a yank leaves the template ahead: drift result + telemetry + escalating log" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"], 10)
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"], 11)

      test_pid = self()
      handler = "drift-#{System.unique_integer([:positive])}"

      :telemetry.attach(
        handler,
        [:fathom, :migrator, :template_drift],
        fn _e, meas, meta, _cfg -> send(test_pid, {:drift, meas, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      # yank/1 runs check_template_drift/0, which alarms because the template (still at v2, count 11)
      # is ahead of the reverted-to HEAD v1 (count 10).
      log = ExUnit.CaptureLog.capture_log(fn -> assert :ok = Migrator.yank(2) end)

      assert log =~ "template migration drift after revert"
      assert_received {:drift, %{count: 1}, %{template_version: 2, head_version: 1}}

      assert Migrator.head() == 1

      assert {:drift,
              %{
                template_version: 2,
                template_migration_count: 11,
                head_version: 1,
                head_migration_count: 10
              }} = Migrator.template_drift()
    end

    test "reports :unknown when the relevant releases predate template_migration_count (nil)" do
      # Hand-authored / pre-feature releases carry no count — the check can't decide, so it must
      # not false-alarm.
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      assert :ok = Migrator.yank(2)

      assert Migrator.template_drift() == :unknown
    end
  end

  # Expert review #25: migration_failed was a terminal state with no exit path —
  # quarantined shards were excluded from laggards and every sweep forever, so a wave
  # of transient failures froze a slice of the fleet at the old version even after the
  # cause was fixed; un-quarantining took hand-written SQL against the shards table.
  # The invariant: an operator API returns quarantined shards to the rollout.
  # Expert review 2026-10-10 #4. Symptom: a brownout quarantined healthy shards below HEAD, and
  # `Migrator.status/0` still said `converged: true` (laggards counts ACTIVE shards only) — the
  # deploy gate green over a fleet slice stuck at vN-1, with nothing ever requeueing it.
  describe "quarantined shards and the deploy gate" do
    test "converged is false while a migration_failed shard sits below head" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("cg")
      {:ok, _} = Directory.cutover("cg", 2)
      assert %{converged: true, failed: 0} = Migrator.status()

      {:ok, _} = resolve_flushed("cg_bad")
      {:ok, _} = Directory.mark_failed("cg_bad")

      assert %{converged: false, failed: 1, laggards: 0} = Migrator.status(),
             "a quarantined shard below head must hold the deploy gate"
    end

    # Expert review 2026-10-12 #6. Symptom: a revert that failed left its shard `migration_failed` at
    # head+1 (the yanked schema); count_failed_below only saw < head, so the gate read converged.
    test "converged is false while a migration_failed shard sits ABOVE head" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = Migrator.release(3, "v3", ["SELECT 1"])
      {:ok, _} = resolve_flushed("cg_hi")
      {:ok, _} = Directory.cutover("cg_hi", 3)
      assert :ok = Migrator.yank(3)
      assert Migrator.head() == 2
      {:ok, _} = Directory.mark_failed("cg_hi")

      assert {:ok, %{schema_version: 3, status: "migration_failed"}} = Directory.get("cg_hi")

      assert %{converged: false, above_head: 0, failed: 1} = Migrator.status(),
             "a quarantined shard above head must hold the deploy gate"
    end

    test "ReconcileJob requeues a migration_failed shard only after the cool-off" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("cf")
      {:ok, _} = Directory.mark_failed("cf")

      assert :ok = perform_job(ReconcileJob, %{})
      assert {:ok, %{status: "migration_failed"}} = Directory.get("cf")
      refute_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "cf"})

      Env.put!(:migration_failed_cool_off_ms, 0)

      assert :ok = perform_job(ReconcileJob, %{})
      assert {:ok, %{status: "active"}} = Directory.get("cf")
      assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "cf", "target" => 2})
    end
  end

  # Fix-review R3-2. Symptom: the cool-off filtered on `updated_at`, which every touch bumps (the
  # recorder's upsert, resolve, snapshot/retention stamps), so a HOT quarantined shard never cooled
  # off. Invariant: the cool-off clock is `quarantined_at`, set only by mark_failed.
  describe "cool-off requeue (fix-review R3-2)" do
    defp backdate!(shard_id, fields) do
      import Ecto.Query

      Fathom.Repo.update_all(
        from(s in Fathom.Directory.Shard, where: s.shard_id == ^shard_id),
        set: fields
      )
    end

    test "a quarantined shard that is still being touched cools off on quarantined_at" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("hot")
      {:ok, _} = Directory.mark_failed("hot")

      long_ago = DateTime.add(DateTime.utc_now(), -3_600, :second)
      # quarantined an hour ago, but touched just now (updated_at = now from the touch).
      backdate!("hot", quarantined_at: long_ago, updated_at: DateTime.utc_now())

      assert {:ok, 1} = Migrator.retry_cooled_failed(:timer.minutes(15))
      assert {:ok, %{status: "active", requeue_count: 1}} = Directory.get("hot")
    end

    test "a shard quarantined just now is not requeued even if its updated_at is old" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("fresh")
      {:ok, _} = Directory.mark_failed("fresh")
      backdate!("fresh", updated_at: DateTime.add(DateTime.utc_now(), -3_600, :second))

      assert {:ok, 0} = Migrator.retry_cooled_failed(:timer.minutes(15))
      assert {:ok, %{status: "migration_failed"}} = Directory.get("fresh")
    end

    test "automatic requeues are capped; retry_failed/0 resets the cap; a cutover resets it" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("flap")

      for round <- 1..3 do
        {:ok, _} = Directory.mark_failed("flap")
        assert {:ok, _} = Migrator.retry_cooled_failed(0), "round #{round} should requeue"
        assert {:ok, %{status: "active", requeue_count: ^round}} = Directory.get("flap")
      end

      {:ok, _} = Directory.mark_failed("flap")
      assert {:ok, 0} = Migrator.retry_cooled_failed(0), "the 4th auto requeue must be refused"
      assert {:ok, %{status: "migration_failed", requeue_count: 3}} = Directory.get("flap")

      assert {:ok, _} = Migrator.retry_failed()
      assert {:ok, %{requeue_count: 0}} = Directory.get("flap")

      {:ok, _} = Directory.mark_failed("flap")
      {:ok, _} = Migrator.retry_cooled_failed(0)
      assert {:ok, %{requeue_count: 1}} = Directory.get("flap")
      {:ok, _} = Directory.cutover("flap", 2)
      assert {:ok, %{requeue_count: 0}} = Directory.get("flap")
    end

    test "ReconcileJob survives a failing cool-off requeue and still runs the rollout" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("lag")

      # A non-integer cool-off makes the requeue raise (stands in for a Postgres error).
      Env.put!(:migration_failed_cool_off_ms, :boom)

      assert :ok = perform_job(ReconcileJob, %{})
      assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "lag", "target" => 2})
    end
  end

  describe "retry_failed/0" do
    test "un-quarantines failed shards and re-enqueues their migration to HEAD" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])
      {:ok, _} = resolve_flushed("fq")
      {:ok, _} = Directory.mark_failed("fq")

      # Quarantined: invisible to the sweep.
      assert {:ok, 0} = Migrator.rollout()
      refute_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "fq"})

      assert {:ok, 1} = Migrator.retry_failed()

      assert {:ok, %{status: "active"}} = Directory.get("fq")
      assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => "fq", "target" => 2})

      # Idempotent: nothing left to requeue.
      assert {:ok, 0} = Migrator.retry_failed()
    end

    # Expert review 2026-08-26 #21, the half that is REAL. `retry_failed/0` did
    # `Directory.failed_shards()` — a bare `Repo.all` with no `select` and no limit — materializing
    # every quarantined shard as a full struct in one heap before doing anything, the same
    # O(fleet) blowup #12 and #15 closed on two other doors.
    #
    # The finding's OTHER half — that `in ^ids` would blow Postgres's 65 535-bind-parameter cap —
    # was measured and is false; see `Directory.requeue_failed/1` and
    # `directory_bind_parameter_test.exs`.
    test "the whole quarantined slice is swept in chunks, and each chunk converges as it goes" do
      {:ok, _} = Migrator.release(1, "v1", ["SELECT 1"])
      {:ok, _} = Migrator.release(2, "v2", ["SELECT 1"])

      # More than one chunk's worth would take 5 001 shards; the invariant that is actually worth
      # pinning at test size is that the sweep is driven by the keyset STREAM (which requeues rows
      # it has already read while continuing to page) rather than by one materialized list.
      ids = for i <- 1..25, do: "fqs_#{i}"

      for id <- ids do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.mark_failed(id)
      end

      assert Directory.count_failed() >= 25

      assert {:ok, n} = Migrator.retry_failed()
      assert n >= 25

      for id <- ids do
        assert {:ok, %{status: "active"}} = Directory.get(id),
               "#{id} was left quarantined — the scan and the requeue disagree about the set"

        assert_enqueued(worker: ShardMigrationJob, args: %{"shard_id" => id, "target" => 2})
      end
    end

    # The pre-existing contract, pinned because the #21 rewrite could easily have dropped it: with
    # no released version there is no target to enqueue, but un-quarantining is the OTHER half of
    # what this API does and must still happen.
    test "un-quarantines even when no version is released" do
      {:ok, _} = resolve_flushed("fq_nohead")
      {:ok, _} = Directory.mark_failed("fq_nohead")

      assert Migrator.head() == 0, "fixture: a release exists, so this tests nothing"
      assert {:ok, 0} = Migrator.retry_failed()

      assert {:ok, %{status: "active"}} = Directory.get("fq_nohead"),
             "the shard stayed quarantined; requeue must not be gated on a release existing"
    end
  end

  describe "revert/2" do
    test "enqueues a revert job for each active shard at the from-version" do
      for id <- ~w(a b) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      {:ok, _} = resolve_flushed("c")

      assert {:ok, 2} = Migrator.revert(2, 1)
      assert_enqueued(worker: RevertJob, args: %{"shard_id" => "a", "to_version" => 1})
      assert_enqueued(worker: RevertJob, args: %{"shard_id" => "b", "to_version" => 1})
      refute_enqueued(worker: RevertJob, args: %{"shard_id" => "c"})
    end

    # Expert review 2026-11-07 #63 (a). `stream_ids_at_version/2` selected `status == "active"`, so a
    # tenant SUSPENDED at the bad version was skipped by a fleet revert; `Tenants.resume` then put it
    # back at a yanked version above HEAD, with the write-age guard refusing every unforced revert.
    # `ShardMigration.revert/4` supports a suspended tenant (`keep_suspended`), so the page must
    # select it. A quarantined `migration_failed` row stays out: `cutover/4` refuses it, so its
    # revert would roll back after the destructive restore.
    test "a SUSPENDED tenant at the from-version is reverted too; a quarantined one is not (#63)" do
      for id <- ~w(act susp quar) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      {:ok, %{status: "suspended", schema_version: 2}} = Directory.suspend("susp")
      {:ok, %{status: "migration_failed", schema_version: 2}} = Directory.mark_failed("quar")

      assert {:ok, 2} = Migrator.revert(2, 1)
      assert_enqueued(worker: RevertJob, args: %{"shard_id" => "act", "to_version" => 1})
      assert_enqueued(worker: RevertJob, args: %{"shard_id" => "susp", "to_version" => 1})
      refute_enqueued(worker: RevertJob, args: %{"shard_id" => "quar"})
    end

    # Finding #21: same insert_all uniqueness caveat as rollout — a re-issued revert must not
    # duplicate in-flight revert jobs.
    test "is idempotent: a second revert re-enqueues nothing while jobs are in flight" do
      for id <- ~w(a b) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      assert {:ok, 2} = Migrator.revert(2, 1)
      assert {:ok, 0} = Migrator.revert(2, 1)

      assert length(all_enqueued(worker: RevertJob)) == 2
    end

    # Expert review #23: both dedup layers keyed on shard_id only, ignoring `force`. The
    # intended operator flow — non-force sweep, the guard cancels shards with post-cutover
    # writes, re-issue with force: true — silently dropped any shard whose first RevertJob
    # was still in flight (snoozing on :shard_busy / {:held, _}): the force sweep skipped
    # it, the surviving non-force job hit the guard and cancelled, and the shard was never
    # reverted despite the explicit force. The invariant: a forced re-issue reaches every
    # shard, upgrading in-flight jobs' args instead of skipping them.
    test "a forced re-issue upgrades in-flight revert jobs instead of skipping them" do
      for id <- ~w(a b) do
        {:ok, _} = resolve_flushed(id)
        {:ok, _} = Directory.cutover(id, 2)
      end

      assert {:ok, 2} = Migrator.revert(2, 1)

      refute Enum.any?(all_enqueued(worker: RevertJob), &(&1.args["force"] == true))

      # Pre-fix this returned {:ok, 0} and left both in-flight jobs non-force.
      assert {:ok, 2} = Migrator.revert(2, 1, force: true)

      jobs = all_enqueued(worker: RevertJob)
      assert length(jobs) == 2

      assert Enum.all?(jobs, &(&1.args["force"] == true)),
             "in-flight revert jobs must be upgraded to force: true"
    end

    # Round-2 #21b: the force upgrade set only `force: true`, keeping the in-flight
    # job's OLD to_version — so `revert(5, 3, force: true)` while a non-forced
    # revert(5→4) snoozed would force-revert the shard (a destructive discard of
    # post-cutover writes) to v4, never reaching v3, with the →3 job deduped away.
    # The invariant: a force sweep retargets the WHOLE operation — last command wins.
    test "a forced re-issue retargets in-flight revert jobs to its own to_version" do
      {:ok, _} = resolve_flushed("retarget")
      {:ok, _} = Directory.cutover("retarget", 5)

      # A non-forced revert 5→4 is in flight (never executed — manual testing mode).
      assert {:ok, 1} = Migrator.revert(5, 4)
      assert [%{args: %{"to_version" => 4}}] = all_enqueued(worker: RevertJob)

      # The operator force-reverts 5→3 instead.
      assert {:ok, 1} = Migrator.revert(5, 3, force: true)

      assert [job] = all_enqueued(worker: RevertJob)
      assert job.args["to_version"] == 3, "the retarget must carry the NEW to_version"
      assert job.args["force"] == true
    end

    test "RevertJob reverts a migrated shard back to the prior version" do
      shard = "revert_#{System.unique_integer([:positive])}"

      on_exit(fn ->
        for p <- Path.wildcard(Path.join(remote_dir(), "#{shard}*")), do: File.rm(p)
      end)

      seed_v1!(shard)
      {:ok, _} = Migrator.release(2, "v2", ["ALTER TABLE app_thing ADD COLUMN x TEXT"])
      {:ok, _} = ShardMigration.run(shard, 2)
      assert {:ok, %{schema_version: 2}} = Directory.get(shard)

      assert :ok = perform_job(RevertJob, %{"shard_id" => shard, "to_version" => 1})
      assert {:ok, %{schema_version: 1}} = Directory.get(shard)
    end
  end

  defp migration_job_args(shard) do
    [worker: Fathom.Migrator.ShardMigrationJob, args: %{"shard_id" => shard, "target" => 2}]
  end

  defp seed_v1!(shard) do
    seed = Path.join(System.tmp_dir!(), "seedr_#{shard}.db")
    {:ok, conn} = Connection.open(seed)
    :ok = Connection.exec(conn, "CREATE TABLE app_thing (id INTEGER PRIMARY KEY)")
    :ok = Connection.exec(conn, "INSERT INTO app_thing (id) VALUES (1)")
    :ok = Connection.exec(conn, "PRAGMA user_version = 1")
    :ok = Connection.exec(conn, "PRAGMA wal_checkpoint(TRUNCATE)")
    Connection.close(conn)
    :ok = Storage.flush(shard, seed)
    for s <- ["", "-wal", "-shm"], do: File.rm(seed <> s)
    {:ok, _} = resolve_flushed(shard)
    {:ok, _} = Directory.cutover(shard, 1)
    :ok
  end

  defp remote_dir, do: Fathom.Shard.Storage.Local.dir()
end
