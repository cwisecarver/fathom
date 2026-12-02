defmodule Fathom.RestoreDrillJobTest do
  # Expert review #24: "a backup you haven't restored is a hypothesis." The drill samples
  # least-recently-verified shards, pulls + integrity-checks their durable objects, cross-checks the
  # schema version, flags sentinels, and records the outcome — so a bad stored object on a dormant
  # tenant's cold tail is caught by a drill instead of when the tenant returns. Directory rows are
  # Postgres (DataCase sandbox); the durable objects are the Local storage backend. Not async.
  use Fathom.DataCase, async: false
  use Oban.Testing, repo: Fathom.Repo

  import Ecto.Query

  alias Fathom.{Directory, RestoreDrillJob, ShardExecutor, Shards}
  alias Fathom.Directory.Shard, as: DirShard
  alias Fathom.Shard.Storage
  alias Fathom.Shard.Storage.S3
  alias Fathom.Test.Await
  alias Fathom.Test.Env
  alias Fathom.Test.S3EtagStore
  alias Filo.Stmt

  @sentinel_meta "x-amz-meta-fathom-sentinel"

  setup do
    id = "drill_#{System.unique_integer([:positive])}"

    on_exit(fn ->
      Shards.drain(id, 2_000)

      for dir <- [remote_dir(), Fathom.Shard.data_dir()],
          suffix <- [".db", ".db-wal", ".db-shm", ".db.etag", ".lock"],
          do: File.rm(Path.join(dir, id <> suffix))
    end)

    %{id: id}
  end

  # Point the storage backend at the S3EtagStore HTTP mock so the REAL S3 backend runs. A steal
  # sentinel is an S3-only concept (Local never returns {:absent, etag}, storage_contract.ex:39),
  # so this is the only way to plant one — via the steal path, exactly as s3_sentinel_test does.
  defp start_s3_store(objects) do
    store = start_supervised!({Agent, fn -> S3EtagStore.initial(objects) end})

    Env.put!(S3,
      bucket: "b",
      region: "us-east-1",
      access_key_id: "k",
      secret_access_key: "s",
      endpoint: "https://s3.example",
      path_style: true,
      req_plug: fn conn -> S3EtagStore.serve(conn, store) end
    )

    Env.put!(:shard_storage, S3)

    store
  end

  defp dead_lock do
    Storage.encode_lease(%{
      owner: "dead@node#old",
      epoch: 5,
      expires_at_ms: Storage.now_ms() - Storage.steal_margin_ms() - 60_000
    })
  end

  defp stmt(sql), do: %Stmt{sql: sql, args: []}

  # Resolve the directory row (schema_version 0) and flush a durable object with the given rows.
  defp seed(id, sqls) do
    {:ok, _} = Directory.resolve(id)
    {:ok, conn} = ShardExecutor.open(id)
    for s <- sqls, do: {:ok, _} = ShardExecutor.execute(conn, stmt(s))
    :ok = ShardExecutor.close(conn)
    :ok = Shards.drain(id, 5_000)
  end

  describe "the FULL restore drill (#48) — rehearsing the procedure, not just the object" do
    # verify/2 pulls, quick_checks and compares user_version — it proves the stored BYTES are
    # readable. It never invoked Tenants.fork/2, never cold-opened a coordinator from those bytes,
    # and never touched the directory reconcile, so the chain an operator actually runs under
    # maximum pressure had only ever executed in unit tests. "A backup you haven't restored is a
    # hypothesis" was the drill's own framing; this closes the gap between verifying a file and
    # rehearsing the recovery.
    test "restores a sampled shard to a scratch tenant and matches its row counts", %{id: id} do
      seed(id, [
        "CREATE TABLE kv (v TEXT)",
        "INSERT INTO kv VALUES ('a')",
        "INSERT INTO kv VALUES ('b')"
      ])

      assert {:ok, summary} = RestoreDrillJob.run_full_drill(5)
      assert summary[:ok] >= 1, "the restore rehearsal failed: #{inspect(summary)}"
    end

    # Expert review 2026-09-18 #10: the full drill used to emit telemetry ONLY — it never called
    # Directory.record_verification — so its verdict (including the ledger_mismatch/restored_mismatch/
    # fork_failed it is the sole leg to produce) never reached the durable column a DR audit reads.
    # A clean full drill must now STAMP last_verify_status, like the read-only drill does. Pre-fix
    # this asserts nil (never recorded).
    test "the full drill records its verdict durably, not only as telemetry", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

      # Not stamped before the drill runs.
      assert Repo.get_by!(DirShard, shard_id: id).last_verify_status == nil

      assert {:ok, summary} = RestoreDrillJob.run_full_drill(5)
      assert summary[:ok] >= 1, "the restore rehearsal failed: #{inspect(summary)}"

      assert Repo.get_by!(DirShard, shard_id: id).last_verify_status == "ok",
             "the full drill must record its verdict durably (pre-fix it emitted telemetry only)"
    end

    # Expert review 2026-08-31 #14: the source side used to be read through the LIVE coordinator, so
    # a shard open + dirty at drill time counted un-flushed writes the fork (last-flushed) does not
    # have — src > dst ⇒ a systematic false :restored_mismatch that trains operators to ignore the
    # alarm. Both sides now read the DURABLE state.
    test "a dirty source (unflushed writes) does not false-alarm as a broken restore", %{id: id} do
      # Durable object: exactly one row.
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

      # Make the shard DIRTY: reopen and write two more rows, holding the connection OPEN so the
      # coordinator keeps the un-flushed live state (3 rows live, 1 row durable) through the drill.
      {:ok, conn} = ShardExecutor.open(id)
      on_exit(fn -> ShardExecutor.close(conn) end)
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('b')"))
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('c')"))

      assert {:ok, summary} = RestoreDrillJob.run_full_drill(5)

      assert Map.get(summary, :restored_mismatch, 0) == 0,
             "a dirty source false-alarmed as a broken restore (summary: #{inspect(summary)})"

      assert summary[:ok] == 1,
             "the dirty source's DURABLE object should restore cleanly: #{inspect(summary)}"
    end

    # The assertion that makes the rehearsal worth running. A fork that produced an EMPTY database
    # would pass quick_check and prove nothing, so the drill compares row counts against the source
    # — that is the difference between "the file opens" and "the data is there".
    test "a restored copy carries the source's rows, not merely a valid file", %{id: id} do
      seed(id, [
        "CREATE TABLE kv (v TEXT)",
        "INSERT INTO kv VALUES ('a')",
        "INSERT INTO kv VALUES ('b')",
        "INSERT INTO kv VALUES ('c')"
      ])

      scratch = "restoredrillcmp#{System.unique_integer([:positive])}"
      on_exit(fn -> Fathom.Tenants.delete(scratch) end)

      assert {:ok, _} = Fathom.Tenants.fork(id, scratch)

      {:ok, conn} = ShardExecutor.open(scratch)
      {:ok, result} = ShardExecutor.execute(conn, stmt("SELECT count(*) FROM kv"))
      :ok = ShardExecutor.close(conn)

      assert [[3]] = result.rows,
             "the fork did not carry the source's rows — a restore that loses data would still " <>
               "pass a quick_check-only drill"
    end

    # Scratch tenants must not accumulate: one per sample per run would grow the directory and the
    # object store without bound.
    test "the scratch tenant is cleaned up", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

      before = drill_scratch_rows()
      assert {:ok, _} = RestoreDrillJob.run_full_drill(5)

      assert drill_scratch_rows() == before,
             "a drill fork was left behind; repeated runs would grow the directory unbounded"
    end

    # Expert review 2026-12-01 #15. With local retention on, the scratch fork's idle stop keeps its clean
    # `.db` (+ `.etag` + `.retained`) in the data dir, and the purge only reaches the store: one
    # shard-sized file per sampled shard per run that nothing owns and the retention budget then
    # spends on warm copies of nobody.
    test "the scratch fork's retained LOCAL copy is removed with it", %{id: id} do
      Env.put!(:shard_retain_local_bytes, 64 * 1024 * 1024)
      Env.put!(:shard_retain_min_bytes, 0)
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

      assert {:ok, _} = RestoreDrillJob.run_full_drill(5)

      leaked =
        for name <- File.ls!(Fathom.Shard.data_dir()),
            [scratch, _] <- [String.split(name, ".db", parts: 2)],
            Directory.scratch_id?(scratch),
            do: name

      assert leaked == [],
             "the drill left the scratch fork's local files behind: #{inspect(leaked)}"
    end

    # Audit 2026-11-22 #13. The drill checks the fork out twice and each checkout buffers a Recorder
    # touch; a flush landing AFTER `hard_delete` re-inserts the row as an ordinary `active` v0 shard
    # (scratch = false), which the sweep and `exclude_scratch` never match. Test config turns
    # `:directory_touch` off, which is why the test above could not see it: this one runs with touch ON
    # and flushes the Recorder after the drill, as the 1 s tick does in production.
    test "the Recorder cannot resurrect a scratch fork after the drill dropped it", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])
      Env.put!(:directory_touch, true)

      before = drill_scratch_rows()
      assert {:ok, _} = RestoreDrillJob.run_full_drill(5)
      _ = Fathom.Directory.Recorder.flush()

      assert drill_scratch_rows() == before,
             "a buffered touch re-inserted the dropped scratch fork as a permanent active row"
    end

    # Audit 2026-11-28 #9. `drop_scratch/1` discarded the purge result and deleted the directory row
    # anyway. The erasure sweep finds a leaked fork BY that row, so a failed purge orphaned a full
    # tenant copy that nothing recorded and the source tenant's erasure could not reach. The row must
    # survive a failed purge, marked scratch so the sweep retries it.
    test "a failed purge keeps the scratch row for the sweep to retry", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

      Env.put!(:faulty_purge_shard, fn shard ->
        if Fathom.Directory.scratch_id?(shard), do: {:error, :boom}, else: :pass
      end)

      before = drill_scratch_rows()

      ExUnit.CaptureLog.capture_log(fn -> assert {:ok, _} = RestoreDrillJob.run_full_drill(5) end)

      assert drill_scratch_rows() == before + 1,
             "the scratch row was deleted although its objects were not purged"

      # It is findable by the sweep: a scratch-marked row (stale against a future cutoff).
      future = DateTime.add(DateTime.utc_now(), 3600, :second)
      assert Enum.any?(Directory.stale_scratch_ids(future, 50), &Directory.scratch_id?/1)

      # The sweep's retry purges and deletes it.
      Env.delete!(:faulty_purge_shard)

      for sid <- Directory.stale_scratch_ids(future, 50) do
        :ok = Storage.purge_shard(sid)
        Directory.hard_delete(sid)
      end
    end

    # Audit 2026-11-28 #17. The full drill has no `last_flushed_at` filter and mapped every failed fork
    # to `:fork_failed`, so a brand-new tenant with no stored object (the fork's `:no_source`) stamped a
    # durable `fork_failed` and logged that recovery is broken. Classified like the read drill now.
    test "a never-flushed shard (no stored object) is :absent, not a fork failure", %{id: id} do
      {:ok, _} = Directory.resolve(id)
      assert fetch(id).last_flushed_at == nil, "fixture: the row must never have flushed"
      assert {:ok, nil} = Storage.object_etag(id), "fixture: the object must be absent"

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, summary} = RestoreDrillJob.run_full_drill(10)
          refute Map.has_key?(summary, :fork_failed), inspect(summary)
        end)

      refute log =~ "could not be RESTORED"
      assert fetch(id).last_verify_status == "absent"
    end

    # Audit 2026-11-30 #5. The read drill pairs `:absent` with the `absent_active` signal (a lost object
    # whose flush stamp was dropped); the full drill's new `:absent` mapping dropped it, and recording
    # "absent" moves the shard to the back of the shared rotation, so neither leg reported it.
    test "the full drill reports :absent_active for a long-lived unflushed row", %{id: id} do
      {:ok, _} = Directory.resolve(id)
      born = DateTime.add(DateTime.utc_now(), -3600, :second)
      set_times!(id, born, DateTime.add(born, 1800, :second))
      assert fetch(id).last_flushed_at == nil, "fixture: the flush stamp must be absent"

      ref = attach_absent_active()

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, %{absent: 1}} = RestoreDrillJob.run_full_drill(10)
      end)

      assert_received {:absent_active, ^ref, %{count: 1}}
      assert fetch(id).last_verify_status == "absent"
    end

    test "a flushed shard whose object is gone is :lost", %{id: id} do
      {:ok, _} = Directory.resolve(id)

      {1, _} =
        Fathom.Repo.update_all(from(s in DirShard, where: s.shard_id == ^id),
          set: [last_flushed_at: DateTime.utc_now()]
        )

      assert {:ok, nil} = Storage.object_etag(id), "fixture: the object must be absent"

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, %{lost: 1}} = RestoreDrillJob.run_full_drill(10)
      end)

      assert fetch(id).last_verify_status == "lost"
    end

    # Off by default: a fork is a full object copy, so this costs real storage I/O per sample where
    # the read-only drill costs a GET. Raising read-only coverage must not silently multiply that.
    test "it is inert unless :restore_drill_full_sample is set", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)"])
      Env.delete!(:restore_drill_full_sample)

      before = drill_scratch_rows()
      assert :ok = perform_job(RestoreDrillJob, %{})
      assert drill_scratch_rows() == before, "the full drill ran without being enabled"
    end
  end

  # Counts scratch forks only. The prefix is distinct from this file's own `drill_<n>` source ids,
  # and counts ALL statuses on purpose: if cleanup ever regressed to `Tenants.delete/1` the row
  # would survive as a tombstone, which is precisely the unbounded growth this asserts against.
  describe "snapshot health (#48)" do
    # Snapshots had NO health signal at all: `sample_for_drill/1` samples directory ROWS, and a
    # snapshot is a storage object with no row. So the one class of stored data an operator reaches
    # for during a point-in-time recovery was the one class nothing ever checked — discovered
    # corrupt at exactly the moment it was needed.
    test "a corrupt snapshot is reported, not silently passed over", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])
      :ok = Fathom.Shard.Storage.snapshot(id, "snap1")

      test_pid = self()
      handler = "snapdrill-#{id}"

      :telemetry.attach(
        handler,
        [:fathom, :restore_drill, :snapshot_result],
        fn _e, _m, meta, _ -> send(test_pid, {:snapshot, meta.status, meta.snapshot_id}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      assert {:ok, _} = RestoreDrillJob.run_drill(5)
      assert_receive {:snapshot, :ok, "snap1"}, 2_000

      # Now corrupt the stored snapshot and prove the drill NOTICES. Without this the test would
      # only show the happy path, which any no-op implementation also passes.
      snap_path = Path.join(remote_dir(), "#{id}@snap-snap1.db")
      assert File.exists?(snap_path), "fixture: the snapshot object is not where expected"
      File.write!(snap_path, String.duplicate("garbage", 500))

      assert {:ok, _} = RestoreDrillJob.run_drill(5)
      assert_receive {:snapshot, status, "snap1"}, 2_000
      assert status in [:corrupt, :error], "a corrupt snapshot passed the drill as #{status}"

      # THE DURABLE COLUMN, not just the telemetry (expert review 2026-08-26 #37).
      #
      # record_verification/2 used to run BEFORE verify_snapshots/1, and the snapshot statuses were
      # discarded — so a shard whose only snapshot is corrupt recorded last_verify_status = "ok".
      # This module's moduledoc claims "a failure is queryable"; that held for the live object
      # only, and a DR audit query returned a clean fleet while snapshots rotted.
      {:ok, row} = Directory.get(id)

      refute row.last_verify_status == "ok",
             "the live object is fine but its only snapshot is corrupt, and the shard still " <>
               "records \"ok\" — a DR audit query would call this fleet healthy"

      assert row.last_verify_status in ["corrupt", "error"]
    end

    # The other swallow on the same path. `{:error, {:s3_list_status, 403}}` — a bucket-policy
    # change, an endpoint misconfig, a credential rotation — used to match a bare `_` and return
    # :ok with no log, no telemetry and no counter, so snapshot verification could be dead
    # FLEET-WIDE while every run reported every shard fine.
    test "a failed snapshot LIST is reported, not swallowed as healthy", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

      test_pid = self()
      handler = "snaplist-#{id}"

      :telemetry.attach(
        handler,
        [:fathom, :restore_drill, :snapshot_result],
        fn _e, _m, meta, _ -> send(test_pid, {:snapshot, meta.status}) end,
        nil
      )

      # Make list_snapshots/1 fail the way a bucket-policy change does. FaultyStorage delegates
      # everything else to Local, so the seeded object above is still the one the drill pulls.
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

      on_exit(fn ->
        :telemetry.detach(handler)
        Application.delete_env(:fathom, :storage_list_snapshots_error)
      end)

      Application.put_env(:fathom, :storage_list_snapshots_error, {:s3_list_status, 403})

      assert {:ok, _} = RestoreDrillJob.run_drill(5)

      assert_receive {:snapshot, :list_failed}, 2_000

      {:ok, row} = Directory.get(id)

      refute row.last_verify_status == "ok",
             "snapshot verification could not run at all, and the shard still records \"ok\""
    end
  end

  defp drill_scratch_rows do
    Fathom.Repo.aggregate(from(s in DirShard, where: like(s.shard_id, "restoredrill%")), :count)
  end

  defp attach do
    ref = make_ref()
    test = self()

    :telemetry.attach(
      {__MODULE__, ref},
      [:fathom, :restore_drill, :result],
      fn _e, _m, %{status: s}, _ -> send(test, {:drill, ref, s}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach({__MODULE__, ref}) end)
    ref
  end

  test "a healthy, schema-matching object verifies :ok and stamps the row", %{id: id} do
    seed(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('x')"])
    ref = attach()

    assert {:ok, %{ok: 1}} = RestoreDrillJob.run_drill(10)
    assert_received {:drill, ^ref, :ok}

    row = fetch(id)
    assert row.last_verify_status == "ok"
    assert row.last_verified_at != nil
  end

  test "a corrupt stored object is flagged :corrupt", %{id: id} do
    seed(id, ["CREATE TABLE t (v TEXT)"])
    File.write!(Path.join(remote_dir(), "#{id}.db"), "definitely not a sqlite database")

    ref = attach()
    assert {:ok, summary} = RestoreDrillJob.run_drill(10)
    assert summary[:corrupt] == 1
    assert_received {:drill, ^ref, :corrupt}
    assert fetch(id).last_verify_status == "corrupt"
  end

  # Expert review 2026-10-15 #9. This test used to pin ANY object-less row as the benign `:absent`,
  # which also swallowed a shard that HAD flushed and whose durable object then vanished out of
  # band: no failure, no alert, discovered when the tenant returned. `:absent` is now only the
  # never-flushed case; a flushed shard with no object is `:lost` (alertable).
  test "a never-flushed directory row with no stored object is :absent (not a failure)", %{id: id} do
    {:ok, _} = Directory.resolve(id)

    ref = attach()
    assert {:ok, %{absent: 1}} = RestoreDrillJob.run_drill(10)
    assert_received {:drill, ^ref, :absent}
    assert fetch(id).last_verify_status == "absent"
  end

  test "a FLUSHED shard whose stored object vanished is :lost (a failure)", %{id: id} do
    seed(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('x')"])
    # The stamp the flush path writes; `seed` drains through the real flush but a Local-backend
    # unit run may not have recorded it yet, so make the precondition explicit.
    Directory.record_flush_batch([{id, DateTime.utc_now()}])
    assert fetch(id).last_flushed_at, "fixture: the shard must have a last_flushed_at"
    File.rm!(Path.join(remote_dir(), "#{id}.db"))

    ref = attach()
    assert {:ok, %{lost: 1}} = RestoreDrillJob.run_drill(10)
    assert_received {:drill, ^ref, :lost}
    assert fetch(id).last_verify_status == "lost"
  end

  # Expert review 2026-11-07 #67(b) (tenant-lifecycle#7). `absent` with a NULL `last_flushed_at` is the
  # benign "brand-new tenant" by design (D5: the Recorder's flush stamp is best-effort, and a false
  # `:lost` trains operators to ignore the alarm), so it stays `:absent` and a non-failure. But a row
  # that stayed ACTIVE for longer than a flush interval after it was created has flushed, so its
  # missing object is suspicious: surfaced as `[:fathom, :restore_drill, :absent_active]`.
  describe "an absent object on a row that was active long after creation (expert review 2026-11-07 #67)" do
    defp attach_absent_active do
      ref = make_ref()
      test = self()

      :telemetry.attach(
        {__MODULE__, :absent_active, ref},
        [:fathom, :restore_drill, :absent_active],
        fn _e, m, _meta, _ -> send(test, {:absent_active, ref, m}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach({__MODULE__, :absent_active, ref}) end)
      ref
    end

    defp set_times!(id, inserted_at, last_active_at) do
      {1, _} =
        Fathom.Repo.update_all(from(s in DirShard, where: s.shard_id == ^id),
          set: [inserted_at: inserted_at, last_active_at: last_active_at]
        )
    end

    test "is reported as :absent_active but stays :absent (not a failure)", %{id: id} do
      {:ok, _} = Directory.resolve(id)
      born = DateTime.add(DateTime.utc_now(), -3600, :second)
      set_times!(id, born, DateTime.add(born, 1800, :second))
      row = fetch(id)
      assert row.last_flushed_at == nil, "fixture: the flush stamp was lost"
      assert {:ok, nil} = Storage.object_etag(id), "fixture: the object must be absent"

      ref = attach_absent_active()
      assert {:ok, %{absent: 1}} = RestoreDrillJob.run_drill(10)

      assert_received {:absent_active, ^ref, %{count: 1}}
      assert fetch(id).last_verify_status == "absent"
    end

    test "a genuinely brand-new row (active only within a flush interval) is silent", %{id: id} do
      {:ok, _} = Directory.resolve(id)
      born = DateTime.add(DateTime.utc_now(), -3600, :second)
      set_times!(id, born, DateTime.add(born, 1, :second))

      ref = attach_absent_active()
      assert {:ok, %{absent: 1}} = RestoreDrillJob.run_drill(10)

      refute_received {:absent_active, ^ref, _}
    end
  end

  # Expert review 2026-11-07 #67(a). `perform/1` runs the read drill and then the full drill, and for
  # a shard in BOTH samples the full drill's `restore_one` recorded its own verdict over the read
  # drill's. The full drill's `ok` is the weaker one ("the fork copied and `count(*)` per table
  # matched" — answerable from the smallest index b-tree without reading a table data page), so a
  # corrupt tenant read `ok` in the durable column the DR audit query reads.
  #
  # The fixture is the repo's own "index/table divergence" object: `integrity_check` fails while
  # `quick_check` — and `count(*)` — pass (asserted below, per AGENTS.md's fixture rule).
  test "the full drill never overwrites a stored failure with its weaker ok", %{id: id} do
    seed(id, [
      "CREATE TABLE t (a INTEGER, b INTEGER)",
      "CREATE INDEX i ON t (a)",
      "INSERT INTO t VALUES (1, 2)",
      "INSERT INTO t VALUES (3, 4)"
    ])

    path = Path.join(remote_dir(), "#{id}.db")
    {:ok, conn} = Fathom.Shard.Connection.open(path)
    :ok = Fathom.Shard.Connection.exec(conn, "PRAGMA writable_schema=ON")

    {:ok, _} =
      Fathom.Shard.Connection.query(
        conn,
        "UPDATE sqlite_master SET sql='CREATE INDEX i ON t (b)' WHERE name='i'",
        []
      )

    :ok = Fathom.Shard.Connection.exec(conn, "PRAGMA writable_schema=OFF")
    Fathom.Shard.Connection.close(conn)

    assert {:ok, [["ok"]]} == quick_check(path), "fixture: quick_check must be blind to it"

    # Fixture: the FULL drill, on its own, cannot see it — it reports ok. This is what makes the
    # overwrite below a defect rather than a correct re-verification.
    assert {:ok, %{ok: 1}} = RestoreDrillJob.run_full_drill(10)
    assert fetch(id).last_verify_status == "ok"

    # The read drill finds it...
    assert {:ok, %{corrupt: 1}} = RestoreDrillJob.run_drill(10)
    assert fetch(id).last_verify_status == "corrupt"

    # ...and the full drill, running right after it in the same `perform/1`, must not undo that.
    assert {:ok, %{ok: 1}} = RestoreDrillJob.run_full_drill(10)

    assert fetch(id).last_verify_status == "corrupt",
           "the full drill's weaker ok replaced the read drill's corrupt verdict"
  end

  test "the full drill still records its OWN failures over an ok", %{id: id} do
    seed(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('x')"])
    assert {:ok, %{ok: 1}} = RestoreDrillJob.run_drill(10)
    assert fetch(id).last_verify_status == "ok"

    # `keep_failure` only protects an existing failure from an ok; a failure always lands.
    assert 1 == Directory.record_verification(id, "restored_mismatch", keep_failure: true)
    assert fetch(id).last_verify_status == "restored_mismatch"

    # And a fresh (never verified) row takes the full drill's ok.
    other = id <> "b"
    {:ok, _} = Directory.resolve(other)
    assert 1 == Directory.record_verification(other, "ok", keep_failure: true)
    assert fetch(other).last_verify_status == "ok"
  end

  test "the full-drill scratch id is digits-only (reserved shape) and not unique_integer-based" do
    a = RestoreDrillJob.scratch_id()
    assert Directory.scratch_id?(a)
    # Wall-clock millis lead, so ids from before a VM restart cannot collide with new ones.
    assert String.starts_with?(a, Directory.scratch_prefix() <> "1")
  end

  # Expert review 2026-10-15 #11: VACUUM INTO copies a divergent index verbatim and quick_check
  # cannot see it; the drill must use integrity_check or a stale stored object reads :ok.
  test "a stored object with index/table divergence is flagged :corrupt", %{id: id} do
    seed(id, [
      "CREATE TABLE t (a INTEGER, b INTEGER)",
      "CREATE INDEX i ON t (a)",
      "INSERT INTO t VALUES (1, 2)",
      "INSERT INTO t VALUES (3, 4)"
    ])

    path = Path.join(remote_dir(), "#{id}.db")
    {:ok, conn} = Fathom.Shard.Connection.open(path)
    :ok = Fathom.Shard.Connection.exec(conn, "PRAGMA writable_schema=ON")

    {:ok, _} =
      Fathom.Shard.Connection.query(
        conn,
        "UPDATE sqlite_master SET sql='CREATE INDEX i ON t (b)' WHERE name='i'",
        []
      )

    :ok = Fathom.Shard.Connection.exec(conn, "PRAGMA writable_schema=OFF")
    Fathom.Shard.Connection.close(conn)

    assert {:ok, [["ok"]]} == quick_check(path), "fixture: quick_check must be blind to it"

    assert {:ok, summary} = RestoreDrillJob.run_drill(10)
    assert summary[:corrupt] == 1
  end

  defp quick_check(path) do
    {:ok, conn} = Fathom.Shard.Connection.open(path)
    {:ok, %{rows: rows}} = Fathom.Shard.Connection.query(conn, "PRAGMA quick_check", [])
    Fathom.Shard.Connection.close(conn)
    {:ok, rows}
  end

  # Expert review 2026-09-05 #33. Since expert review 2026-08-01 #24 the S3 backend maps a steal
  # sentinel to `{:absent, etag}` (a true absence is `{:absent, nil}`), which made the drill's
  # `{:ok, etag}` + missing-temp -> `:sentinel` branch UNREACHABLE — a stranded sentinel (a tenant's
  # only copy lived on a node that died before its first flush) was silently recorded as the benign
  # `:absent`. This drives the real S3 backend against the mock so the steal plants a genuine
  # sentinel; pre-fix `run_drill` returns `%{absent: 1}`, post-fix `%{sentinel: 1}`.
  test "a steal sentinel at the data key is :sentinel, not :absent (#33)", %{id: id} do
    store = start_s3_store(%{"#{id}.lock" => dead_lock()})

    assert {:ok, %{took_over: true}} = S3.acquire_lease(id, "stealer@node#2", 30_000)

    assert S3EtagStore.meta_of(store, "#{id}.db")[@sentinel_meta] == "1",
           "the steal must plant a sentinel at the data key"

    {:ok, _} = Directory.resolve(id)

    ref = attach()
    assert {:ok, %{sentinel: 1}} = RestoreDrillJob.run_drill(10)
    assert_received {:drill, ^ref, :sentinel}

    assert fetch(id).last_verify_status == "sentinel",
           "a stranded steal sentinel must be recorded as :sentinel, not the benign :absent"
  end

  test "a valid object whose user_version disagrees with the directory is :schema_mismatch",
       %{id: id} do
    seed(id, ["CREATE TABLE t (v TEXT)"])
    # The object's user_version is 0 (never migrated); make the directory claim v5.
    {1, _} =
      Repo.update_all(from(s in DirShard, where: s.shard_id == ^id), set: [schema_version: 5])

    ref = attach()
    assert {:ok, %{schema_mismatch: 1}} = RestoreDrillJob.run_drill(10)
    assert_received {:drill, ^ref, :schema_mismatch}
    assert fetch(id).last_verify_status == "schema_mismatch"
  end

  test "sample_for_drill orders least-recently-verified first (NULLS, then oldest)", %{id: id} do
    {:ok, _} = Directory.resolve(id)
    older = "#{id}_older"
    newer = "#{id}_newer"
    {:ok, _} = Directory.resolve(older)
    {:ok, _} = Directory.resolve(newer)
    on_exit(fn -> for s <- [older, newer], do: Shards.drain(s, 1_000) end)

    now = DateTime.utc_now()
    stamp(older, DateTime.add(now, -3600, :second))
    stamp(newer, now)
    # `id` is left never-verified (NULL).

    ordered = Enum.map(Directory.sample_for_drill(3), & &1.shard_id)

    assert ordered == [id, older, newer],
           "NULL first, then oldest last_verified_at (#{inspect(ordered)})"
  end

  test "perform is a no-op when :restore_drill_sample is unset (gated off)", %{id: id} do
    Env.delete!(:restore_drill_sample)
    seed(id, ["CREATE TABLE t (v TEXT)"])

    ref = attach()
    assert :ok = RestoreDrillJob.perform(%Oban.Job{})
    refute_received {:drill, ^ref, _}
    assert fetch(id).last_verified_at == nil, "the gated-off drill must not touch any row"
  end

  defp fetch(id), do: Repo.get_by!(DirShard, shard_id: id)

  defp stamp(id, at) do
    {1, _} =
      Repo.update_all(from(s in DirShard, where: s.shard_id == ^id), set: [last_verified_at: at])
  end

  defp remote_dir, do: Fathom.Shard.Storage.Local.dir()
  # Expert review 2026-08-26 #24. Snapshots are immutable objects at immutable keys, and nothing
  # recorded that one had already been verified — so every run re-downloaded and re-verified EVERY
  # snapshot of every sampled shard, forever. With GFS retention at `24h,7d,4w` a shard carries up
  # to ~35 snapshots; at `restore_drill_sample: 50` that is up to ~1 750 full-object GETs per run
  # re-checking identical bytes. The moduledoc's cost model ("the read-only drill costs a GET") was
  # accurate only for shards with ZERO snapshots, and the budget silently multiplied by the
  # retention depth every time retention widened — with no signal, because the work still
  # "succeeded".
  #
  # Tested on the PURE selector rather than by counting GETs through the drill: the rotation rule
  # is the thing worth pinning, and it has no clock or storage in it.
  describe "snapshot verification rotates instead of re-checking everything (#24)" do
    defp snaps(n), do: for(i <- 1..n, do: %{id: "s#{i}", bytes: 1})

    test "verifies the newest every run, plus exactly one older" do
      selected = RestoreDrillJob.select_for_verification(snaps(10), 0)

      assert length(selected) == 2,
             "the drill is verifying #{length(selected)} of 10 snapshots — pre-fix it was all 10"

      assert hd(selected).id == "s1", "the newest must be checked every run"
    end

    test "ROTATES — it does not truncate to the k newest" do
      # The distinction the finding is explicit about. Capping to the newest few is cheaper and is
      # the WRONG answer: an old snapshot is exactly the one an operator reaches for in a
      # point-in-time recovery, and it would then never be checked at all.
      all = snaps(6)

      covered =
        for run <- 0..(RestoreDrillJob.coverage_runs(6) - 1),
            %{id: id} <- RestoreDrillJob.select_for_verification(all, run),
            into: MapSet.new(),
            do: id

      for %{id: id} <- all do
        assert MapSet.member?(covered, id),
               "#{id} is never verified within the published coverage period — the rotation " <>
                 "truncates instead of rotating, so an old snapshot rots unchecked"
      end
    end

    test "the published coverage period is the real one" do
      # The guarantee is only a guarantee if the number an operator reads is the number that holds.
      for count <- [2, 3, 6, 35] do
        all = snaps(count)

        covered =
          for run <- 0..(RestoreDrillJob.coverage_runs(count) - 1),
              %{id: id} <- RestoreDrillJob.select_for_verification(all, run),
              into: MapSet.new(),
              do: id

        assert MapSet.size(covered) == count,
               "coverage_runs(#{count}) = #{RestoreDrillJob.coverage_runs(count)} runs covered " <>
                 "only #{MapSet.size(covered)} of #{count} snapshots"
      end
    end

    test "degenerate sizes are handled" do
      assert RestoreDrillJob.select_for_verification([], 3) == []
      assert [%{id: "s1"}] = RestoreDrillJob.select_for_verification(snaps(1), 7)
      assert RestoreDrillJob.coverage_runs(0) == 1
      assert RestoreDrillJob.coverage_runs(1) == 1
    end
  end

  # Expert review 2026-10-13 #26. Symptom: drills ran serially with no per-shard timeout, so ONE
  # shard whose pull never returns stalled the whole run and no other shard was verified. Now each
  # shard has a deadline; the hung one is killed, recorded as an error (durably), and the rest are
  # verified.
  describe "a hung shard does not stall the drill (expert review 2026-10-13 #26)" do
    test "the run completes, verifies the others, and records the hung one as :error", %{id: id} do
      hung = id <> "_hung"

      on_exit(fn ->
        Shards.drain(hung, 2_000)
        Storage.purge_shard(hung)
      end)

      for sid <- [id, hung],
          do: seed(sid, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

      Env.put!(
        :faulty_before,
        {:pull, fn sid -> if sid == hung, do: Process.sleep(60_000) end}
      )

      Env.put!(:restore_drill_shard_timeout_ms, 300)

      t0 = System.monotonic_time(:millisecond)
      assert {:ok, summary} = RestoreDrillJob.run_drill(10)
      assert System.monotonic_time(:millisecond) - t0 < 5_000

      assert summary[:ok] >= 1, "the healthy shard was not verified: #{inspect(summary)}"
      assert summary[:error] >= 1, "the hung shard was not reported: #{inspect(summary)}"
      assert Repo.get_by!(DirShard, shard_id: hung).last_verify_status == "error"
      assert Repo.get_by!(DirShard, shard_id: id).last_verify_status == "ok"
    end
  end

  describe "its scans take a BackgroundScanGate permit (expert review 2026-10-29 #3)" do
    # `integrity_check` is O(rows) on one dirty-IO thread. The drill used to run eight of them at
    # once with no bound; its verify now waits for a permit. Pre-fix nothing ever queued on the gate,
    # so `waiting` never reached 1 and this fails at the first assertion.
    test "a saturated gate holds the verify back until a permit frees up", %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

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

      task = Task.async(fn -> RestoreDrillJob.run_drill(10) end)

      Await.until(
        fn -> Fathom.Shard.BackgroundScanGate.stats().waiting >= 1 end,
        "condition never held",
        2_000
      )

      assert Task.yield(task, 50) == nil, "the drill scanned without a permit"

      send(holder, :stop)
      assert {:ok, summary} = Task.await(task, 10_000)

      assert summary[:ok] >= 1,
             "the drill did not finish once a permit freed: #{inspect(summary)}"

      assert %{held: 0, waiting: 0} = Fathom.Shard.BackgroundScanGate.stats()
    end

    # Expert review of e5f45291 (2026-10-31). Symptom: the time a shard spent queued for a permit
    # counted against its per-shard deadline, so a rollout holding the gate got healthy shards
    # killed and durably recorded as "error": a false durability alarm. Here the gate stays full for
    # longer than the whole per-shard deadline. Pre-fix the shard is killed in the queue (:error).
    test "time spent waiting for a permit does not count against the per-shard deadline",
         %{id: id} do
      seed(id, ["CREATE TABLE kv (v TEXT)", "INSERT INTO kv VALUES ('a')"])

      Env.put!(:background_scan_permits, 1)
      Env.put!(:restore_drill_shard_timeout_ms, 2_000)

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

      task = Task.async(fn -> RestoreDrillJob.run_drill(10) end)

      Await.until(
        fn -> Fathom.Shard.BackgroundScanGate.stats().waiting >= 1 end,
        "condition never held",
        2_000
      )

      # Past the whole deadline, with the shard still queued.
      assert Task.yield(task, 2_500) == nil
      send(holder, :stop)

      assert {:ok, summary} = Task.await(task, 10_000)

      refute summary[:error],
             "a queued shard was killed and recorded as a failure: #{inspect(summary)}"

      assert summary[:ok] >= 1
      assert Repo.get_by!(DirShard, shard_id: id).last_verify_status == "ok"
    end
  end
end
