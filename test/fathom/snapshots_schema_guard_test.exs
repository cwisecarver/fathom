defmodule Fathom.SnapshotsSchemaGuardTest do
  @moduledoc """
  The snapshot-restore schema-version guard (expert review 2026-07-19 #7). A snapshot carries the
  schema version its bytes were captured at (the file's `PRAGMA user_version`). Restoring one across a
  migration boundary — a `vN-1` snapshot after the fleet cut to `vN` — would leave the directory
  claiming `vN` over a `vN-1` file: the laggard sweep believes it's migrated and never converges it,
  and `vN` app code reads a `vN-1` schema. `Snapshots.restore` now refuses that without `force`, and
  on `force` reconciles the directory to the restored version so the laggard sweep re-migrates forward.
  Directory is sandboxed (DataCase); storage is real files seeded directly.
  """
  use Fathom.DataCase, async: false

  alias Fathom.{Directory, Snapshots}
  alias Fathom.Shard.{Connection, Storage}
  alias Fathom.Test.Env

  defp uniq, do: "snapguard_#{System.unique_integer([:positive])}"

  # Push a real SQLite file at `user_version` as the shard's live stored object (no coordinator).
  defp seed_object(shard, user_version) do
    tmp = Path.join(System.tmp_dir!(), "seed_#{shard}_#{System.unique_integer([:positive])}.db")
    {:ok, conn} = Connection.open(tmp)
    {:ok, _} = Connection.query(conn, "PRAGMA user_version = #{user_version}", [])
    {:ok, _} = Connection.query(conn, "CREATE TABLE t (x)", [])
    :ok = Connection.close(conn)
    :ok = Storage.flush(shard, tmp)
    for s <- ["", "-wal", "-shm"], do: File.rm(tmp <> s)
  end

  defp cleanup(shard) do
    for s <- [".db", ".db-wal", ".db-shm", ".lock"],
        do: File.rm(Path.join(remote_dir(), shard <> s))

    for snap <- Path.wildcard(Path.join(remote_dir(), "#{shard}@snap-*.db")), do: File.rm(snap)
  end

  # Expert review 2026-08-31 #23: read_user_version opened the snapshot with a full read-WRITE
  # Connection, which runs journal_mode=WAL on a VACUUM INTO snapshot (rollback-journal header mode)
  # — WRITING to the file and creating -wal/-shm. That same temp is the file restore/3 promotes, so
  # the promoted object differed byte-for-byte from the verified snapshot. It now reads the header
  # directly and leaves the file untouched.
  test "reading a snapshot's user_version does not mutate its bytes (#23)" do
    src = Path.join(System.tmp_dir!(), "uvsrc_#{System.unique_integer([:positive])}.db")
    snap = Path.join(System.tmp_dir!(), "uvsnap_#{System.unique_integer([:positive])}.db")
    on_exit(fn -> for p <- [src, snap], s <- ["", "-wal", "-shm"], do: File.rm(p <> s) end)

    {:ok, conn} = Connection.open(src)
    {:ok, _} = Connection.query(conn, "PRAGMA user_version = 7", [])
    {:ok, _} = Connection.query(conn, "CREATE TABLE t (x)", [])
    # VACUUM INTO produces a rollback-journal (non-WAL) snapshot — the exact input a full
    # Connection.open would rewrite to WAL.
    {:ok, _} = Connection.query(conn, "VACUUM INTO '#{snap}'", [])
    :ok = Connection.close(conn)

    refute File.exists?(snap <> "-wal"),
           "fixture: the VACUUM INTO snapshot must start in non-WAL mode"

    before = File.read!(snap)

    assert {:ok, 7} = Snapshots.read_user_version(snap)

    assert File.read!(snap) == before,
           "reading user_version mutated the snapshot bytes — the promoted object would differ " <>
             "from the verified snapshot"

    refute File.exists?(snap <> "-wal"),
           "reading user_version created a -wal, i.e. a WAL conversion of the snapshot"
  end

  # HOLDING the lease, not merely probing it (expert review 2026-08-20 #12).
  #
  # restore/3 used to read `lease_holder/1` and proceed on `:free`. A request landing on another
  # node between that probe and the copy-back cold-opens, acquires the freed lease, pulls the
  # object at etag E and starts serving. Our If-Match: E copy-back then SUCCEEDS, and that node's
  # next flush 412s, re-checks the lock, finds it still its own, resyncs to the new etag and
  # re-uploads its PRE-RESTORE bytes. The restore is silently undone within one flush interval —
  # at maximum operator pressure, with :ok already reported.
  #
  # THE PROPERTY IS THE WINDOW, not the refusal. A probe-only implementation ALSO returns
  # {:error, {:held, _, _}} when someone already holds the lease, so asserting that discriminates
  # nothing — the first draft of this test did exactly that and passed against the bug. What has
  # to be pinned is that no one can ACQUIRE mid-restore, so this injects a competing acquire into
  # the window itself, through FaultyStorage's `run_before(:object_etag)` hook, which fires
  # between the lease decision and the copy-back.
  test "no one can acquire the lease mid-restore (#12)" do
    shard = uniq()
    on_exit(fn -> cleanup(shard) end)
    {:ok, _} = Directory.resolve(shard)
    seed_object(shard, 0)
    {:ok, snap} = Snapshots.create(shard)

    Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
    test_pid = self()

    Env.put!(
      :faulty_before,
      {:object_etag,
       fn ->
         # Exactly what a cold open on another node does in this window.
         send(
           test_pid,
           {:mid_restore_acquire, Storage.acquire_lease(shard, "intruder@node", 30_000)}
         )

         :ok
       end}
    )

    result = Snapshots.restore(shard, snap)

    assert_receive {:mid_restore_acquire, acquired},
                   2_000,
                   "the hook never fired, so the window was never opened and this proves nothing"

    # THE ASSERTION. Pre-fix the restore only PROBED, so the lease was free in this window and the
    # intruder gets it — then serves the shard and re-uploads pre-restore bytes over the snapshot.
    assert match?({:error, _}, acquired),
           "another owner acquired the lease DURING the restore (#{inspect(acquired)}); its next " <>
             "flush will 412, reconcile to the restored etag, and re-upload its pre-restore bytes"

    assert result == :ok

    assert Storage.lease_holder(shard) == :free,
           "restore/3 held the lease and never released it — the shard is now unopenable"
  end

  # The ordinary refusal still holds: a lease already held by someone else is not stolen.
  test "a restore refuses while another owner holds the lease (#12)" do
    shard = uniq()
    on_exit(fn -> cleanup(shard) end)
    {:ok, _} = Directory.resolve(shard)
    seed_object(shard, 0)
    {:ok, snap} = Snapshots.create(shard)

    {:ok, other} = Storage.acquire_lease(shard, "someone-else@node", 30_000)
    assert {:error, {:held, _, _}} = Snapshots.restore(shard, snap)
    :ok = Storage.release_lease(shard, other)

    assert :ok = Snapshots.restore(shard, snap)
    assert Storage.lease_holder(shard) == :free
  end

  test "a cross-version restore is refused without force, and with force reconciles the directory (#7)" do
    shard = uniq()
    on_exit(fn -> cleanup(shard) end)
    {:ok, _} = Directory.resolve(shard)
    seed_object(shard, 0)
    {:ok, snap} = Snapshots.create(shard)

    # The fleet cut over to v2 and this shard migrated: the directory now says 2, the snapshot is v0.
    {:ok, _} = Directory.cutover(shard, 2)
    assert {:ok, %{schema_version: 2}} = Directory.get(shard)

    # A restore across the boundary is refused — it would leave the directory claiming v2 over a v0 file.
    assert {:error, {:schema_version_mismatch, %{snapshot: 0, directory: 2}}} =
             Snapshots.restore(shard, snap)

    assert {:ok, %{schema_version: 2}} = Directory.get(shard), "a refused restore changes nothing"

    # With force, the restore proceeds AND reconciles the directory to the restored version, so the
    # laggard sweep (schema_version 0 < head) converges it forward instead of believing it is migrated.
    assert :ok = Snapshots.restore(shard, snap, force: true)
    assert {:ok, %{schema_version: 0}} = Directory.get(shard)
  end

  # Expert review 2026-12-01 #17. `reconcile_directory_schema/2` swallowed every error, so a Postgres
  # failure in the restamp window left the FILE at v0 while the directory said v2, and `restore/3`
  # returned `:ok`: the shard is invisible to the laggard sweep and to migrate-on-touch, with nothing
  # logged. The failure is injected the way production would see it: the UPDATE raises in Postgres.
  test "a failed directory restamp is an error, not :ok (#17)" do
    shard = uniq()
    on_exit(fn -> cleanup(shard) end)
    {:ok, _} = Directory.resolve(shard)
    seed_object(shard, 0)
    {:ok, snap} = Snapshots.create(shard)
    {:ok, _} = Directory.cutover(shard, 2)

    Fathom.Repo.query!("""
    CREATE OR REPLACE FUNCTION fathom_test_restamp_boom() RETURNS trigger AS $$
    BEGIN RAISE EXCEPTION 'restamp boom'; END $$ LANGUAGE plpgsql
    """)

    Fathom.Repo.query!("""
    CREATE TRIGGER fathom_test_restamp_boom BEFORE UPDATE ON shards
    FOR EACH ROW WHEN (NEW.shard_id = '#{shard}' AND NEW.schema_version = 0)
    EXECUTE FUNCTION fathom_test_restamp_boom()
    """)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:error, {:directory_restamp_failed, _}} =
                 Snapshots.restore(shard, snap, force: true)
      end)

    assert log =~ "directory re-stamp FAILED"
    # The bytes did land: the object is v0, the directory still says 2 (the caller re-stamps).
    assert {:ok, %{schema_version: 2}} = Directory.get(shard)
  end

  test "a same-version restore needs no force and leaves the directory unchanged (#7)" do
    shard = uniq()
    on_exit(fn -> cleanup(shard) end)
    {:ok, _} = Directory.resolve(shard)
    seed_object(shard, 0)
    {:ok, snap} = Snapshots.create(shard)

    # A within-version restore (the common "undo the bad data change" case) is unaffected.
    seed_object(shard, 0)
    assert :ok = Snapshots.restore(shard, snap)
    assert {:ok, %{schema_version: 0}} = Directory.get(shard)
  end

  test "restoring a missing snapshot id returns :snapshot_not_found (#7)" do
    shard = uniq()
    on_exit(fn -> cleanup(shard) end)
    {:ok, _} = Directory.resolve(shard)
    seed_object(shard, 0)

    assert {:error, :snapshot_not_found} = Snapshots.restore(shard, "20260101T000000Z-0000")
  end

  defp remote_dir, do: Fathom.Shard.Storage.Local.dir()
end
