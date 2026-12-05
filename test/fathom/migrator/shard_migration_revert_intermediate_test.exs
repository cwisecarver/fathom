defmodule Fathom.Migrator.ShardMigrationRevertIntermediateTest do
  @moduledoc """
  Expert review 2026-12-01 #5: a non-adjacent revert must not silently discard the writes made on
  the version it skips.

  `revert(3, 1)` on a shard that went 1 -> 2 -> 3 restores `<shard>@1`. The write-age guard compares
  `last_active_at` with the cutover to the LIVE version (v3), so a shard that was quiet since
  migrating to v3 passes, and every write made while it sat on v2 (recoverable only from `<shard>@2`,
  which the warning does not name and which retires on its own schedule) is gone from live. Probed at
  HEAD 80b03e30: the unforced RevertJob returned `:ok` and the live rows were `[[1, "v1-era"]]`.

  `retained_version` (the version before the last cutover) is the signal. Pinned: a retained version
  strictly between the target and the live one refuses unforced, force proceeds, and the cases that
  must NOT refuse still do not (the adjacent revert, and a chain-jumper that never lived on the
  skipped version).
  """
  use Fathom.DataCase, async: false
  use Oban.Testing, repo: Fathom.Repo

  import ExUnit.CaptureLog

  alias Fathom.Migrator.{RevertJob, ShardMigration}
  alias Fathom.Shard.{Connection, Storage}
  alias Fathom.{Directory, Migrator}

  @v2 [
    "ALTER TABLE app_thing ADD COLUMN created_at TEXT",
    "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0002_add_created_at', 'now')"
  ]
  @v3 [
    "CREATE TABLE app_tag (id INTEGER PRIMARY KEY, label TEXT)",
    "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0003_add_tags', 'now')"
  ]

  setup do
    shard = "revmid_#{System.unique_integer([:positive])}"

    on_exit(fn ->
      for path <- Path.wildcard(Path.join(remote_dir(), "#{shard}*")), do: File.rm(path)

      for path <- Path.wildcard(Path.join([Fathom.Shard.data_dir(), "#{shard}*"])),
          do: File.rm(path)
    end)

    %{shard: shard}
  end

  defp remote_dir, do: Storage.Local.dir()

  defp seed_v1!(shard) do
    seed = Path.join(System.tmp_dir!(), "seed_#{shard}_#{System.unique_integer([:positive])}.db")
    {:ok, conn} = Connection.open(seed)
    :ok = Connection.exec(conn, "CREATE TABLE app_thing (id INTEGER PRIMARY KEY, name TEXT)")
    :ok = Connection.exec(conn, "INSERT INTO app_thing (id, name) VALUES (1, 'v1-era')")

    :ok =
      Connection.exec(
        conn,
        "CREATE TABLE django_migrations (id INTEGER PRIMARY KEY, app TEXT, name TEXT, applied TEXT)"
      )

    :ok =
      Connection.exec(
        conn,
        "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0001_initial', 'now')"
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

  defp live_rows(shard) do
    tmp = Path.join(System.tmp_dir!(), "chk_#{shard}_#{System.unique_integer([:positive])}.db")
    {:ok, _} = Storage.pull(shard, tmp)
    {:ok, conn} = Connection.open(tmp)
    {:ok, %{rows: rows}} = Connection.query(conn, "SELECT name FROM app_thing ORDER BY id", [])
    rows = List.flatten(rows)
    {:ok, %{rows: [[uv]]}} = Connection.query(conn, "PRAGMA user_version", [])
    Connection.close(conn)
    for s <- ["", "-wal", "-shm"], do: File.rm(tmp <> s)
    {rows, uv}
  end

  # v1 -> v2 (retains @1), a write on v2 (the data a non-adjacent revert would lose), v2 -> v3
  # (retains @2) with NO use since: the write-age guard sees a quiet shard.
  defp at_v3_after_writes_on_v2!(shard) do
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "add created_at", @v2)
    {:ok, _} = Migrator.release(3, "add tags", @v3)
    {:ok, _} = ShardMigration.run(shard, 2)

    tmp = Path.join(System.tmp_dir!(), "w_#{shard}_#{System.unique_integer([:positive])}.db")
    {:ok, _} = Storage.pull(shard, tmp)
    {:ok, conn} = Connection.open(tmp)
    :ok = Connection.exec(conn, "INSERT INTO app_thing (id, name) VALUES (2, 'v2-era')")
    :ok = Connection.exec(conn, "PRAGMA wal_checkpoint(TRUNCATE)")
    Connection.close(conn)
    :ok = Storage.flush(shard, tmp)
    for s <- ["", "-wal", "-shm"], do: File.rm(tmp <> s)

    {:ok, _} = ShardMigration.run(shard, 3)
    assert {:ok, %{schema_version: 3, retained_version: 2}} = Directory.get(shard)

    # The guard's own premise: nothing touched the shard since the v3 cutover.
    {:ok, %{last_active_at: la, cutover_at: co}} = Directory.get(shard)
    refute DateTime.compare(la, co) == :gt, "fixture: the shard must read as quiet since v3"
  end

  test "an unforced revert that skips v2 is refused, and nothing is touched", %{shard: shard} do
    at_v3_after_writes_on_v2!(shard)

    assert {:error,
            {:intermediate_writes_discarded,
             %{live_version: 3, retained_version: 2, to_version: 1}}} =
             ShardMigration.revert(shard, 1)

    assert {["v1-era", "v2-era"], 3} = live_rows(shard),
           "the refused revert changed the live object"

    assert {:ok, %{schema_version: 3}} = Directory.get(shard)
  end

  test "the RevertJob cancels on it (deterministic: retrying cannot change the answer)",
       %{shard: shard} do
    at_v3_after_writes_on_v2!(shard)

    capture_log(fn ->
      assert {:cancel, :intermediate_writes_discarded} =
               perform_job(RevertJob, %{"shard_id" => shard, "to_version" => 1})
    end)

    assert {["v1-era", "v2-era"], 3} = live_rows(shard)
  end

  test "with force the skip proceeds (the operator confirmed the discard)", %{shard: shard} do
    at_v3_after_writes_on_v2!(shard)

    assert {:ok, %{from: 3, to: 1}} = ShardMigration.revert(shard, 1, 4242, force: true)
    assert {["v1-era"], 1} = live_rows(shard)
  end

  test "control: the adjacent revert (3 -> 2) is NOT refused by the new guard", %{shard: shard} do
    at_v3_after_writes_on_v2!(shard)

    assert {:ok, %{from: 3, to: 2}} = ShardMigration.revert(shard, 2)
    assert {["v1-era", "v2-era"], 2} = live_rows(shard)
  end

  # Expert review 2026-12-04 #2: the obvious way around the refusal above is to step back one version
  # at a time, and that landed on the same discard. `revert(3, 2)` stamps `last_active_at ==
  # cutover_at` (a quiet shard) and records retained = 3, but the live bytes are the old `@2` copy with
  # every v2-era write in them, so `revert(2, 1)` passed every guard and dropped them unforced.
  test "stepping back one version at a time is refused too: 3 -> 2 then 2 -> 1", %{shard: shard} do
    at_v3_after_writes_on_v2!(shard)
    assert {:ok, %{from: 3, to: 2}} = ShardMigration.revert(shard, 2)
    assert {:ok, %{schema_version: 2, retained_version: 3}} = Directory.get(shard)

    assert {:error,
            {:intermediate_writes_discarded,
             %{live_version: 2, retained_version: 3, to_version: 1}}} =
             ShardMigration.revert(shard, 1)

    assert {["v1-era", "v2-era"], 2} = live_rows(shard),
           "the refused revert changed the live object"

    assert {:ok, %{from: 2, to: 1}} = ShardMigration.revert(shard, 1, 4242, force: true)
    assert {["v1-era"], 1} = live_rows(shard)
  end

  # Review #10: `revert_stranded` queued, hourly, the reverts the guard always refuses, because its
  # pre-filter knew only the write-age guard.
  test "the sweep's pre-filter drops the shards the intermediate guard refuses", %{shard: shard} do
    at_v3_after_writes_on_v2!(shard)

    assert Directory.ids_passing_revert_guards([shard], 1) == [],
           "a revert(3, 1) the guard refuses was queued anyway"

    assert Directory.ids_passing_revert_guards([shard], 2) == [shard]
    assert Directory.ids_passing_revert_guards([], 1) == []
  end

  test "control: a chain-jumper (1 -> 3 in one job, retained 1) reverting to 2 is NOT refused",
       %{shard: shard} do
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "add created_at", @v2)
    {:ok, _} = Migrator.release(3, "add tags", @v3)
    {:ok, _} = ShardMigration.run(shard, 3)
    assert {:ok, %{schema_version: 3, retained_version: 1}} = Directory.get(shard)

    # Retained (1) is BELOW the target (2): the shard never lived on v2, so nothing is skipped. It
    # may still fail later for its own reasons (`<shard>@2` was never created: the chain-jump
    # branch of RevertJob handles that), but never with this guard.
    refute match?(
             {:error, {:intermediate_writes_discarded, _}},
             ShardMigration.revert(shard, 2)
           )
  end
end
