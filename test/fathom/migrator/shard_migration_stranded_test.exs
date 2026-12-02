defmodule Fathom.Migrator.ShardMigrationStrandedTest do
  @moduledoc """
  Expert review 2026-12-01 #11: a shard left on a YANKED version must not be migrated forward over
  that version's DDL when a later version is released.

  The state: an unforced fleet revert refused the shard (`writes_since_cutover`), so it stayed on the
  bad vN; the operator then walked the template back and captured vN+1. HEAD is now vN+1, the shard
  reads as a laggard, and `statement_chain(vN, vN+1)` is just `[vN+1]`: that DDL replayed onto a schema
  that still has vN's, which the capture was never authored against. Probed at HEAD 80b03e30:

    * default (`:enforce`, releases carry a count): `{:ledger_mismatch, ...}`, the tenant QUARANTINED,
      re-quarantined on every cool-off requeue, and invisible to a forced `revert(vN, vN-1)`;
    * with no count on the release: `{:ok, %{from: 2, to: 3}}` with columns `[id, name, bad, good]`
      and all three stamps at v3, i.e. SILENT schema corruption.

  The shard must be left exactly where it is: refused with `:stranded_on_yanked` (the job cancels
  without quarantining), left out of the rollout's selection, and still reachable by a forced revert.
  """
  use Fathom.DataCase, async: false
  use Oban.Testing, repo: Fathom.Repo

  import ExUnit.CaptureLog

  alias Fathom.Migrator.{ShardMigration, ShardMigrationJob}
  alias Fathom.Shard.{Connection, Storage}
  alias Fathom.{Directory, Migrator}

  @bad [
    "ALTER TABLE app_thing ADD COLUMN bad TEXT",
    "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0002_bad', 'now')"
  ]
  @good [
    "ALTER TABLE app_thing ADD COLUMN good TEXT",
    "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0002_good', 'now')"
  ]

  setup do
    shard = "stranded_#{System.unique_integer([:positive])}"

    on_exit(fn ->
      for path <- Path.wildcard(Path.join(Storage.Local.dir(), "#{shard}*")), do: File.rm(path)

      for path <- Path.wildcard(Path.join([Fathom.Shard.data_dir(), "#{shard}*"])),
          do: File.rm(path)
    end)

    %{shard: shard}
  end

  defp seed_v1!(shard) do
    seed = Path.join(System.tmp_dir!(), "seed_#{shard}_#{System.unique_integer([:positive])}.db")
    {:ok, conn} = Connection.open(seed)
    :ok = Connection.exec(conn, "CREATE TABLE app_thing (id INTEGER PRIMARY KEY, name TEXT)")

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

  defp live_columns(shard) do
    tmp = Path.join(System.tmp_dir!(), "cols_#{shard}_#{System.unique_integer([:positive])}.db")
    {:ok, _} = Storage.pull(shard, tmp)
    {:ok, conn} = Connection.open(tmp)
    {:ok, %{rows: rows}} = Connection.query(conn, "PRAGMA table_info(app_thing)", [])
    {:ok, %{rows: [[uv]]}} = Connection.query(conn, "PRAGMA user_version", [])
    Connection.close(conn)
    for s <- ["", "-wal", "-shm"], do: File.rm(tmp <> s)
    {Enum.map(rows, &Enum.at(&1, 1)), uv}
  end

  # v1 -> v2 (the BAD version), v2 yanked (HEAD back to 1: the revert was refused for this shard, so it
  # stays on v2), then the walked-back v3 is captured: HEAD 3, the shard on yanked v2 BELOW it.
  defp stranded_below_head!(shard) do
    seed_v1!(shard)

    # Counts are the template's `django_migrations` rows AFTER each capture: v2 = 0001 + 0002_bad (2).
    {:ok, _} = Migrator.release(2, "bad", @bad, 2)
    {:ok, _} = ShardMigration.run(shard, 2)
    :ok = Migrator.yank(2)

    # v3 was captured on the WALKED-BACK template: 0001 + 0002_good (2), so its pre-capture count is 1,
    # not v2's 2.
    {:ok, _} = Migrator.release(3, "good", @good, 2)
    assert Migrator.head() == 3
    assert {:ok, %{schema_version: 2, status: "active"}} = Directory.get(shard)
  end

  test "run/3 refuses to migrate it forward and leaves it exactly as it was", %{shard: shard} do
    stranded_below_head!(shard)

    assert {:error, {:stranded_on_yanked, 2}} = ShardMigration.run(shard, 3)

    assert {["id", "name", "bad"], 2} = live_columns(shard),
           "the stranded shard's live object was touched"

    assert {:ok, %{schema_version: 2, status: "active"}} = Directory.get(shard),
           "the refusal must not quarantine or restamp the shard"
  end

  test "the job cancels it without quarantining", %{shard: shard} do
    stranded_below_head!(shard)

    capture_log(fn ->
      assert {:cancel, :stranded_on_yanked} =
               perform_job(ShardMigrationJob, %{"shard_id" => shard, "target" => 3})
    end)

    assert {:ok, %{status: "active", schema_version: 2}} = Directory.get(shard)
  end

  test "the rollout leaves its version out of the selection", %{shard: shard} do
    stranded_below_head!(shard)

    assert {_key, unbuildable} = Migrator.unbuildable_versions(3)
    assert 2 in unbuildable, "the rollout would keep offering a shard that can only be refused"

    refute shard in Enum.map(
             Directory.laggards(3, 100, except_versions: unbuildable),
             & &1.shard_id
           )
  end

  # The converse the rollout tests pin (#14): a MIDDLE version yanked AFTER a later one was captured
  # on top of it. The shard on the yanked v2 is exactly one step from v3 and must still go.
  test "control: a shard on a yanked version whose successor was captured ON TOP of it proceeds",
       %{shard: shard} do
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "bad", @bad, 2)
    {:ok, _} = ShardMigration.run(shard, 2)

    {:ok, _} =
      Migrator.release(
        3,
        "on top",
        [
          "CREATE TABLE app_extra (id INTEGER PRIMARY KEY)",
          "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0003_extra', 'now')"
        ],
        3
      )

    :ok = Migrator.yank(2)
    refute Migrator.stranded_on_yanked?(2, 3)

    assert {:ok, %{from: 2, to: 3}} = ShardMigration.run(shard, 3)
  end

  test "control: unknown counts are not provable, so the shard is left to the ledger check",
       %{shard: shard} do
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "bad", @bad)
    {:ok, _} = Migrator.release(3, "good", @good)
    :ok = Migrator.yank(2)

    refute Migrator.stranded_on_yanked?(2, 3)
  end

  test "control: a shard on a LIVE version below HEAD still migrates", %{shard: shard} do
    seed_v1!(shard)
    {:ok, _} = Migrator.release(2, "good", @good)

    assert {:ok, %{from: 1, to: 2}} = ShardMigration.run(shard, 2)
    assert {["id", "name", "good"], 2} = live_columns(shard)
  end
end
