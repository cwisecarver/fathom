defmodule Fathom.Migrator.CopyReplayLimitsTest do
  @moduledoc """
  Expert review 2026-12-01 #1: the migration replay handle runs a tenant's own triggers with
  bounds.

  Every replayed step INSERTs into `django_migrations`, so a tenant-created `AFTER INSERT` trigger on
  that table runs inside fathom's process. The replay handle is not a tenant handle (no authorizer:
  replay is DDL, and `VACUUM INTO` is an internal ATTACH), so before this fix it had SQLite's
  defaults: no statement deadline and a 1e9-byte length limit. Probed at HEAD 80b03e30: one
  `printf('%.*c', 900000000, 'x')` in the trigger took the node's RSS from 153 MB to 1.3 GB, and a
  cross-join trigger ran past 20 s.

  The two tests plant exactly those triggers on the source shard, as a tenant could through Hrana
  (`BLOCK_TENANT_DDL` is off by default), and replay a chain that inserts into `django_migrations`.
  The fixture asserts its own precondition: the trigger is present and, on an unbounded handle,
  fires (the "control" test), so a pass is not a trigger that never ran.

  Not covered, deliberately: triggers are still ENABLED on the replay handle. That is a policy
  decision recorded in the progress log, not a bound.
  """
  # Not async: `:replay_*` are global application env.
  use ExUnit.Case, async: false

  alias Fathom.Migrator.Copy
  alias Fathom.Shard.Connection
  alias Fathom.Test.Env

  setup do
    base = Path.join(System.tmp_dir!(), "fathom_replaylim_#{System.unique_integer([:positive])}")
    source = base <> "-old.db"
    dest = base <> "-new.db"

    on_exit(fn ->
      for path <- [source, dest], suffix <- ["", "-wal", "-shm"], do: File.rm(path <> suffix)
    end)

    {:ok, conn} = Connection.open(source)

    :ok =
      Connection.exec(
        conn,
        "CREATE TABLE django_migrations (id INTEGER PRIMARY KEY, app TEXT, name TEXT, applied TEXT)"
      )

    :ok = Connection.exec(conn, "CREATE TABLE sink (n INTEGER)")
    :ok = Connection.exec(conn, "PRAGMA wal_checkpoint(TRUNCATE)")
    Connection.close(conn)

    %{source: source, dest: dest}
  end

  defp plant_trigger(source, body) do
    {:ok, conn} = Connection.open(source)

    :ok =
      Connection.exec(
        conn,
        "CREATE TRIGGER evil AFTER INSERT ON django_migrations BEGIN #{body} END"
      )

    :ok = Connection.exec(conn, "PRAGMA wal_checkpoint(TRUNCATE)")
    Connection.close(conn)
  end

  defp chain do
    [{1, [{"INSERT INTO django_migrations (app, name, applied) VALUES ('a', '0001', 'x')", []}]}]
  end

  test "control: the planted trigger fires on the replay handle when it is not bounded", ctx do
    # Not a bound at all: a trigger that only records that it ran. If this does not insert, the two
    # tests below pass for a trigger that never fired.
    plant_trigger(ctx.source, "INSERT INTO sink VALUES (1);")

    assert :ok = Copy.migrate_chain(ctx.source, ctx.dest, chain(), shard_id: "limits_control")

    {:ok, conn} = Connection.open(ctx.dest)
    assert {:ok, %{rows: [[1]]}} = Connection.query(conn, "SELECT count(*) FROM sink", [])
    Connection.close(conn)
  end

  test "a trigger that builds a string past the length limit fails the replay, not the node",
       ctx do
    # 900 MB in the probe; here 2 MiB against a 1 MiB limit, so the test allocates nothing large.
    Env.put!(:replay_limit_length, 1_048_576)
    plant_trigger(ctx.source, "INSERT INTO sink SELECT length(printf('%.*c', 2000000, 'x'));")

    assert {:error, reason} =
             Copy.migrate_chain(ctx.source, ctx.dest, chain(), shard_id: "limits_len")

    assert inspect(reason) =~ "too big",
           "the replay handle accepted a #{2_000_000}-byte string under a 1 MiB limit: #{inspect(reason)}"
  end

  test "a trigger that runs past the statement deadline is interrupted", ctx do
    Env.put!(:replay_statement_timeout_ms, 300)

    # A 3-way cross join over a recursive CTE: ~1-2 s unbounded, so the pre-fix run FINISHES and
    # the test fails fast on `:ok` instead of hanging (a 4-way join ran past 20 s in the probe).
    plant_trigger(ctx.source, """
    INSERT INTO sink
    WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 600)
    SELECT count(*) FROM c a, c b, c d;
    """)

    started = System.monotonic_time(:millisecond)

    assert {:error, reason} =
             Copy.migrate_chain(ctx.source, ctx.dest, chain(), shard_id: "limits_time")

    elapsed = System.monotonic_time(:millisecond) - started

    assert inspect(reason) =~ "interrupt",
           "expected the statement to be interrupted, got #{inspect(reason)}"

    assert elapsed < 10_000, "the deadline fired after #{elapsed} ms against a 300 ms budget"
  end
end
