defmodule Fathom.Shard.BusyFenceTest do
  @moduledoc """
  Expert audit 2026-12-01 #29 (decided by the Fable review of the parked items): the write fence is
  re-checked where a statement WAITS.

  `ShardExecutor` reads `WriteFence` once, before the statement. An autocommit DML that passed it and
  then queued behind another stream's write lock used to commit the moment the lock freed, even when
  a terminate had published the fence in between and taken its snapshot: an ACKed write the released
  object never contains (with replication off, the only copy is the kept local file).

  No terminate is needed to reproduce it: `WriteFence.fence/1` is a public publish, and the busy queue
  makes the wait deterministic. The holder takes the lock with `BEGIN IMMEDIATE`, the writer queues
  (asserted on the queue, a real signal), the fence is published, and the holder's ROLLBACK frees the
  lock. Pre-fix the writer commits its row; now it is refused with `{:error, :fenced}` and the row is
  absent. The control proves the queued writer WOULD have committed without the fence.

  async: false: the busy queue and `WriteFence` are node-wide.
  """
  use ExUnit.Case, async: false

  alias Fathom.Shard.{Connection, WriteFence}
  alias Fathom.Test.Env

  @queue Fathom.Shard.Connection.BusyQueue

  setup do
    unless Fathom.Shard.Extension.available?(),
      do: flunk("fathom_udf extension not built: these tests would measure nothing")

    Env.delete!(:query_timeout_ms)

    shard = "busyfence_#{System.unique_integer([:positive])}"
    on_exit(fn -> WriteFence.unfence(shard) end)

    path = Path.join(System.tmp_dir!(), shard <> ".db")
    on_exit(fn -> for s <- ["", "-wal", "-shm"], do: File.rm(path <> s) end)

    {:ok, holder} = Connection.open(path, tenant?: true)
    on_exit(fn -> Connection.close(holder) end)
    :ok = Connection.exec(holder, "CREATE TABLE t (a INTEGER)")

    assert {:ok, _} = q(holder, "BEGIN IMMEDIATE", nil)
    assert {:ok, _} = q(holder, "INSERT INTO t VALUES (0)", nil)

    %{shard: shard, path: path, holder: holder}
  end

  defp q(conn, sql, fence_shard, args \\ []) do
    Connection.query(conn, sql, args,
      deadline: true,
      dml?: String.starts_with?(sql, "INSERT"),
      fence_shard: fence_shard
    )
  end

  defp queued_writer(path, shard) do
    test = self()

    spawn(fn ->
      {:ok, conn} = Connection.open(path, tenant?: true)
      send(test, :writing)
      result = q(conn, "INSERT INTO t VALUES (?1)", shard, [1])
      send(test, {:wrote, result})
      Connection.close(conn)
    end)

    assert_receive :writing, 2_000

    Fathom.Test.Await.until(
      fn -> :ets.info(@queue, :size) == 1 end,
      "the writer never reached the busy queue"
    )
  end

  # Expert review 2026-12-04 #5: the re-check was armed for DML only, so a DDL or maintenance statement
  # (tenant DDL is allowed by default) that queued on the same BUSY committed past a published fence.
  test "a DDL statement queued past a published fence is refused, and its table never lands",
       ctx do
    test = self()

    spawn(fn ->
      {:ok, conn} = Connection.open(ctx.path, tenant?: true)
      send(test, :writing)

      result =
        Connection.query(conn, "CREATE TABLE fenced_ddl (a INTEGER)", [],
          deadline: true,
          dml?: false,
          control?: true,
          fence_shard: ctx.shard
        )

      send(test, {:ddl, result})
      Connection.close(conn)
    end)

    assert_receive :writing, 2_000

    Fathom.Test.Await.until(
      fn -> :ets.info(@queue, :size) == 1 end,
      "the DDL statement never reached the busy queue"
    )

    WriteFence.fence(ctx.shard)
    assert {:ok, _} = q(ctx.holder, "ROLLBACK", nil)

    assert_receive {:ddl, result}, 6_000

    assert result == {:error, :fenced},
           "a DDL statement that waited on a BUSY committed past the fence: #{inspect(result)}"

    assert {:ok, %{rows: []}} =
             q(ctx.holder, "SELECT name FROM sqlite_master WHERE name = 'fenced_ddl'", nil)
  end

  test "control: without the fence the queued writer commits when the lock frees", ctx do
    queued_writer(ctx.path, ctx.shard)
    assert {:ok, _} = q(ctx.holder, "ROLLBACK", nil)

    assert_receive {:wrote, {:ok, %{num_changes: 1}}}, 6_000
    assert {:ok, %{rows: [[1]]}} = q(ctx.holder, "SELECT a FROM t", nil)
  end

  # The OTHER wait: a DML that finds writers already queued joins the busy GATE (`busy_gate/1`, up to
  # a second) before its first step. A fence published while it waits there is only seen by the check
  # after admission; the retry-loop check never runs for it, because the statement then steps once and
  # commits. Writer 1 sits in the retry loop (queue size 1), writer 2 behind it in the gate (size 2).
  test "a writer waiting in the busy gate is refused too", ctx do
    queued_writer(ctx.path, ctx.shard)
    test = self()

    spawn(fn ->
      {:ok, conn} = Connection.open(ctx.path, tenant?: true)
      send(test, :gating)
      send(test, {:wrote2, q(conn, "INSERT INTO t VALUES (?1)", ctx.shard, [2])})
      Connection.close(conn)
    end)

    assert_receive :gating, 2_000

    Fathom.Test.Await.until(
      fn -> :ets.info(@queue, :size) == 2 end,
      "the second writer never joined the gate"
    )

    WriteFence.fence(ctx.shard)
    assert {:ok, _} = q(ctx.holder, "ROLLBACK", nil)

    assert_receive {:wrote, {:error, :fenced}}, 6_000
    assert_receive {:wrote2, result}, 6_000

    assert result == {:error, :fenced},
           "a write that waited in the busy gate committed past the fence: #{inspect(result)}"

    assert {:ok, %{rows: []}} = q(ctx.holder, "SELECT a FROM t", nil)
  end

  test "a writer queued past a published fence is refused, and its row never lands", ctx do
    queued_writer(ctx.path, ctx.shard)

    WriteFence.fence(ctx.shard)
    # ROLLBACK is how a fenced stream's teardown abandons its transaction; it is never fenced.
    assert {:ok, _} = q(ctx.holder, "ROLLBACK", nil)

    assert_receive {:wrote, result}, 6_000

    assert result == {:error, :fenced},
           "the queued write committed after the fence was published: #{inspect(result)}"

    assert {:ok, %{rows: []}} = q(ctx.holder, "SELECT a FROM t", nil)
    assert :ets.info(@queue, :size) == 0
  end
end
