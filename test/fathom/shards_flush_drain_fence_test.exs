defmodule Fathom.ShardsFlushDrainFenceTest do
  @moduledoc """
  Expert review 2026-12-01 #9: `Shards.flush/1` answered `:ok` when its call raced a DRAIN whose
  drop flush discovered the coordinator had been superseded.

  2026-11-07 #50 routed a `{:shutdown, _}` exit through the remote-holder check, reasoning that a
  lost lease always surfaces as `{:shutdown, _}`. It does not: an idle stop, a drain or a SIGTERM
  whose `terminate/2` learns it was superseded QUARANTINES the dirty copy (`.fenced.*`) and still
  exits `:normal`, and a `flush_now` queued behind it exits `:normal` too. `flush_pid/3` sent
  `:normal` to `stopped_clean/1`, which answers `:ok` unless a local copy survived — but the
  quarantine had just renamed it away. Export, keystone fork and `flush: true` snapshots were then
  told the stored object was current while another node held the lease and its acked writes.

  Probed at HEAD 80b03e30 (legacy mode, Local backend): exit reason `:normal`, `.db` renamed to
  `.db.fenced.*`, `lease_holder` `{:held, "thief#1"}`, and `Shards.flush/1` returned `:ok`.

  The fixture is the 2026-11-07 #50 test's, with the stop caused by a DRAIN reaching a coordinator
  whose lock a thief now holds, rather than by a forged task reply. LEGACY MODE ONLY, mode asserted:
  in heartbeat mode a thief's lock alone does not make the drop flush self-fence (the coordinator's
  own heartbeat is still valid and the data object's etag was not touched), so the same fixture
  flushes cleanly there; reaching it would need a lapse revalidation, and this test does not. The
  fix (`stopped_clean/2` in `Shards`) sits after the exit and does not depend on the mode. Not
  async (global storage, Heartbeat).
  """
  use Fathom.ClusterShardCase, async: false

  alias Fathom.Shard
  alias Fathom.Test.Await
  alias Fathom.Test.LivenessMode

  @thief "thiefnode#t1"

  setup do
    Application.put_env(:fathom, :shard_idle_ms, 600_000)
    Application.put_env(:fathom, :shard_flush_interval_ms, 600_000)

    on_exit(fn ->
      Application.delete_env(:fathom, :shard_flush_interval_ms)
      Storage.clear_heartbeat(@thief)
    end)

    :ok
  end

  for mode <- [:legacy] do
    test "#{mode}: a flush queued behind a drain that self-fences is not answered :ok",
         %{shard: shard} do
      LivenessMode.set!(unquote(mode))
      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('acked')"))
      :ok = ShardExecutor.close(conn)
      {:ok, pid} = Shards.ensure(shard)
      LivenessMode.assert!(pid, unquote(mode))
      assert Shard.dirty?(pid), "fixture: the shard holds acked, unflushed writes"

      # Another node now holds the lease, with a live heartbeat: the remote holder is real.
      put_raw_lock(shard, @thief, 999, now_ms() + 60_000)
      {:ok, _} = Storage.renew_heartbeat(@thief, 60_000)

      ref = Process.monitor(pid)
      :ok = :sys.suspend(pid)

      # The drain reaches the mailbox first, the flush behind it: the drain's stop decides the exit
      # before `flush_now` is ever handled.
      drainer = Task.async(fn -> Shards.drain(shard, 5_000) end)

      Await.until(
        fn ->
          {:messages, messages} = Process.info(pid, :messages)
          Enum.any?(messages, &match?({:"$gen_cast", {:drain, _, _}}, &1))
        end,
        "fixture: the drain request never reached the suspended coordinator's mailbox"
      )

      flusher = Task.async(fn -> Shards.flush(shard) end)

      Await.until(
        fn ->
          {:messages, messages} = Process.info(pid, :messages)
          Enum.any?(messages, &match?({:"$gen_call", _, :flush_now}, &1))
        end,
        "fixture: the flush call never reached the suspended coordinator's mailbox"
      )

      capture_log(fn ->
        :ok = :sys.resume(pid)
        assert_receive {:DOWN, ^ref, :process, ^pid, reason}, 10_000

        assert reason in [:normal, :shutdown, {:shutdown, :lease_lost}],
               "fixture: unexpected exit #{inspect(reason)}"
      end)

      _ = Task.await(drainer, 15_000)

      refute File.exists?(Shard.db_path(shard)),
             "fixture: the fence quarantined the local copy, so no local file can answer for it"

      assert Path.wildcard(Shard.db_path(shard) <> ".fenced.*") != [],
             "fixture: the drain must have self-fenced (quarantined), or this tests nothing"

      result = Task.await(flusher, 15_000)

      assert result == {:error, :remote_holder_unflushed},
             "Shards.flush/1 answered #{inspect(result)} for a shard whose coordinator " <>
               "self-fenced in its drop flush with the call queued; another node holds the lease " <>
               "and may hold unflushed writes (expert review 2026-12-01 #9)"
    end
  end
end
