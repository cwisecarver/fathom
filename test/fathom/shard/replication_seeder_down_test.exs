defmodule Fathom.Shard.ReplicationSeederDownTest do
  @moduledoc """
  Expert review 2026-12-01 #10: a seeder that dies mid-stream must not wedge its shard on that
  follower link.

  `Shipper` `seed_begin` stores the seeder's pid as the shard's waiter. Only the follower's answer
  (given after `seed_end` or `seed_abort`), `drop/2` and `retire/1` cleared it, and the seeder is
  KILLED, not asked, when its coordinator stops mid-seed (`Session.terminate/2`), when
  `watch_session` fires, and when `expire_seeds` gives up after 120 s; a `stream_seed` error other
  than `:checkpoint_during_seed` leaves without an abort too. The entry then stayed on a healthy
  link: every later push and `seed_begin` for that shard was refused `:already_in_flight`, the reply
  watchdog excludes seeds, and the Shipper is node-global so a REOPENED shard inherited the wedge.
  Probed at 80b03e30 with a real Follower: the push, a fresh `seed_begin` and a push 15 s later were
  all refused, while a control shard on the same link was answered.

  The fake follower here answers an abort the way the real one does (a reject), swallows
  `seed_begin`, and acks pushes. The control is the abort-owner hazard the fix must not
  reintroduce (rig 2026-10-03): the abort's answer must not complete a LATER push's waiter.
  """
  use ExUnit.Case, async: false

  alias Fathom.Shard.Replication.Protocol
  alias Fathom.Shard.Replication.Protocol.{Push, SeedBegin}
  alias Fathom.Shard.Replication.Shipper
  alias Fathom.Test.Await

  defp peer!(test) do
    pid =
      spawn(fn ->
        {:ok, l} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
        {:ok, port} = :inet.port(l)
        send(test, {:peer_port, self(), port})
        {:ok, sock} = :gen_tcp.accept(l)
        :ok = Protocol.handshake_accept(sock, 5_000)
        send(test, :peer_connected)
        serve(sock, test)
      end)

    assert_receive {:peer_port, ^pid, port}, 2_000
    on_exit(fn -> Process.exit(pid, :kill) end)
    port
  end

  # `{:answer_end, shard}` in the peer's mailbox makes it answer a held `seed_end` (the seeder-died-after-
  # seed_end test must kill the seeder BEFORE the answer, or the waiter is already cleared and the DOWN
  # never reaches `seeder_down`). The loop polls with a short recv so it keeps reading frames meanwhile.
  defp serve(sock, test) do
    receive do
      {:answer_end, shard} -> :gen_tcp.send(sock, Protocol.encode_ack(shard, 0))
    after
      0 -> :ok
    end

    case :gen_tcp.recv(sock, 0, 25) do
      {:ok, frame} ->
        case Protocol.decode(frame) do
          {:ok, {:seed_abort, shard}} ->
            send(test, {:peer_got, :seed_abort, shard})
            :gen_tcp.send(sock, Protocol.encode_reject(shard, :unknown_shard, 0))

          {:ok, {:seed_end, shard}} ->
            send(test, {:peer_got, :seed_end, shard, self()})

          {:ok, %Push{shard_id: s, offset: o, payload: p}} ->
            :gen_tcp.send(sock, Protocol.encode_ack(s, o + byte_size(p)))

          _ ->
            :ok
        end

        serve(sock, test)

      {:error, :timeout} ->
        serve(sock, test)

      {:error, _} ->
        :ok
    end
  end

  defp shipper!(port) do
    name = :"seeder_down_#{System.unique_integer([:positive])}"
    pid = start_supervised!({Shipper, name: name, host: ~c"127.0.0.1", port: port}, id: name)
    assert_receive :peer_connected, 2_000
    Await.until(fn -> Shipper.connected?(pid) end, "shipper never connected", 1_000)
    pid
  end

  defp begin_seed(shard),
    do: %SeedBegin{
      shard_id: shard,
      epoch: 1,
      wal_gen: 1,
      salt1: 0,
      wal_offset: 0,
      db_size: 0,
      wal_size: 0
    }

  defp push(pid, shard),
    do:
      Shipper.push(pid, %Push{
        shard_id: shard,
        epoch: 1,
        wal_gen: 1,
        salt1: 0,
        offset: 0,
        payload: "x"
      })

  test "a seeder killed mid-stream aborts the seed and frees the shard for the next push" do
    pid = shipper!(peer!(self()))
    shard = "wedged"

    seeder =
      spawn(fn ->
        Shipper.seed_begin(pid, begin_seed(shard))
        Process.sleep(:infinity)
      end)

    Await.until(
      fn -> Map.has_key?(:sys.get_state(pid).waiters, shard) end,
      "fixture: the seed never claimed its waiter"
    )

    Process.exit(seeder, :kill)

    assert_receive {:peer_got, :seed_abort, ^shard},
                   2_000,
                   "the dead seeder's half-received seed was never aborted on the follower"

    # The follower's answer to the abort frees the shard. Until it arrives a push is (correctly)
    # refused; the invariant is that it ARRIVES and the next push is acked, not refused for ever.
    Await.until(
      fn ->
        push(pid, shard)

        receive do
          {:repl_reply, ^pid, {:ack, ^shard, _}} -> true
          {:repl_reply, ^pid, {:reject, ^shard, :already_in_flight, 0}} -> false
        after
          500 -> false
        end
      end,
      "the shard stayed refused :already_in_flight after its seeder died",
      5_000
    )
  end

  # Expert review 2026-12-04 #7: a seeder that dies AFTER `seed_end` (its reply wait timing out while the
  # follower still syncs the seed) used to trigger a `seed_abort` too. The follower answers the end and
  # every abort, so one waiter got two answers and the second landed on the next push or seed. The peer
  # HOLDS its answer to the end: the seeder is killed first, so its DOWN reaches `seeder_down` with the
  # waiter still owned (an immediate answer would clear the waiter and the DOWN would never matter).
  test "a seeder that dies after seed_end does not also send a seed_abort" do
    pid = shipper!(peer!(self()))
    shard = "ended_then_died"

    seeder =
      spawn(fn ->
        Shipper.seed_begin(pid, begin_seed(shard))
        Shipper.seed_end(pid, shard)
        Process.sleep(:infinity)
      end)

    assert_receive {:peer_got, :seed_end, ^shard, peer}, 2_000

    assert Map.has_key?(:sys.get_state(pid).waiters, shard),
           "fixture: the waiter must still be owned"

    Process.exit(seeder, :kill)

    Await.until(
      fn -> not Map.has_key?(:sys.get_state(pid).seed_monitors, shard) end,
      "the shipper never saw the seeder die"
    )

    refute_receive {:peer_got, :seed_abort, ^shard},
                   300,
                   "a seeder that had already sent seed_end also triggered a seed_abort: the follower's " <>
                     "second answer lands on the next waiter"

    # The follower's one answer to the end clears the parked waiter, and the next push is acked.
    send(peer, {:answer_end, shard})

    Await.until(
      fn ->
        push(pid, shard)

        receive do
          {:repl_reply, ^pid, {:ack, ^shard, _}} -> true
          {:repl_reply, ^pid, {:reject, ^shard, :already_in_flight, 0}} -> false
        after
          500 -> false
        end
      end,
      "the shard stayed wedged after the seed_end answer",
      5_000
    )
  end

  test "the abort's answer does not complete a later push's waiter" do
    pid = shipper!(peer!(self()))
    shard = "abort_owner"

    seeder =
      spawn(fn ->
        Shipper.seed_begin(pid, begin_seed(shard))
        Process.sleep(:infinity)
      end)

    Await.until(
      fn -> Map.has_key?(:sys.get_state(pid).waiters, shard) end,
      "fixture: the seed never claimed its waiter"
    )

    Process.exit(seeder, :kill)
    assert_receive {:peer_got, :seed_abort, ^shard}, 2_000

    # Once the abort's answer has been consumed the waiter is gone; no stray reject may be delivered
    # to anything that is not waiting. Drain the shipper, then the mailbox must hold no reject for it.
    Await.until(
      fn -> not Map.has_key?(:sys.get_state(pid).waiters, shard) end,
      "the parked abort waiter was never cleared by the follower's answer",
      5_000
    )

    refute_received {:repl_reply, ^pid, {:reject, ^shard, :unknown_shard, 0}},
                    "the abort's answer leaked to a process that was not waiting for it"
  end

  test "a seeder that completes normally leaves nothing monitored" do
    pid = shipper!(peer!(self()))
    shard = "clean_seed"

    task =
      Task.async(fn ->
        Shipper.seed_begin(pid, begin_seed(shard))
        Shipper.seed_abort(pid, shard)

        receive do
          {:repl_reply, ^pid, {:reject, ^shard, :unknown_shard, 0}} -> :answered
        after
          2_000 -> :no_answer
        end
      end)

    assert Task.await(task, 5_000) == :answered

    state = :sys.get_state(pid)
    assert state.seed_monitors == %{}, "a finished seed left its monitor behind"
    assert state.waiters == %{}
  end
end
