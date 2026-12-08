defmodule Fathom.Shard.ReplicationShipperConnectedReadTest do
  @moduledoc """
  `Shipper.connected?/1` for a registered Shipper is answered from the budget's writer row, not a
  `GenServer.call` (2026-12-07 perf review #7).

  The call queued behind the Shipper's whole mailbox (push casts and TCP acks; 4,967 deep at 256
  tenants), and the Session made it once per follower, serially, on a tenant's first write after every
  reopen. The row is published on connect and dropped on disconnect AND when a replacement incarnation
  starts: a crashed Shipper skips `terminate/2`, so without that last drop its dead writer's counter
  kept counting in `Budget.queued/0` and kept `connected?/1` answering true until the next successful
  connect, indefinitely if the follower stayed down.
  """
  use ExUnit.Case, async: false

  alias Fathom.Shard.Replication.Budget
  alias Fathom.Shard.Replication.Shipper
  alias Fathom.Test.Await
  alias Fathom.Test.Env

  setup do
    # A plain TCP peer: no handshake, so a connect completes as soon as the socket is up.
    Env.put!(:replication_conn_nonce, false)
    me = self()

    # Own the budget table here. With no Fleet running (replication is off in the suite) the FIRST
    # Shipper to install creates it and owns it, so killing that Shipper deletes the table and every
    # row in it: the "crashed Shipper leaves a stale row" fixture below would vanish with it.
    :ok = Budget.init_table()

    listener =
      spawn(fn ->
        {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true])
        {:ok, port} = :inet.port(listen)
        send(me, {:listening, self(), port})
        {:ok, _sock} = :gen_tcp.accept(listen)

        receive do
          :stop -> :ok
        end
      end)

    assert_receive {:listening, ^listener, port}, 2_000
    on_exit(fn -> Process.exit(listener, :kill) end)
    %{port: port}
  end

  defp name, do: :"shipper_read_#{System.unique_integer([:positive])}"

  test "a connected Shipper answers connected?/1 while its mailbox is blocked", %{port: port} do
    ship = name()
    pid = start_supervised!({Shipper, name: ship, host: ~c"127.0.0.1", port: port}, id: ship)
    Await.until(fn -> Shipper.connected?(ship) end, "the shipper never connected")

    # A suspended process handles no calls and no casts: the stand-in for a mailbox thousands deep.
    :ok = :sys.suspend(pid)
    task = Task.async(fn -> Shipper.connected?(ship) end)
    answer = Task.yield(task, 500)
    :ok = :sys.resume(pid)

    assert answer == {:ok, true},
           "connected?/1 waited behind the Shipper's mailbox instead of reading the writer row"
  end

  test "a crashed Shipper's writer row does not outlive it into the replacement", %{port: port} do
    Process.flag(:trap_exit, true)
    ship = name()

    {:ok, first} = Shipper.start_link(name: ship, host: ~c"127.0.0.1", port: port)
    Await.until(fn -> Shipper.connected?(ship) end, "the first shipper never connected")

    # `:kill` skips `terminate/2` and `drop/2`, exactly like a crash.
    Process.exit(first, :kill)
    assert_receive {:EXIT, ^first, :killed}, 2_000

    # PRECONDITION: the dead incarnation really left a stale row, or this test measures nothing.
    assert Budget.writer?(ship), "the fixture left no stale writer row behind"

    # The replacement points at a port nothing listens on: it can never connect, so only init could
    # have cleared the row.
    {:ok, dead_port} = free_port()
    {:ok, second} = Shipper.start_link(name: ship, host: ~c"127.0.0.1", port: dead_port)
    on_exit(fn -> if Process.alive?(second), do: Process.exit(second, :kill) end)

    refute Budget.writer?(ship), "a dead incarnation's writer row survived into its replacement"
    refute Shipper.connected?(ship)
  end

  defp free_port do
    {:ok, l} = :gen_tcp.listen(0, [])
    {:ok, port} = :inet.port(l)
    :gen_tcp.close(l)
    {:ok, port}
  end
end
