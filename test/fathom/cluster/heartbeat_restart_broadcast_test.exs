defmodule Fathom.Cluster.HeartbeatRestartBroadcastTest do
  @moduledoc """
  Audit 2026-11-28 #13. A restarted Heartbeat broadcasts its lapse from `init`. The process name is
  registered before `init` runs, so a recipient that reads the lock-free status finds the ETS table
  missing, reads `:down`, and falls into a `GenServer.call` that `init` cannot answer until it and the
  first renew finish (up to the 5 s call timeout, on the mailbox of every notified coordinator and
  Session commit). The status table, with its nil-deadline row, must exist BEFORE the first
  subscriber is told.

  Discriminating by volume, not by timing luck: thousands of subscribers make the inline dispatch
  take milliseconds, so the first recipients read the table while `init` is still dispatching to the
  rest. Pre-fix they see no table; post-fix every one of them does.
  """
  use ExUnit.Case, async: false

  alias Fathom.Shard.Heartbeat

  @subscribers 4_000

  test "every subscriber told of a restart finds the status table already published" do
    owner = "hbrestart#{System.unique_integer([:positive])}@test"
    test_pid = self()

    # The first start puts the generation in :persistent_term, so the second is a RESTART (gen > 0).
    hb = start_supervised!({Heartbeat, ttl_ms: 30_000, owner: owner}, id: :first)
    _ = :sys.get_state(hb)
    :ok = stop_supervised(:first)

    subscribers =
      for _ <- 1..@subscribers do
        spawn_link(fn ->
          :ok = Phoenix.PubSub.subscribe(Fathom.PubSub, Heartbeat.topic())
          send(test_pid, {:subscribed, self()})

          receive do
            {:heartbeat_lapsed, _gen} ->
              send(test_pid, {:saw, self(), :ets.whereis(Fathom.Shard.Heartbeat.Status)})
          after
            10_000 -> send(test_pid, {:saw, self(), :timeout})
          end
        end)
      end

    for pid <- subscribers, do: assert_receive({:subscribed, ^pid}, 5_000)

    start_supervised!({Heartbeat, ttl_ms: 30_000, owner: owner}, id: :second)

    seen =
      for pid <- subscribers do
        assert_receive {:saw, ^pid, seen}, 10_000
        seen
      end

    missing = Enum.count(seen, &(&1 == :undefined))
    assert :timeout not in seen, "a subscriber never heard the restart's lapse broadcast"

    assert missing == 0,
           "#{missing} of #{@subscribers} subscribers were told before the status table existed"
  end
end
