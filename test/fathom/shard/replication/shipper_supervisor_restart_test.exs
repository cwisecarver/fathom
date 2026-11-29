defmodule Fathom.Shard.Replication.ShipperSupervisorRestartTest do
  @moduledoc """
  Audit 2026-11-22 #12. The shipper `DynamicSupervisor` is restarted EMPTY by `Fleet` if it dies, and
  `Membership` only starts shippers when the desired set changes, so the published shipper names stayed
  dead for good: every cast went to an unregistered name and every replicated commit waited out its
  deadline, until the node restarted.

  The supervisor is killed outright here (its restart budget is not what is under test; the budget only
  makes the death rarer). The invariant: after it comes back, every published shipper is running again.
  """
  use ExUnit.Case, async: false

  import Fathom.Test.ReplicationCase

  alias Fathom.Shard.Replication.{Fleet, Shipper}
  alias Fathom.Test.Await

  test "Membership restarts the shippers when their supervisor is restarted empty" do
    root = Path.join(System.tmp_dir!(), "shipsup_#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf(root) end)

    followers = start_followers!(root, 3, "shipsup")
    enable_replication!(followers, quorum: 2, connected: :all)

    names = Fleet.shippers()
    assert length(names) == 3
    assert Enum.all?(names, &is_pid(Process.whereis(&1))), "fixture: shippers must be registered"

    old = Process.whereis(Fleet.shippers_supervisor())
    ref = Process.monitor(old)
    Process.exit(old, :kill)
    assert_receive {:DOWN, ^ref, :process, ^old, :killed}, 2_000

    Await.until(
      fn ->
        match?(pid when is_pid(pid) and pid != old, Process.whereis(Fleet.shippers_supervisor()))
      end,
      "Fleet never restarted the shipper supervisor"
    )

    Await.until(
      fn -> Enum.all?(Fleet.shippers(), &is_pid(Process.whereis(&1))) end,
      "the published shippers stayed dead after their supervisor was restarted"
    )

    await_connected!(:all)
    assert Enum.all?(Fleet.shippers(), &Shipper.connected?/1)
  end

  # Audit 2026-11-28 #10. A Membership that CRASHES while the shippers are dead used to restart into an
  # `init/1` that diffed the desired set against `Fleet.running/0`, a `:persistent_term` the crash left
  # standing, so it saw every name "running" and started none. (The #12 resupervise handler creates
  # exactly this crash when the supervisor dies again mid-loop: `start_shipper!` exits `:noproc`.)
  #
  # Suspended first so the DOWN is still queued when the kill lands: the restarted Membership, not the
  # old one's handler, is what must bring the shippers back.
  test "a Membership that crashes with its shippers dead restarts them from init" do
    root = Path.join(System.tmp_dir!(), "shipsup_#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf(root) end)

    followers = start_followers!(root, 3, "shipsup")
    enable_replication!(followers, quorum: 2, connected: :all)

    membership = Process.whereis(Fathom.Shard.Replication.Membership)
    names = Fleet.shippers()
    assert length(names) == 3

    :ok = :sys.suspend(membership)

    old = Process.whereis(Fleet.shippers_supervisor())
    sup_ref = Process.monitor(old)
    Process.exit(old, :kill)
    assert_receive {:DOWN, ^sup_ref, :process, ^old, :killed}, 2_000

    mem_ref = Process.monitor(membership)
    Process.exit(membership, :kill)
    assert_receive {:DOWN, ^mem_ref, :process, ^membership, :killed}, 2_000

    Await.until(
      fn ->
        new = Process.whereis(Fathom.Shard.Replication.Membership)
        is_pid(new) and new != membership and :sys.get_state(new) != nil
      end,
      "Membership never restarted"
    )

    Await.until(
      fn -> Enum.all?(Fleet.shippers(), &is_pid(Process.whereis(&1))) end,
      "the published shippers stayed dead: the restarted Membership diffed against the published list"
    )
  end

  # Audit 2026-11-28 #11. The monitor must be on the supervisor the shippers live in, from before they
  # are started. The window (a second death between populating and monitoring) cannot be hit
  # deterministically from outside, so this does NOT reproduce it; it pins the invariant that rests on
  # the fix: after the supervisor is replaced, Membership watches the NEW one, so a further death is
  # seen too.
  test "Membership keeps watching the supervisor it last populated, across two deaths" do
    root = Path.join(System.tmp_dir!(), "shipsup_#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf(root) end)

    followers = start_followers!(root, 3, "shipsup")
    enable_replication!(followers, quorum: 2, connected: :all)

    membership = Process.whereis(Fathom.Shard.Replication.Membership)

    for _ <- 1..2 do
      old = Process.whereis(Fleet.shippers_supervisor())
      ref = Process.monitor(old)
      Process.exit(old, :kill)
      assert_receive {:DOWN, ^ref, :process, ^old, :killed}, 2_000

      Await.until(
        fn ->
          sup = Process.whereis(Fleet.shippers_supervisor())
          is_pid(sup) and sup != old and Enum.all?(Fleet.shippers(), &is_pid(Process.whereis(&1)))
        end,
        "the shippers were not restored after a supervisor death"
      )

      sup = Process.whereis(Fleet.shippers_supervisor())
      {:monitors, monitors} = Process.info(membership, :monitors)
      assert {:process, sup} in monitors, "Membership does not watch the current supervisor"
    end
  end
end
