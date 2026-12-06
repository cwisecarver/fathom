defmodule Fathom.Shard.HeartbeatTest do
  @moduledoc """
  The per-node liveness heartbeat: it renews one object per node and exposes the
  fence the coordinator uses (generation + valid_for_write?). Lapse detection is
  driven deterministically via :sys.replace_state (force an expired heartbeat, then
  a renew tick) rather than wall-clock sleeps.
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Fathom.Shard.{Heartbeat, Storage}
  alias Fathom.Test.{Await, Env}

  @ttl 30_000

  setup do
    # Each test gets its own remote dir so heartbeat objects never collide.
    dir = Path.join(System.tmp_dir!(), "fathom_hbproc_#{System.unique_integer([:positive])}")
    Env.put!(Fathom.Shard.Storage.Local, dir: dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    owner = "node_#{System.unique_integer([:positive])}@test"
    pid = start_supervised!({Heartbeat, ttl_ms: @ttl, owner: owner})
    # init does the first renew via handle_continue; sync so it's written.
    _ = :sys.get_state(pid)
    %{pid: pid, owner: owner}
  end

  # The {:clear_previous_incarnation, …} recheck runs OFF-PROCESS since expert review 2026-09-05 #25
  # (it must not block the liveness loop), so a synchronous :sys.get_state no longer sees its effect.
  # Await its telemetry instead. Filtered on the owner (the event is global).
  defp attach_recheck do
    ref = make_ref()
    test = self()

    :telemetry.attach(
      {__MODULE__, ref},
      [:fathom, :shard, :heartbeat, :prev_incarnation_recheck],
      fn _e, _m, %{owner: owner, result: result}, _ ->
        send(test, {:recheck, ref, owner, result})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach({__MODULE__, ref}) end)
    ref
  end

  # Generation 1, not 0: the first-ever successful renewal ends the pre-renewal "episode" and bumps
  # the generation (expert review 2026-10-15 #8), so a coordinator opened before it revalidates.
  test "writes a fresh heartbeat on start and reports generation 1", %{owner: owner} do
    assert {:ok, %{owner: ^owner, expires_at_ms: exp}} = Storage.read_heartbeat(owner)
    assert exp > System.system_time(:millisecond)
    assert Heartbeat.generation() == 1
  end

  test "valid_for_write? is :ok when fresh and the generation matches" do
    gen = Heartbeat.generation()
    assert Heartbeat.valid_for_write?(gen) == :ok
    # A generation mismatch (without a lapse here) is treated as needing revalidation.
    assert Heartbeat.valid_for_write?(999) == :revalidate
  end

  test "a renew tick advances the heartbeat expiry", %{pid: pid, owner: owner} do
    {:ok, %{expires_at_ms: before}} = Storage.read_heartbeat(owner)
    # Force the stored expiry backwards so a renew is observably newer, then tick.
    :sys.replace_state(pid, fn s -> %{s | expires_at_ms: before - 5_000} end)
    send(pid, :renew)
    _ = :sys.get_state(pid)

    {:ok, %{expires_at_ms: after_exp}} = Storage.read_heartbeat(owner)
    assert after_exp >= before
  end

  test "a lapse bumps the generation and makes prior acquirers revalidate", %{pid: pid} do
    assert Heartbeat.generation() == 1
    assert Heartbeat.valid_for_write?(1) == :ok

    # Simulate a missed renewal: the heartbeat expired before the next tick ran.
    :sys.replace_state(pid, fn s ->
      %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
    end)

    capture_log(fn ->
      send(pid, :renew)
      _ = :sys.get_state(pid)
    end)

    # The lapse bumped the generation (2), and the recovery ended the episode with a second bump
    # (3, expert review 2026-10-15 #8); the renew recovered a fresh heartbeat.
    assert Heartbeat.generation() == 3
    # A coordinator that acquired at generation 1 must now revalidate before flushing.
    assert Heartbeat.valid_for_write?(1) == :revalidate
    # A coordinator acquiring now (generation 3) is clean.
    assert Heartbeat.valid_for_write?(3) == :ok
  end

  test "not_valid when the heartbeat is not comfortably valid", %{pid: pid} do
    # Drive the confirmed expiry into the past: no comfortable margin ⇒ no write.
    # (publish_status keeps the lock-free ETS view — what valid_for_write? reads
    # post round-2 #26 — in sync with the forged state.)
    :sys.replace_state(pid, fn s ->
      Heartbeat.publish_status(%{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1})
    end)

    assert Heartbeat.valid_for_write?(0) == :not_valid
  end

  # Expert review 2026-09-05 #25: the scheduled {:clear_previous_incarnation, …} handler did
  # unbounded storage I/O (read_heartbeat + clear_heartbeat) INLINE in this liveness process, so a
  # slow/partitioned store held it past the TTL while :renew waited in the mailbox — expiring the
  # heartbeat and letting peers steal every shard the node opened at boot. The fix runs the recheck
  # in a Task.Supervisor child. Pinned deterministically (no timing): the FaultyStorage
  # :read_heartbeat hook runs in whatever process performs the read, so post-fix it is the Task
  # child, pre-fix it is the Heartbeat GenServer itself.
  test "the previous-incarnation recheck runs off-process, not in the liveness loop (#25)",
       %{pid: pid} do
    prev_owner = "prev_#{System.unique_integer([:positive])}@test"
    test = self()

    Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

    hook = fn owner ->
      if owner == prev_owner do
        send(test, {:reading_from, self()})
        receive do: (:release -> :ok)
      end

      :ok
    end

    Env.put!(:faulty_before, {:read_heartbeat, hook})

    send(pid, {:clear_previous_incarnation, prev_owner, 123_456})

    assert_receive {:reading_from, reader}, 2_000

    refute reader == pid,
           "the previous-incarnation recheck ran INLINE in the liveness process — a slow store " <>
             "there blocks :renew and lapses the heartbeat; it must run off-process (#25)"

    send(reader, :release)
  end

  # Expert review 2026-09-05 #16: review #13 fixed the READER (a stealer compares a lock's exp
  # against S3's Date); this closes the OWNER, which stamped exp from its own wall clock. A lagging
  # owner clock makes a peer read the lease stealable while the owner's own monotonic deadline still
  # says :ok. The owner now self-lapses when its clock lags the store past ttl - renew - steal_margin.
  describe "owner-clock skew self-lapses the heartbeat (#16)" do
    test "skew_forces_lapse? trips only owner-behind, past ttl - renew - steal_margin" do
      # bound = 30_000 - 10_000 - 5_000 = 15_000
      refute Heartbeat.skew_forces_lapse?(14_999, 30_000, 10_000, 5_000)
      assert Heartbeat.skew_forces_lapse?(15_000, 30_000, 10_000, 5_000)
      assert Heartbeat.skew_forces_lapse?(20_000, 30_000, 10_000, 5_000)
      # Owner AHEAD of the store (negative skew) is not the steal direction.
      refute Heartbeat.skew_forces_lapse?(-20_000, 30_000, 10_000, 5_000)
      # Unknown skew (store stated no clock) never trips.
      refute Heartbeat.skew_forces_lapse?(nil, 30_000, 10_000, 5_000)
      # Degenerate config (bound <= 0) never trips.
      refute Heartbeat.skew_forces_lapse?(1_000, 1_000, 10_000, 5_000)
    end

    # Behavioral, self-discriminating: the SAME renew path yields :ok with no skew and :not_valid
    # once the store clock reads far ahead of the owner's (the :heartbeat_skew_ms double fault). A
    # full pre-fix run cannot express this — pre-#16 renew_heartbeat/3 returns a 2-tuple with no
    # store clock, so the double's fault is inert and there is nothing to detect (the "double cannot
    # express the bug" class); the skew-vs-no-skew contrast here is the discriminator.
    test "the owner self-lapses when its clock lags the store past the bound", %{pid: pid} do
      gen = Heartbeat.generation()

      # No skew (Local, one clock): a normal renew keeps the fence valid.
      send(pid, :renew)
      _ = :sys.get_state(pid)
      assert Heartbeat.valid_for_write?(gen) == :ok

      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

      # Store clock reads 60 s ahead of the owner's — far past the 15 s bound (ttl 30 / renew 10 /
      # margin 5).
      Env.put!(:heartbeat_skew_ms, 60_000)

      send(pid, :renew)
      _ = :sys.get_state(pid)

      assert Heartbeat.valid_for_write?(gen) == :not_valid,
             "an owner whose clock lags the store past ttl - renew - steal_margin must self-lapse " <>
               "so the write fence arms before a peer treats the lease as stealable"
    end
  end

  # Audit 2026-11-22 #3 (Fable decision). The self-lapse above arms the fence "before a peer treats the
  # lease as stealable" under the store-clock rule. Since Jepsen 2026-10-24 finding 3 a peer ALSO has
  # to have seen the owner's heartbeat unchanged for a whole steal-watch window, and a renewing owner
  # rewrites it every cycle, so with the watch on at (at least) `ttl + steal_margin` the owner cannot be
  # stolen from however far its clock lags. The self-lapse then protected nothing and cost the node
  # every write (and a failover that never comes): a clock step on the rig wedged it for as long as the
  # lag lasted. With the watch OFF (or shorter) the self-lapse above is unchanged.
  #
  # OPT-IN (`:skew_defer_to_steal_watch`, default off): the safety rests on EVERY stealer running the
  # watch at that width, which this node cannot see. So the deferral needs the setting AND a wide
  # enough watch on THIS node; either missing keeps the self-lapse.
  describe "owner clock lags the store, with the steal watch on" do
    test "setting on and a watch of at least ttl + steal_margin keeps the owner writable (and says so)",
         %{pid: pid} do
      gen = Heartbeat.generation()
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      Env.put!(:skew_defer_to_steal_watch, true)
      Env.put!(:steal_watch_ms, @ttl + Storage.steal_margin_ms())
      Env.put!(:heartbeat_skew_ms, 60_000)

      log =
        capture_log(fn ->
          send(pid, :renew)
          _ = :sys.get_state(pid)
        end)

      assert Heartbeat.valid_for_write?(gen) == :ok,
             "an owner the steal watch protects was fenced for a clock lag no peer can act on"

      assert log =~ "clock lags the store",
             "the lag must still be loud: the rig's run.sh/chaos.sh grep this phrase"

      # The skew stays published (the write breaker subtracts it) and a second renew does not re-log.
      assert Heartbeat.measured_skew_ms() > 0

      assert capture_log(fn ->
               send(pid, :renew)
               _ = :sys.get_state(pid)
             end) =~ "clock lags the store" == false,
             "the alarm repeats every renew instead of once per episode"
    end

    test "a wide watch WITHOUT the setting (the default) still self-lapses", %{pid: pid} do
      gen = Heartbeat.generation()
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      Env.put!(:steal_watch_ms, @ttl + Storage.steal_margin_ms())
      Env.put!(:heartbeat_skew_ms, 60_000)

      send(pid, :renew)
      _ = :sys.get_state(pid)

      assert Heartbeat.valid_for_write?(gen) == :not_valid,
             "the deferral is opt-in: a node that did not ask for it must keep the self-lapse"
    end

    test "the setting with a watch SHORTER than ttl + steal_margin still self-lapses", %{pid: pid} do
      gen = Heartbeat.generation()
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      Env.put!(:skew_defer_to_steal_watch, true)
      Env.put!(:steal_watch_ms, @ttl + Storage.steal_margin_ms() - 1)
      Env.put!(:heartbeat_skew_ms, 60_000)

      send(pid, :renew)
      _ = :sys.get_state(pid)

      assert Heartbeat.valid_for_write?(gen) == :not_valid
    end
  end

  # Expert review #21: the local validity/lapse decisions used the wall clock, so a
  # backward clock step (NTP correction, VM live-migration) after a renewal inflated
  # perceived remaining validity — a genuine lapse (during which a peer with a correct
  # clock legitimately stole shards) was never edge-detected: no generation bump,
  # valid_for_write? kept saying :ok, and flushes skipped revalidation against the
  # stealer. The invariant: local expiry is elapsed time (monotonic), immune to steps.
  # Simulated by the state a backward step produces: wall-clock expiry in the future,
  # real (monotonic) deadline already passed.
  test "a backward wall-clock step cannot mask a lapse", %{pid: pid} do
    gen = Heartbeat.generation()
    assert Heartbeat.valid_for_write?(gen) == :ok

    :sys.replace_state(pid, fn s ->
      Heartbeat.publish_status(%{
        s
        | expires_at_ms: System.system_time(:millisecond) + 3_600_000,
          mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000
      })
    end)

    assert Heartbeat.valid_for_write?(gen) == :not_valid,
           "a stepped-back wall clock must not make an expired heartbeat look valid"

    capture_log(fn ->
      send(pid, :renew)
      _ = :sys.get_state(pid)
    end)

    assert Heartbeat.generation() > gen,
           "the lapse must be edge-detected off elapsed (monotonic) time"

    assert Heartbeat.valid_for_write?(gen) == :revalidate
  end

  # Expert review 2026-10-10 #17 (SYMPTOM): a host suspend longer than the TTL (VM pause, live
  # migration) does not advance CLOCK_MONOTONIC, so after resume `now <= mono_deadline_ms`: no
  # lapse was detected, valid_for_write? kept saying :ok while peers (judging by wall time) had
  # legitimately stolen the shards, and coordinators acked writes until a flush 412 quarantined them.
  # Invariant: wall elapsed since the last good renewal beyond ttl - margin, with the monotonic clock
  # having lost the difference, trips mark_lapse; wall time can only lapse, never extend validity.
  # Heartbeat mode (the production fence): driven through the real Heartbeat process.
  describe "host-suspend trip-wire (#17)" do
    test "suspend_gap? trips only on a wall-ahead-of-mono gap inside the unsafe margin" do
      ttl = 30_000
      margin = 10_000
      # Suspended 60 s: wall moved, mono did not.
      assert Heartbeat.suspend_gap?(60_000, 100, ttl, margin)

      # Boundary: wall exactly ttl - margin (and a full margin of gap) trips; one ms less does not.
      assert Heartbeat.suspend_gap?(20_000, 0, ttl, margin)
      refute Heartbeat.suspend_gap?(19_999, 0, ttl, margin)
      # Ordinary slow/failed renewal: wall and mono advance together -> existing mono path.
      refute Heartbeat.suspend_gap?(25_000, 25_000, ttl, margin)
      # A small NTP forward step is ignored; a backward step (negative elapsed) never trips.
      refute Heartbeat.suspend_gap?(21_000, 15_000, ttl, margin)
      refute Heartbeat.suspend_gap?(-60_000, 100, ttl, margin)
    end

    test "a renew tick after a long suspend lapses, though the monotonic deadline still reads valid",
         %{pid: pid} do
      gen = Heartbeat.generation()
      assert Heartbeat.valid_for_write?(gen) == :ok

      # Forge the state a 60 s suspend leaves: last good renewal was 60 s ago by the WALL clock, but
      # only ~100 ms ago by the monotonic one (which froze), so the mono deadline is still far off.
      :sys.replace_state(pid, fn s ->
        %{s | renewed_wall_ms: s.renewed_wall_ms - 60_000}
      end)

      assert Heartbeat.valid_for_write?(gen) == :ok,
             "precondition: the monotonic view alone still says valid (the bug's blind spot)"

      capture_log(fn ->
        send(pid, :renew)
        _ = :sys.get_state(pid)
      end)

      new_gen = Heartbeat.generation()
      assert new_gen > gen, "the suspend must be edge-detected as a lapse"
      assert Heartbeat.valid_for_write?(gen) == :revalidate
      assert Heartbeat.valid_for_write?(new_gen) == :ok
    end

    test "a wall clock stepped BACKWARD never lapses and never extends validity", %{pid: pid} do
      :sys.replace_state(pid, fn s -> %{s | renewed_wall_ms: s.renewed_wall_ms + 3_600_000} end)

      gen = Heartbeat.generation()
      send(pid, :renew)
      _ = :sys.get_state(pid)

      assert Heartbeat.generation() == gen
      assert Heartbeat.valid_for_write?(gen) == :ok
    end
  end

  # Round-2 #26: the lapse broadcast fans a fence check out to every open
  # coordinator at the same instant, and each check was a GenServer.call into this
  # single process — the flood serialized on its mailbox, and a timed-out call
  # degraded to :legacy, resurrecting the per-shard renew_lease PUT storm (the F1
  # regression) exactly when the node was unhealthy. The invariant: the fence
  # reads (generation + validity) answer LOCK-FREE, even while the heartbeat
  # process itself is completely unresponsive.
  test "fence reads answer while the heartbeat process is unresponsive", %{pid: pid} do
    :ok = :sys.suspend(pid)

    gen = Heartbeat.generation()
    task = Task.async(fn -> {Heartbeat.valid_for_write?(gen), Heartbeat.generation()} end)

    result = Task.await(task, 500)
    :ok = :sys.resume(pid)

    assert {:ok, gen} == result,
           "fence reads must not block on the heartbeat's mailbox (pre-fix: GenServer.call)"
  end

  # Expert review 2026-10-15 #8 (SYMPTOM): a coordinator opened while the heartbeat was lapsed (or
  # before its first-ever renewal) sampled the CURRENT generation, so when the heartbeat recovered
  # `valid_for_write?/1` said :ok even though a peer may have stolen the shard during the episode.
  # Only coordinators opened BEFORE the lapse revalidated. Invariant: the generation moves when an
  # episode ENDS, so everything opened during it revalidates once. Heartbeat mode throughout (the
  # tests drive `Heartbeat` directly, and assert the generation they hold is a real integer, i.e.
  # the `acquire_gen` a heartbeat-mode coordinator would carry — never nil).
  describe "an episode's end revalidates coordinators opened during it (#8)" do
    setup do
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

      :ok
    end

    test "acquired while lapsed: revalidates after recovery", %{pid: pid} do
      Env.put!(:faulty_renew_heartbeat, fn _opts -> {:error, :store_down} end)

      # The deadline passed unnoticed; the next tick edge-detects the lapse, and its renewal FAILS,
      # so the episode stays open.
      :sys.replace_state(pid, fn s ->
        %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
      end)

      capture_log(fn ->
        send(pid, :renew)
        _ = :sys.get_state(pid)
      end)

      # A coordinator opens now, mid-episode. It records the (already bumped) generation.
      acquire_gen = Heartbeat.generation()
      assert is_integer(acquire_gen), "heartbeat mode: acquire_gen is a real generation, not nil"
      assert Heartbeat.valid_for_write?(acquire_gen) == :not_valid

      # ... a peer steals the shard here ...

      # The store comes back: the episode ends.
      Application.delete_env(:fathom, :faulty_renew_heartbeat)
      send(pid, :renew)
      _ = :sys.get_state(pid)

      assert Heartbeat.valid_for_write?(acquire_gen) == :revalidate,
             "a coordinator acquired during the lapse episode held the post-lapse generation and " <>
               "was never revalidated after recovery, so a steal in the gap went unnoticed"

      assert Heartbeat.valid_for_write?(Heartbeat.generation()) == :ok
    end

    test "acquired before the first-ever renewal: revalidates once it lands" do
      :ok = stop_supervised(Fathom.Shard.Heartbeat)
      Env.put!(:faulty_renew_heartbeat, fn _opts -> {:error, :store_down} end)

      owner = "firstboot_#{System.unique_integer([:positive])}@test"

      pid =
        ExUnit.CaptureLog.with_log(fn ->
          pid = start_supervised!({Heartbeat, ttl_ms: @ttl, owner: owner}, id: :hb_first_boot)
          _ = :sys.get_state(pid)
          pid
        end)
        |> elem(0)

      acquire_gen = Heartbeat.generation()
      assert is_integer(acquire_gen)
      assert Heartbeat.valid_for_write?(acquire_gen) == :not_valid

      Application.delete_env(:fathom, :faulty_renew_heartbeat)
      send(pid, :renew)
      _ = :sys.get_state(pid)

      assert Heartbeat.valid_for_write?(acquire_gen) == :revalidate,
             "a coordinator opened before the first renewal baselined the pre-renewal generation " <>
               "and never revalidated"
    end
  end

  # Expert review 2026-10-15 #16 (SYMPTOM): the wall-vs-mono trip-wire ran only in `do_renew`, so
  # lock-free readers trusted the monotonic deadline after a host suspend until the next renew
  # tick. Invariant: the published WALL deadline can only TRIP `valid_for_write?/1`, never extend it.
  describe "the published wall deadline trips lock-free readers (#16)" do
    test "wall_expired?/2 boundary: nil never trips; trips exactly at deadline - margin" do
      now = System.system_time(:millisecond)
      refute Heartbeat.wall_expired?(nil, 10_000)
      refute Heartbeat.wall_expired?(now + 3_600_000, 10_000)
      assert Heartbeat.wall_expired?(now - 1, 10_000)
      assert Heartbeat.wall_expired?(now + 5_000, 10_000)
    end

    test "a passed wall deadline is :not_valid though the monotonic deadline is valid",
         %{pid: pid} do
      gen = Heartbeat.generation()
      assert Heartbeat.valid_for_write?(gen) == :ok

      # The state a suspend leaves: monotonic frozen (deadline far off), wall deadline already past.
      :sys.replace_state(pid, fn s ->
        Heartbeat.publish_status(%{
          s
          | wall_deadline_ms: System.system_time(:millisecond) - 1_000
        })
      end)

      assert Heartbeat.valid_for_write?(gen) == :not_valid,
             "between renew ticks the lock-free reader trusted the frozen monotonic deadline"

      # The next renew tick republishes a fresh wall deadline and the fence reopens.
      capture_log(fn ->
        send(pid, :renew)
        _ = :sys.get_state(pid)
      end)

      assert Heartbeat.valid_for_write?(Heartbeat.generation()) == :ok
    end

    test "a wall deadline far in the future never extends an expired monotonic deadline",
         %{pid: pid} do
      gen = Heartbeat.generation()

      :sys.replace_state(pid, fn s ->
        Heartbeat.publish_status(%{
          s
          | wall_deadline_ms: System.system_time(:millisecond) + 3_600_000,
            mono_deadline_ms: System.monotonic_time(:millisecond) - 1
        })
      end)

      assert Heartbeat.valid_for_write?(gen) == :not_valid
    end
  end

  # For the write breaker (expert review 2026-10-15 #22): the last measured owner-behind-store skew.
  describe "measured_skew_ms/0" do
    setup do
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

      :ok
    end

    test "publishes the owner-behind-store skew, clamped to >= 0", %{pid: pid} do
      # Below the 15 s self-lapse bound, so the renewal is accepted and the skew recorded.
      Env.put!(:heartbeat_skew_ms, 7_000)
      send(pid, :renew)
      _ = :sys.get_state(pid)
      skew = Heartbeat.measured_skew_ms()
      assert skew >= 6_900 and skew <= 7_500

      # Owner AHEAD of the store is not the steal direction: clamped to 0.
      Env.put!(:heartbeat_skew_ms, -9_000)
      send(pid, :renew)
      _ = :sys.get_state(pid)
      assert Heartbeat.measured_skew_ms() == 0
    end

    test "is 0 when the heartbeat is down" do
      :ok = stop_supervised(Fathom.Shard.Heartbeat)
      assert Heartbeat.measured_skew_ms() == 0
    end
  end

  test "clears its heartbeat on clean shutdown", %{pid: pid, owner: owner} do
    assert {:ok, _} = Storage.read_heartbeat(owner)
    ref = Process.monitor(pid)
    :ok = stop_supervised(Fathom.Shard.Heartbeat)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, 1_000
    assert Storage.read_heartbeat(owner) == :not_found
  end

  # Expert review #6: the coordinator's lease owner is the incarnation-qualified
  # node()#<nonce>, and a same-machine restart clears the PREVIOUS incarnation's
  # heartbeat object (its nonce is persisted locally) — otherwise the node's own old
  # locks would stay {:held} against it for up to a heartbeat TTL after a crash.
  test "owner is incarnation-qualified and a restart clears the previous incarnation's heartbeat" do
    assert Heartbeat.owner() =~ ~r/##{Heartbeat.incarnation()}\z/

    # Simulate the previous boot: its nonce persisted locally, its object still fresh.
    inc_file = Path.join(Path.dirname(Fathom.Shard.db_path("x")), ".incarnation")
    prev_content = File.read(inc_file)
    File.mkdir_p!(Path.dirname(inc_file))
    File.write!(inc_file, "prevnonce99")
    prev_owner = "#{node()}#prevnonce99"
    {:ok, _} = Storage.renew_heartbeat(prev_owner, 60_000)

    on_exit(fn ->
      case prev_content do
        {:ok, c} -> File.write!(inc_file, c)
        _ -> File.rm(inc_file)
      end
    end)

    # A default-owner boot (the app path). The predecessor's heartbeat is FRESH, so
    # it is not cleared immediately (expert review #16: fresh can't distinguish
    # "crashed seconds ago" from "alive on a shared volume") — the boot schedules a
    # re-check instead.
    :ok = stop_supervised(Fathom.Shard.Heartbeat)
    pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_default_owner)
    _ = :sys.get_state(pid)

    assert {:ok, %{expires_at_ms: prev_exp}} = Storage.read_heartbeat(prev_owner),
           "a still-fresh predecessor heartbeat must not be cleared before the re-check"

    # Drive the scheduled re-check: the predecessor's expiry is FROZEN (no renewer —
    # it is dead), so the second read clears it — the #6 fast restart, one renew
    # interval late instead of a full TTL.
    ref = attach_recheck()
    send(pid, {:clear_previous_incarnation, prev_owner, prev_exp})
    assert_receive {:recheck, ^ref, ^prev_owner, :cleared}, 2_000

    assert Storage.read_heartbeat(prev_owner) == :not_found,
           "a frozen (dead) previous incarnation's heartbeat must be cleared so its locks are stealable"

    assert File.read!(inc_file) == Heartbeat.incarnation()
  end

  # Expert review round-2 #16: sharing the .incarnation file is NOT proof the
  # predecessor is dead — a persisted/remounted :shard_data_dir (hostPath/PV/NFS) is
  # shared with a node still serving (termination grace, or a PV remounted across
  # machines). Clearing a LIVE node's heartbeat declares its every long-held shard
  # instantly stealable (locks are never renewed in heartbeat mode) while the victim
  # keeps serving — fleet-wide split-brain. The invariant: a heartbeat whose expiry
  # ADVANCES between the boot read and the re-check has a live renewer and must
  # never be cleared.
  test "a live predecessor's renewed heartbeat is refused, not cleared" do
    inc_file = Path.join(Path.dirname(Fathom.Shard.db_path("x")), ".incarnation")
    prev_content = File.read(inc_file)
    File.mkdir_p!(Path.dirname(inc_file))
    File.write!(inc_file, "livenonce42")
    prev_owner = "#{node()}#livenonce42"
    {:ok, _} = Storage.renew_heartbeat(prev_owner, 60_000)

    on_exit(fn ->
      Storage.clear_heartbeat(prev_owner)

      case prev_content do
        {:ok, c} -> File.write!(inc_file, c)
        _ -> File.rm(inc_file)
      end
    end)

    :ok = stop_supervised(Fathom.Shard.Heartbeat)
    pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_live_prev)
    _ = :sys.get_state(pid)

    assert {:ok, %{expires_at_ms: exp_at_boot}} = Storage.read_heartbeat(prev_owner),
           "a fresh predecessor heartbeat must survive the boot read"

    # The predecessor is ALIVE: it renews between the boot read and the re-check.
    {:ok, _} = Storage.renew_heartbeat(prev_owner, 90_000)

    ref = attach_recheck()

    log =
      capture_log(fn ->
        send(pid, {:clear_previous_incarnation, prev_owner, exp_at_boot})
        # Await the off-process recheck inside the capture so its "refusing" log is captured.
        assert_receive {:recheck, ^ref, ^prev_owner, :live}, 2_000
      end)

    assert {:ok, _} = Storage.read_heartbeat(prev_owner),
           "a heartbeat with a live renewer must never be cleared (split-brain steal window)"

    assert log =~ "refusing to clear previous incarnation"
  end

  # The other side of #16's trade: a predecessor already stale by the steal margin is
  # dead for certain (a live renewer can never leave its heartbeat stale), so the #6
  # fast path clears it immediately at boot — no re-check wait.
  test "a stale previous incarnation's heartbeat is cleared immediately at boot" do
    inc_file = Path.join(Path.dirname(Fathom.Shard.db_path("x")), ".incarnation")
    prev_content = File.read(inc_file)
    File.mkdir_p!(Path.dirname(inc_file))
    File.write!(inc_file, "deadnonce77")
    prev_owner = "#{node()}#deadnonce77"
    # Expired well past the steal margin (a negative TTL back-dates the expiry).
    {:ok, _} = Storage.renew_heartbeat(prev_owner, -60_000)

    on_exit(fn ->
      Storage.clear_heartbeat(prev_owner)

      case prev_content do
        {:ok, c} -> File.write!(inc_file, c)
        _ -> File.rm(inc_file)
      end
    end)

    :ok = stop_supervised(Fathom.Shard.Heartbeat)
    pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_stale_prev)
    _ = :sys.get_state(pid)

    assert Storage.read_heartbeat(prev_owner) == :not_found,
           "a stale-by-margin predecessor heartbeat is provably dead and clears at boot"

    # Round-2 #34: the fast-restart path was incomplete — post-clear, the
    # predecessor's RECENTLY-RENEWED locks (fresh TTL) fell to the :not_found
    # lock-TTL fallback and blocked this node ~TTL+margin per recently-held shard.
    # A PROVEN-dead incarnation's fresh lock must be stealable immediately.
    dir = Application.get_env(:fathom, Fathom.Shard.Storage.Local)[:dir]
    File.mkdir_p!(dir)

    File.write!(
      Path.join(dir, "sh34.lock"),
      Jason.encode!(%{
        "owner" => prev_owner,
        "epoch" => 1,
        "expires_at_ms" => System.system_time(:millisecond) + 60_000
      })
    )

    # UPDATED 2026-08-22 (expert review 2026-08-20 #10). This used to assert the steal succeeds on
    # the FIRST attempt. It no longer does, and the change is deliberate rather than a regression:
    # a cleared heartbeat proves the heartbeat OBJECT stopped, not that the PROCESS did, and a node
    # whose Heartbeat GenServer died while it kept serving reads identically — while going on
    # renewing every lock it holds via the legacy fence. Stealing from it is a double-serve window.
    #
    # So the fast path now additionally requires a two-read renewal probe (`Storage`'s
    # `fast_steal_ok?/4`): one observation starts the clock, and a second of the SAME lock, a probe
    # window later with an unchanged expiry, proves nobody is renewing it.
    #
    # #34's win is REDUCED, not removed, and that trade was made explicitly: the wait goes from
    # `ttl + margin` (~40 s at defaults) to `ttl/2` (~15 s), and it is paid ONCE PER INCARNATION
    # rather than once per shard — so a node holding a thousand shards pays it once.
    assert {:error, {:held, ^prev_owner, _}} =
             Storage.acquire_lease("sh34", "contender@node", 30_000),
           "the first attempt must NOT fast-steal: one observation of a lock proves nothing " <>
             "about whether anyone is renewing it"

    # Second observation, past the probe window, expiry unchanged. Driven by moving the window to
    # zero rather than by sleeping — the state machine takes the clock as an argument precisely so
    # no test has to wait out a real renewal cadence.
    Env.put!(:lease_quiescence_probe_ms, 0)

    assert {:ok, %{epoch: 2, took_over: true}} =
             Storage.acquire_lease("sh34", "contender@node", 30_000),
           "once the probe has settled, a proven-dead incarnation's fresh lock must be stealable " <>
             "without waiting out the ~40s lock-TTL fallback — that is round-2 #34's win and it " <>
             "must survive #10"
  end

  # Expert review 2026-11-07 #31. `owner/0` is `<node_key>#<nonce>` since 2026-10-15 #17, but
  # `clear_previous_incarnation/0` still built the predecessor as `<node()>#<nonce>`. With NODE_KEY set
  # (the chaos rig and the fleet docs require it) that object never exists: `judge_previous/1` read
  # `:not_found`, returned `:ok` WITHOUT clearing or `mark_incarnation_dead/1`, and the recheck branch
  # was unreachable, so the same-machine fast restart did nothing and a hard crash leaked one heartbeat
  # object. Both existing tests above build `prev_owner` from `node()` and never set `:node_key`, so
  # test and code agreed and both disagreed with prod. These two use a key that is not `node()`.
  describe "with NODE_KEY set (expert review 2026-11-07 #31)" do
    setup do
      Env.put!(:node_key, "fathomx")

      inc_file = Path.join(Path.dirname(Fathom.Shard.db_path("x")), ".incarnation")
      prev_content = File.read(inc_file)
      File.mkdir_p!(Path.dirname(inc_file))

      on_exit(fn ->
        case prev_content do
          {:ok, c} -> File.write!(inc_file, c)
          _ -> File.rm(inc_file)
        end
      end)

      :ok = stop_supervised(Fathom.Shard.Heartbeat)
      %{inc_file: inc_file}
    end

    test "a stale previous incarnation is cleared and proven dead at boot", %{inc_file: inc_file} do
      File.write!(inc_file, "deadnonce31")
      prev_owner = "fathomx#deadnonce31"

      assert prev_owner == Heartbeat.owner_for("deadnonce31"),
             "fixture: the predecessor's owner must be the node_key form"

      refute prev_owner =~ to_string(node()), "fixture: node_key must differ from node()"
      {:ok, _} = Storage.renew_heartbeat(prev_owner, -60_000)
      on_exit(fn -> Storage.clear_heartbeat(prev_owner) end)

      pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_nodekey_stale)
      _ = :sys.get_state(pid)

      assert Storage.read_heartbeat(prev_owner) == :not_found,
             "the predecessor's heartbeat (named by node_key) was never looked up"

      assert Storage.incarnation_dead?(prev_owner),
             "a proven-dead predecessor must be marked so its fresh locks are stealable"
    end

    test "a fresh previous incarnation is re-checked, and cleared when its expiry is frozen",
         %{inc_file: inc_file} do
      File.write!(inc_file, "livenonce31")
      prev_owner = Heartbeat.owner_for("livenonce31")
      {:ok, _} = Storage.renew_heartbeat(prev_owner, 60_000)
      on_exit(fn -> Storage.clear_heartbeat(prev_owner) end)
      ref = attach_recheck()

      # A small TTL keeps the scheduled re-check (one renew interval + 1 s) short.
      pid = start_supervised!({Heartbeat, ttl_ms: 300}, id: :heartbeat_nodekey_fresh)
      _ = :sys.get_state(pid)

      assert {:ok, _} = Storage.read_heartbeat(prev_owner),
             "a still-fresh predecessor must not be cleared before the re-check"

      assert_receive {:recheck, ^ref, ^prev_owner, :cleared}, 5_000
      assert Storage.read_heartbeat(prev_owner) == :not_found
      assert Storage.incarnation_dead?(prev_owner)
    end
  end

  # Expert review #8: the lapse generation was process-local state resetting to 0 on
  # restart, so a coordinator that acquired at generation 0 of the PREVIOUS heartbeat
  # incarnation compared 0 != 0 → false → :ok, and flushed without revalidating — even
  # though the restart gap is exactly a window in which a lapse (and a steal) may have
  # occurred. The invariant: "no lapse since acquire" must not be forged by a restart;
  # every re-boot of an already-seen owner counts as a lapse episode.
  test "a heartbeat restart bumps the generation so prior acquirers revalidate",
       %{pid: pid, owner: owner} do
    old_gen = Heartbeat.generation()
    assert Heartbeat.valid_for_write?(old_gen) == :ok

    # Subscribe like a coordinator does (expert review #34), so the restart's
    # broadcast delivery is asserted below.
    :ok = Phoenix.PubSub.subscribe(Fathom.PubSub, Heartbeat.topic())

    ref = Process.monitor(pid)
    :ok = stop_supervised(Fathom.Shard.Heartbeat)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, 1_000

    # The supervisor brings it back with the same owner (crash-restart / new boot).
    pid2 = start_supervised!({Heartbeat, ttl_ms: @ttl, owner: owner}, id: :heartbeat_restarted)
    _ = :sys.get_state(pid2)

    # +1 for the restart itself, +1 more for the restarted process's first-ever renewal (#8).
    new_gen = Heartbeat.generation()
    assert new_gen == old_gen + 2, "a restart must count as a lapse episode"

    assert Heartbeat.valid_for_write?(old_gen) == :revalidate,
           "a coordinator acquired before the restart must revalidate ownership"

    assert Heartbeat.valid_for_write?(new_gen) == :ok

    # Expert review round-2 #15: the restart bumped the generation but never
    # BROADCAST it, so subscribed coordinators (the #34 proactive fence) kept stale
    # acquire_gens until their next flush — unboundedly with the periodic flush
    # disabled — while the restart gap is a real steal window. A restart must
    # proactively notify exactly like a lapse.
    restart_gen = old_gen + 1

    assert_receive {:heartbeat_lapsed, ^restart_gen},
                   1_000,
                   "a heartbeat restart must broadcast the lapse so coordinators revalidate now"
  end

  # Expert review #7: terminate/2 cleared the heartbeat object for ANY reason —
  # including a crash the supervisor immediately reverses (a raise in a callback runs
  # terminate with the exception reason before exiting). During the restart gap the
  # object was absent, so a contender's owner_live? hit the :not_found fallback,
  # judged every long-lived shard on this perfectly-healthy node dead (locks are
  # never renewed in heartbeat mode, so their TTLs are long stale), and stole them
  # while the node was still serving — a fleet-wide split-brain window per crash.
  # The invariant: only a PLANNED shutdown deletes the liveness object.
  test "a crash does NOT clear the heartbeat object", %{pid: pid, owner: owner} do
    assert {:ok, _} = Storage.read_heartbeat(owner)
    ref = Process.monitor(pid)

    capture_log(fn ->
      # An abnormal stop reason takes the crash path through terminate/2.
      GenServer.stop(pid, :simulated_crash)
      assert_receive {:DOWN, ^ref, :process, ^pid, :simulated_crash}, 1_000
    end)

    assert {:ok, _} = Storage.read_heartbeat(owner),
           "a crash must leave the heartbeat object for the restarted process to re-renew"
  end

  # Expert review 2026-08-26 #14. Four compounding properties on the renewal path, and the finding
  # notes WHY they all survived: nothing in this file exercised a slow or failing renew.
  #
  #   (a) renew_heartbeat is a PUT, and Req's default `retry: :safe_transient` covers only
  #       GET/HEAD — so a transient 5xx or socket error lost a whole renewal cycle, unretried.
  #   (b) the S3 request set connect_timeout but neither receive_timeout (Req default 15 000 ms)
  #       nor pool_timeout (Finch default 5 000 ms), so one stalled attempt could occupy ~23 s
  #       against a 10 s cadence and a 30 s TTL.
  #   (c) schedule_renew armed the next tick renew_ms after the previous attempt RETURNED, so the
  #       cadence degraded in proportion to store latency — backwards for a liveness signal.
  #
  # Two missed renewals put valid_for_write?/1 at :not_valid, which stops EVERY durability flush
  # on the node, starts the write-fence clock, and at margin + steal_margin 503s the node's writes
  # fleet-wide; past ttl + steal_margin peers may steal its whole keyspace slice while it is
  # healthy and serving. The trigger is ordinary pool contention, not a partition.
  describe "renewal is bounded and retried within its cycle (#14)" do
    setup do
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

      :ok
    end

    test "a transient failure is retried inside the SAME cycle, not lost to the next one",
         %{pid: pid, owner: owner} do
      test_pid = self()
      attempts = :counters.new(1, [])

      # Fail the first attempt, pass the second — the (a) shape exactly.
      Env.put!(:faulty_renew_heartbeat, fn _opts ->
        n = :counters.get(attempts, 1) + 1
        :counters.add(attempts, 1, 1)
        send(test_pid, {:renew_attempt, n})
        if n == 1, do: {:error, {:transient, :s3_unreachable}}, else: :pass
      end)

      {:ok, %{expires_at_ms: before_exp}} = Storage.read_heartbeat(owner)

      capture_log(fn ->
        send(pid, :renew)
        # Sync on the GenServer having finished the whole cycle.
        _ = :sys.get_state(pid)
      end)

      assert_received {:renew_attempt, 1}

      assert_received {:renew_attempt, 2},
                      "a transient renew failure was not retried inside its cycle; " <>
                        "pre-fix this lost the whole cycle and two lost cycles lapse the node"

      {:ok, %{expires_at_ms: after_exp}} = Storage.read_heartbeat(owner)
      assert after_exp >= before_exp, "the retry did not actually renew the stored heartbeat"

      # And the in-cycle recovery means the node never entered a lapse.
      refute :sys.get_state(pid).lapsed
    end

    test "each attempt carries a budget well under the renewal cadence", %{pid: pid} do
      test_pid = self()

      Env.put!(:faulty_renew_heartbeat, fn opts ->
        send(test_pid, {:renew_opts, opts})
        :pass
      end)

      send(pid, :renew)
      _ = :sys.get_state(pid)

      assert_received {:renew_opts, opts}
      budget = Keyword.get(opts, :budget_ms)

      renew_ms = :sys.get_state(pid).renew_ms

      assert is_integer(budget) and budget > 0,
             "the renew PUT carries no per-attempt budget, so Req's 15s receive_timeout and " <>
               "Finch's 5s pool_timeout apply — ~23s against a #{renew_ms}ms cadence"

      assert budget <= div(renew_ms, 3) + 1,
             "the per-attempt budget (#{budget}ms) must leave room for more than one attempt " <>
               "inside the #{renew_ms}ms cycle"
    end

    test "the whole retry loop stays inside one cycle when every attempt fails",
         %{pid: pid} do
      attempts = :counters.new(1, [])

      Env.put!(:faulty_renew_heartbeat, fn _opts ->
        :counters.add(attempts, 1, 1)
        {:error, {:transient, :s3_unreachable}}
      end)

      capture_log(fn ->
        send(pid, :renew)
        _ = :sys.get_state(pid)
      end)

      # Bounded: it must retry, and it must stop. An unbounded loop here would block the
      # heartbeat process past its own TTL, which is the failure it exists to prevent.
      n = :counters.get(attempts, 1)
      assert n > 1, "a failing renew was not retried at all"
      assert n <= 3, "the retry loop is not bounded by the cycle (#{n} attempts)"
    end
  end

  # The (c) half, pinned on the pure function rather than on wall-clock. A timing assertion here
  # is exactly the flake shape AGENTS.md records; `renew_delay_ms/2` is the whole rule.
  describe "renewal is scheduled at a FIXED RATE (#14c)" do
    test "the next tick is measured from the START of the cycle, not from when it returned" do
      # Pre-fix the delay was always renew_ms regardless of elapsed, so a cycle that took 9 s
      # against a 10 s cadence produced a 19 s gap — the cadence degrading in proportion to store
      # latency, which is backwards for a liveness signal.
      assert Heartbeat.renew_delay_ms(10_000, 0) == 10_000
      assert Heartbeat.renew_delay_ms(10_000, 4_000) == 6_000
      assert Heartbeat.renew_delay_ms(10_000, 9_000) == 1_000

      # A cycle that consumed its whole budget re-fires immediately rather than adding another
      # full interval on top. Never negative — Process.send_after/3 rejects that.
      assert Heartbeat.renew_delay_ms(10_000, 10_000) == 0
      assert Heartbeat.renew_delay_ms(10_000, 25_000) == 0
    end
  end

  # Expert review 2026-08-26 #18. `mark_lapse/1` called `broadcast_lapse/1` INLINE, and
  # `Phoenix.PubSub.broadcast/3` runs `Registry.dispatch/3`, which for a `:duplicate` registry
  # dispatches in the CALLING process — an `:ets.lookup` per partition copying one entry per
  # subscribed coordinator into the heartbeat's own heap, then one `send` each. Every open
  # coordinator on the node subscribes to that single topic.
  #
  # MEASURED against a synthetic 30 000-subscriber topic, which is the finding's own falsifying
  # experiment ("if it is microseconds, the dispatch is not the cost"): **p50 35 ms**, range
  # 32-41 ms over ten samples. So the one component whose entire purpose is to be O(1) per node —
  # the F1 fix that replaced ~100k PUT/s with one PUT — was doing 35 ms of O(open-shards) work
  # inside its own critical path, at the moment it is already behind. Every millisecond there
  # extends the lapse, and the lapse is what triggers #13's revalidation fan-out.
  describe "the lapse fan-out does not run in the heartbeat process (#18)" do
    setup %{pid: hb} do
      test_pid = self()
      handler = "lapsefan-#{System.unique_integer([:positive])}"

      # Scoped to THIS test's heartbeat AND to lapses it raises from here on. Telemetry is
      # node-global, so an unscoped handler also counted a lapse from any other heartbeat still
      # alive on the node, and the asserts below match one literal `inline` value: a stray event
      # with the right value made them pass for a lapse this test never caused. The emitter is the
      # heartbeat itself (inline) or the task it started, whose `$callers` names it.
      #
      # The generation floor is the second half, and `$callers` alone is NOT enough: this very
      # heartbeat's FIRST renewal (done in the outer setup) ends its pre-renewal episode and fans a
      # lapse out through a task, which reports `lapse_broadcast` only AFTER its
      # `Registry.dispatch/3` to every coordinator subscribed to the topic returns. With a few
      # hundred leftover subscribers that is ~a millisecond, so the event lands after this attach
      # and a `refute_received` sees `{:lapse_broadcast, false}` for a lapse the test never caused
      # (full-suite flake, three failures; reproduced at ~100 subscribers on the topic). Every lapse
      # the tests force carries a generation above the one sampled here.
      baseline = Heartbeat.generation()

      :ok =
        :telemetry.attach(
          handler,
          [:fathom, :shard, :heartbeat, :lapse_broadcast],
          fn _e, _m, meta, _c ->
            if meta.generation > baseline and hb in [self() | Process.get(:"$callers", [])],
              do: send(test_pid, {:lapse_broadcast, meta.inline})
          end,
          nil
        )

      on_exit(fn -> :telemetry.detach(handler) end)
      %{lapse_baseline: baseline}
    end

    # Forces the lapse edge: an expired deadline plus a renew tick.
    defp force_lapse(pid) do
      capture_log(fn ->
        :sys.replace_state(pid, fn s ->
          %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000, lapsed: false}
        end)

        send(pid, :renew)
        _ = :sys.get_state(pid)
      end)
    end

    test "the fan-out runs OFF the heartbeat process", %{pid: pid} do
      # THE HONEST ASSERTION, after a first draft that was not one. "The heartbeat is not blocked"
      # is NOT observable at test scale: `Registry.dispatch/3`'s cost is per subscriber, and with
      # two subscribers it is microseconds whether it runs inline or in a task. A test that
      # asserted delivery would have passed either way.
      #
      # So assert the structural property instead — the dispatch is performed by a task, reported
      # by the event emitted where the fan-out actually happens.
      force_lapse(pid)

      assert_receive {:lapse_broadcast, false},
                     5_000,
                     "the lapse fan-out ran INLINE in the heartbeat process. Measured at p50 " <>
                       "35 ms against 30 000 subscribers, inside the critical path that ends " <>
                       "the lapse."
    end

    test "a lapse event from a different heartbeat is not counted as this one's", ctx do
      # Pins the scoping above: an emitter that is neither this test's heartbeat nor a task it
      # started is dropped, whatever `inline` it carries. The generation is ABOVE the floor so
      # only the emitter check can drop it.
      for inline <- [false, true] do
        task =
          Task.async(fn ->
            :telemetry.execute([:fathom, :shard, :heartbeat, :lapse_broadcast], %{count: 1}, %{
              generation: ctx.lapse_baseline + 1_000,
              inline: inline
            })
          end)

        Task.await(task)
      end

      refute_received {:lapse_broadcast, _}
    end

    test "this heartbeat's own startup-episode event is not counted as a forced lapse",
         %{pid: pid} = ctx do
      # Pins the generation floor: the event the heartbeat's first renewal fans out carries a
      # generation at or below the baseline sampled after it, and arrives late by design. Emitted
      # here from a process whose `$callers` names the heartbeat — exactly what that task is.
      task =
        Task.async(fn ->
          Process.put(:"$callers", [pid])

          :telemetry.execute([:fathom, :shard, :heartbeat, :lapse_broadcast], %{count: 1}, %{
            generation: ctx.lapse_baseline,
            inline: false
          })
        end)

      Task.await(task)
      refute_received {:lapse_broadcast, _}
    end

    test "the generation bump and publish stay INLINE, so the fence sees the lapse immediately",
         %{pid: pid} do
      # The finding's integrity guard. Moving the bump or `publish_status/1` off-process would let
      # `valid_for_write?/1` keep answering with the pre-lapse generation while the broadcast was
      # still queued — a window where the node believes it is valid and nothing says otherwise.
      before_gen = Heartbeat.generation()

      capture_log(fn ->
        :sys.replace_state(pid, fn s ->
          %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000, lapsed: false}
        end)

        send(pid, :renew)
        _ = :sys.get_state(pid)
      end)

      # Read through the lock-free status table, which is what the coordinators' fence reads.
      assert Heartbeat.generation() > before_gen,
             "the generation bump did not land synchronously with mark_lapse/1 — the fence would " <>
               "still read the pre-lapse generation while the broadcast was in flight"
    end

    test "a missing task supervisor falls back to broadcasting inline, never to silence", %{
      pid: pid
    } do
      # The scale/bench harness runs without the full tree. A lapse that notified nobody would be
      # worse than a slow one, so the fallback is inline rather than skip — and it SAYS so, which
      # is what makes a sustained inline rate alertable rather than invisible.
      #
      # The heartbeat starts its off-process work under `state.task_supervisor` (the `:task_supervisor`
      # start option, default `Fathom.TaskSupervisor`). Point THIS heartbeat at a name nobody
      # registered, instead of unregistering the app-global supervisor for the length of the test:
      # a coordinator that exited in that window got `:noproc` from it (cleanliness audit
      # 2026-11-13 #40).
      :sys.replace_state(
        pid,
        &Map.put(&1, :task_supervisor, :heartbeat_test_no_such_task_supervisor)
      )

      force_lapse(pid)

      assert_receive {:lapse_broadcast, true},
                     5_000,
                     "with no task supervisor the lapse was not broadcast at all — silence is " <>
                       "worse than a slow heartbeat here"
    end

    # Expert review 2026-11-07 #80. `Phoenix.PubSub.broadcast/3` also reaches every node joined by
    # distributed Erlang (the phx.new `DNSCluster` child was wired then and has since been
    # removed; the broadcast stays local). A coordinator compares the message's generation with its OWN node's `acquire_gen`
    # and another node's generation almost always differs, so one node's store trouble armed a
    # `check_lease` GET on every coordinator of every node. The generation is node-local state, so
    # the lapse goes to this node's coordinators only.
    #
    # The review's regression sketch is two `:peer` nodes; the test VM is not distributed, so this
    # pins the same property at the one place it is decided: the cluster-wide path is
    # `Phoenix.PubSub.PG2.broadcast/4` (the adapter's call that forwards to remote nodes), which
    # `local_broadcast/4` never reaches. The call is traced for processes spawned after this point
    # (the fan-out runs in a fresh task), filtered to the lapse topic.
    test "the lapse is delivered to this node's subscribers and is never broadcast cluster-wide",
         %{pid: pid} do
      topic = Heartbeat.topic()

      :erlang.trace_pattern(
        {Phoenix.PubSub.PG2, :broadcast, 4},
        [{[:_, topic, :_, :_], [], []}],
        [:local]
      )

      :erlang.trace(:new, true, [:call, {:tracer, self()}])

      on_exit(fn ->
        :erlang.trace(:new, false, [:call])
        :erlang.trace_pattern({Phoenix.PubSub.PG2, :broadcast, 4}, false, [:local])
      end)

      :ok = Phoenix.PubSub.subscribe(Fathom.PubSub, topic)
      force_lapse(pid)

      # The local subscriber (standing in for a coordinator on this node) is still notified...
      assert_receive {:heartbeat_lapsed, _gen}, 5_000

      # ...and the fan-out's own event arrives only after its dispatch returned, so any traced call
      # it made is already in this mailbox.
      assert_receive {:lapse_broadcast, false}, 5_000

      refute_received {:trace, _pid, :call, {Phoenix.PubSub.PG2, :broadcast, _args}},
                      "the lapse was broadcast to every node of the cluster"
    end
  end

  # Expert review 2026-12-01 #8. Finch RAISES (`RuntimeError: Finch was unable to provide a
  # connection within the timeout`) when its pool is exhausted, Req does not catch it, and nothing
  # in the renew loop did: the Heartbeat died on every saturated renew and crash-looped while the
  # pool stayed full, publishing a nil deadline (`:not_valid` for every coordinator and Session)
  # each time. The loop was built around `{:error, _}` (2026-08-26 #14); a raise must land there.
  describe "a store call that raises is a failed renew, not a crash (2026-12-01 #8)" do
    setup do
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      :ok
    end

    for {label, fault} <- [
          {"a raise (Finch pool exhausted)",
           quote(do: fn _opts -> raise "Finch was unable to provide a connection" end)},
          {"an exit (a pool/GenServer call timing out)",
           quote(
             do: fn _opts -> exit({:timeout, {GenServer, :call, [:pool, :checkout, 100]}}) end
           )},
          {"a throw", quote(do: fn _opts -> throw(:pool_full) end)}
        ] do
      test "#{label} leaves the Heartbeat alive and the loop in its failure path", %{pid: pid} do
        Env.put!(:faulty_renew_heartbeat, unquote(fault))
        ref = Process.monitor(pid)
        gen_before = Heartbeat.generation()

        log =
          capture_log(fn ->
            send(pid, :renew)
            # `:sys.get_state/1` exits if the process died handling `:renew`.
            _ = :sys.get_state(pid)
          end)

        refute_received {:DOWN, ^ref, :process, ^pid, _},
                        "the Heartbeat crashed on a store call that raised"

        assert Process.whereis(Fathom.Shard.Heartbeat) == pid, "the Heartbeat was restarted"
        assert Heartbeat.generation() >= gen_before
        assert log =~ "heartbeat renew failed" or log =~ "renew", "the failure was not reported"

        # And it recovers on its own once the store answers again.
        Application.delete_env(:fathom, :faulty_renew_heartbeat)
        send(pid, :renew)
        _ = :sys.get_state(pid)
        assert Heartbeat.valid_for_write?(Heartbeat.generation()) in [:ok, :revalidate]
      end
    end
  end

  # Expert review 2026-12-01 #21, then 2026-12-04 #8 and its second half. The previous-incarnation RECHECK is
  # a `send_after` to the Heartbeat itself. The nonce file is the SET OF INCARNATIONS NOT YET JUDGED, the
  # current one last: boot appends the current nonce and keeps every predecessor without a verdict; a
  # nonce leaves only when the recheck proves its heartbeat dead or gone. A crash or a raise before the
  # verdict therefore loses neither the predecessor (#21) nor the incarnation that took locks since (#8).
  #
  # CHANGED by the 2026-12-04 second half: these tests used to pin ONE nonce in the file ("stays until the
  # recheck has run", then "is replaced by the current one"), which is the design that dropped one of the
  # two incarnations whichever way it went.
  describe "the nonce file keeps every incarnation without a verdict (2026-12-01 #21, 2026-12-04 #8)" do
    defp inc_file, do: Path.join(Path.dirname(Fathom.Shard.db_path("x")), ".incarnation")

    defp seed_nonce_file!(content, owners) do
      prev_content = File.read(inc_file())
      File.mkdir_p!(Path.dirname(inc_file()))
      File.write!(inc_file(), content)

      on_exit(fn ->
        for o <- owners, do: Storage.clear_heartbeat(o)

        case prev_content do
          {:ok, c} -> File.write!(inc_file(), c)
          _ -> File.rm(inc_file())
        end
      end)
    end

    defp nonces, do: inc_file() |> File.read!() |> String.split("\n", trim: true)

    test "boot keeps the predecessor beside the current nonce, and the recheck settles it" do
      seed_nonce_file!("crashnonce77", ["#{node()}#crashnonce77"])
      prev_owner = "#{node()}#crashnonce77"
      {:ok, _} = Storage.renew_heartbeat(prev_owner, 60_000)

      :ok = stop_supervised(Fathom.Shard.Heartbeat)
      pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_crash_prev)
      _ = :sys.get_state(pid)

      assert {:ok, %{expires_at_ms: prev_exp}} = Storage.read_heartbeat(prev_owner)

      # Booted, recheck scheduled and not yet run: the predecessor is still unjudged, and this
      # incarnation is already recorded (a crash now loses neither).
      assert nonces() == ["crashnonce77", Heartbeat.incarnation()]

      ref = attach_recheck()
      send(pid, {:clear_previous_incarnation, prev_owner, prev_exp})
      assert_receive {:recheck, ^ref, ^prev_owner, :cleared}, 2_000
      assert nonces() == [Heartbeat.incarnation()]
    end

    test "a recheck that raises leaves the predecessor unjudged and this incarnation recorded" do
      seed_nonce_file!("raisenonce88", ["#{node()}#raisenonce88"])
      prev_owner = "#{node()}#raisenonce88"
      {:ok, _} = Storage.renew_heartbeat(prev_owner, 60_000)

      :ok = stop_supervised(Fathom.Shard.Heartbeat)
      pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_raise_prev)
      _ = :sys.get_state(pid)
      assert {:ok, %{expires_at_ms: prev_exp}} = Storage.read_heartbeat(prev_owner)
      assert nonces() == ["raisenonce88", Heartbeat.incarnation()]

      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      test_pid = self()

      Env.put!(
        :faulty_before,
        {:read_heartbeat,
         fn owner ->
           if owner == prev_owner do
             send(test_pid, :raising)
             raise("store down")
           end
         end}
      )

      capture_log(fn ->
        send(pid, {:clear_previous_incarnation, prev_owner, prev_exp})
        assert_receive :raising, 2_000
        # The task has raised; the Heartbeat answers a call after it, so nothing is mid-flight.
        _ = :sys.get_state(pid)
      end)

      # The raised recheck reached no verdict: the predecessor stays for the next boot to judge,
      # and the current nonce was never lost (it is in the file from boot).
      assert nonces() == ["raisenonce88", Heartbeat.incarnation()]
    end

    # 2026-12-04 second half: a BEAM that dies before the recheck fires. Old design: boot 2 saw one nonce
    # (the predecessor's, kept for #21) and never the incarnation that took locks in between, so
    # that incarnation's fresh heartbeat held its locks `{:held, I1}` for TTL + margin.
    test "a second boot before the recheck judges the predecessor AND the incarnation between" do
      p0 = "#{node()}#p0nonce"
      seed_nonce_file!("p0nonce", [p0])
      {:ok, _} = Storage.renew_heartbeat(p0, 60_000)

      current = Heartbeat.incarnation()
      i1 = "#{node()}##{current}"
      i2_nonce = "second#{System.unique_integer([:positive])}"
      on_exit(fn -> :persistent_term.put({Fathom, :incarnation}, current) end)

      :ok = stop_supervised(Fathom.Shard.Heartbeat)
      pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_boot_one)
      _ = :sys.get_state(pid)
      assert nonces() == ["p0nonce", current]

      # Boot one dies before its recheck ran. Its heartbeat object is fresh, as a crashed BEAM leaves it.
      :ok = stop_supervised(:heartbeat_boot_one)
      {:ok, _} = Storage.renew_heartbeat(i1, 60_000)
      on_exit(fn -> Storage.clear_heartbeat(i1) end)

      :persistent_term.put({Fathom, :incarnation}, i2_nonce)
      start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_boot_two)

      assert nonces() == ["p0nonce", current, i2_nonce],
             "boot two dropped an incarnation without judging it"
    end

    test "nonces whose heartbeat is gone are settled at boot" do
      seed_nonce_file!(Enum.map_join(1..3, "\n", &"gone#{&1}"), [])
      :ok = stop_supervised(Fathom.Shard.Heartbeat)
      start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_gone_prev)
      assert nonces() == [Heartbeat.incarnation()]
    end

    # The boot-time half of 2026-12-01 #8 (a store call that raises while the pool is exhausted): the
    # Heartbeat still boots, no nonce is judged away, and the file stays bounded.
    test "nonces that cannot be read at boot stay for the next boot, capped at the newest eight" do
      seed_nonce_file!(Enum.map_join(1..12, "\n", &"old#{&1}"), [])
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      Env.put!(:faulty_before, {:read_heartbeat, fn _owner -> raise "pool exhausted" end})

      :ok = stop_supervised(Fathom.Shard.Heartbeat)

      capture_log(fn ->
        pid = start_supervised!({Heartbeat, ttl_ms: @ttl}, id: :heartbeat_unreadable_prev)
        _ = :sys.get_state(pid)
      end)

      assert nonces() == Enum.map(5..12, &"old#{&1}") ++ [Heartbeat.incarnation()]
    end
  end
end
