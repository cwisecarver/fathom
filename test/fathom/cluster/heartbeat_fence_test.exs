defmodule Fathom.Cluster.HeartbeatFenceTest do
  @moduledoc """
  The coordinator in HEARTBEAT mode (the F1 fix): liveness is the node heartbeat, so
  a coordinator does NO per-shard lease renewal (the storm is gone), and the flush
  fence is the heartbeat's validity + a lock re-check only after a lapse. Proves both
  the win (no renewal timer) and that single-writer safety still holds (a stolen
  shard self-fences instead of clobbering the new owner).
  """
  use Fathom.ClusterShardCase, async: false

  alias Fathom.Shard.Heartbeat
  alias Fathom.Shard.WriteFence
  alias Fathom.Test.{Await, Env}

  setup %{shard: shard} do
    # Idle-stop fast so the flush path runs during the test.
    Application.put_env(:fathom, :shard_idle_ms, 50)
    # Start the node heartbeat (the app leaves it off in test) → coordinators open in
    # heartbeat mode. Long TTL so it never lapses on its own; tests force a lapse.
    hb = start_supervised!({Heartbeat, ttl_ms: 30_000})
    _ = :sys.get_state(hb)
    on_exit(fn -> File.rm(hb_file()) end)
    %{shard: shard, hb: hb}
  end

  test "an open shard schedules NO per-shard renewal (the storm is gone)", %{shard: shard} do
    {:ok, conn} = ShardExecutor.open(shard)
    {:ok, coordinator} = Shards.ensure(shard)
    state = :sys.get_state(coordinator)

    assert state.renew_timer == nil, "heartbeat mode must not arm a per-shard renewal timer"
    assert is_integer(state.acquire_gen), "heartbeat mode records the acquire generation"

    close_and_stop(shard, conn)
  end

  test "a clean idle flush still persists data (durability works without renewal)",
       %{shard: shard} do
    {:ok, conn} = ShardExecutor.open(shard)
    {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
    {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('alice')"))

    close_and_stop(shard, conn)

    assert File.exists?(remote_db(shard)),
           "a clean idle flush persists the shard in heartbeat mode"
  end

  test "a stolen shard self-fences at flush: revalidate → drop, never clobber the new owner",
       %{shard: shard, hb: hb} do
    capture_log(fn ->
      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('alice')"))

      {:ok, coordinator} = Shards.ensure(shard)
      ref = Process.monitor(coordinator)

      # A thief takes the lock — which is only possible because our heartbeat lapsed.
      put_raw_lock(shard, "thief@node", 999, now_ms() + 60_000)

      # Force that lapse by bumping the generation DIRECTLY (no renew tick, so no
      # lapse broadcast — the proactive #34 path is tested separately below; this
      # test pins the lazy flush-path fence that guards a missed broadcast). Now the
      # fence can't just trust the heartbeat — it must revalidate the lock.
      # (publish_status syncs the lock-free ETS view the fence reads, round-2 #26.)
      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{s | generation: s.generation + 1, lapsed: true})
      end)

      # Releasing the last connection idles → flush → fence: :revalidate →
      # check_lease sees the thief → drop local WITHOUT flushing.
      :ok = ShardExecutor.close(conn)
      assert_receive {:DOWN, ^ref, :process, ^coordinator, :normal}, 2_000
    end)

    refute File.exists?(remote_db(shard)), "fenced coordinator must not flush over the new owner"
    refute File.exists?(local_db(shard)), "fenced coordinator drops its local copy"
  end

  # Expert review 2026-08-26 #13a. `handle_info(:revalidate_lapse, …)` called `Fence.check/2`
  # SYNCHRONOUSLY in the coordinator's own process, and in heartbeat mode a lapse routes to
  # `revalidate/2`, which is a real `Storage.check_lease/2` object-store GET plus Req's retry
  # ladder. So the coordinator's mailbox was blocked for a full storage RTT — and the lapse
  # broadcast reaches EVERY open coordinator at the same instant, so at the shipped
  # `:max_open_shards` the whole node stalls its checkout/checkin path at the exact moment it has
  # just proved it could not keep one small object fresh: checkouts queue, checkins queue (idle
  # detection and LRU eviction lag), and `evict/2`'s 2 s probe budget expires against coordinators
  # that are merely blocked.
  #
  # The invariant is RESPONSIVENESS DURING the check, which is why the fixture holds `check_lease`
  # open rather than timing a fast one: with the GET in flight, the coordinator must still answer.
  # Pre-fix it cannot — it is inside `Fence.check/2` — and this times out.
  #
  # The hold is `FaultyStorage`'s `:faulty_renew_lease` hook: the revalidation renews the lock (Jepsen
  # 2026-10-24). This was `:faulty_check_lease`, written to prove the flush's 412-reconcile runs
  # off-process (review 2026-07-14 #8); this is the third inline round trip in the module, after the
  # flush fence (#18) and the legacy renew PUT (#29).
  test "a lapse revalidation does not block the coordinator mailbox", %{shard: shard, hb: hb} do
    Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

    {:ok, conn} = ShardExecutor.open(shard)
    {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
    {:ok, coordinator} = Shards.ensure(shard)

    assert is_integer(:sys.get_state(coordinator).acquire_gen),
           "fixture: the coordinator must be in HEARTBEAT mode, or the lapse path is unreachable"

    test_pid = self()

    # Hold check_lease open so the GET is provably in flight when we probe the mailbox.
    blocker = fn ->
      # Hands back the pid that is actually blocked — the TASK, post-fix, and the coordinator
      # itself pre-fix. Either way the release goes to the right process.
      send(test_pid, {:check_lease_started, self()})

      receive do
        :release -> :ok
      after
        10_000 -> :ok
      end
    end

    # The revalidation RENEWS the lock now (a write, Jepsen 2026-10-24 `RevalidateCasTest`); it
    # used to be a read-only `check_lease`, which this test originally held open. The invariant is
    # the same: the coordinator stays responsive while the lapse re-check is in flight.
    Env.put!(:faulty_renew_lease, blocker)

    # Bump the generation so the fence takes :revalidate (the branch that does the GET). A lapse at
    # the SAME generation would take :ok and never reach check_lease — AGENTS.md records that
    # exact fixture mistake.
    :sys.replace_state(hb, fn st ->
      Heartbeat.publish_status(%{st | generation: st.generation + 1, lapsed: true})
    end)

    send(coordinator, :revalidate_lapse)
    assert_receive {:check_lease_started, blocked_pid}, 2_000

    # THE ASSERTION: with the storage GET provably in flight, the coordinator still answers.
    # Pre-fix it is sitting inside Fence.check/2 and this exits with :timeout.
    state =
      try do
        :sys.get_state(coordinator, 1_000)
      catch
        :exit, reason ->
          send(blocked_pid, :release)

          flunk(
            "the coordinator mailbox is blocked while the lapse check_lease GET is in flight " <>
              "(#{inspect(reason)})"
          )
      end

    assert is_map(state)

    # Post-fix the blocked process is the task, not the coordinator — so this also proves they are
    # different processes, which is the whole point.
    refute blocked_pid == coordinator,
           "check_lease is running IN the coordinator process; it was not moved off-process"

    send(blocked_pid, :release)
    :ok = ShardExecutor.close(conn)
  end

  # Audit 2026-11-22 #4. The revalidation is a plain `Task.async`: a link does not carry a `:normal`
  # exit, so after an idle stop or a drain the task kept running its renew PUT and could land it over
  # the NEXT coordinator's lock. Every `terminate` clause now SETTLES it first (yield up to
  # `settle_yield_ms/0`, then kill), because killing a process does not recall a request already on
  # the wire. Two halves, both held at the storage call exactly as above:
  #   * a task that finishes inside the settle window finishes BEFORE the coordinator is gone (so its
  #     PUT cannot land after the release and a successor's acquire);
  #   * a task that never finishes is killed when the window ends (it cannot outlive the coordinator).
  # NOTE the hook blocks BEFORE the PUT, so this proves the ordering and the kill, not that an
  # already-sent request is recalled (nothing can).
  for {name, release_after_ms} <- [
        {"settles a revalidation that finishes in time", 150},
        {"kills one that never finishes", nil}
      ] do
    test "a coordinator that stops normally #{name}", %{shard: shard, hb: hb} do
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      Application.put_env(:fathom, :shard_idle_ms, 60_000)

      # settle_yield_ms = min(30_000, shutdown / 3) = 1 s here; the lapse settle gets a quarter of that.
      Env.put!(:shard_shutdown_ms, 3_000)

      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, coordinator} = Shards.ensure(shard)
      :ok = ShardExecutor.close(conn)
      :ok = Shards.flush(shard)

      assert is_integer(:sys.get_state(coordinator).acquire_gen),
             "fixture: the coordinator must be in HEARTBEAT mode, or the lapse path is unreachable"

      test_pid = self()

      Env.put!(:faulty_renew_lease, fn ->
        send(test_pid, {:renew_started, self()})

        receive do
          :release ->
            send(test_pid, :task_finished)
            :ok
        after
          15_000 -> :ok
        end
      end)

      :sys.replace_state(hb, fn st ->
        Heartbeat.publish_status(%{st | generation: st.generation + 1, lapsed: true})
      end)

      send(coordinator, :revalidate_lapse)
      assert_receive {:renew_started, task_pid}, 2_000
      refute task_pid == coordinator
      task_ref = Process.monitor(task_pid)
      coordinator_ref = Process.monitor(coordinator)

      if unquote(release_after_ms) do
        Process.send_after(task_pid, :release, unquote(release_after_ms))
      end

      capture_log(fn -> GenServer.stop(coordinator, :normal, 10_000) end)

      # Mailbox order is the proof: with the settle, the task's last act (`:task_finished`, sent from
      # inside the storage call) precedes the coordinator's exit; without it the coordinator is gone
      # first and the task only finishes later.
      first =
        receive do
          :task_finished -> :task_finished
          {:DOWN, ^coordinator_ref, :process, ^coordinator, _} -> :coordinator_down
        after
          5_000 -> :timeout
        end

      assert_receive {:DOWN, ^task_ref, :process, ^task_pid, _},
                     2_000,
                     "the lapse revalidation outlived its coordinator and can still write the lock"

      if unquote(release_after_ms) do
        assert first == :task_finished,
               "the coordinator exited before its in-flight revalidation settled (first: #{inspect(first)})"
      else
        assert first == :coordinator_down
        refute_received :task_finished
      end
    end
  end

  # Audit 2026-11-28 #5. A stop with streams still checked out settled the lapse revalidation BEFORE
  # publishing the write fence, so the streams kept committing for the whole settle wait (up to
  # `release_budget_ms/0`) into a shard whose verdict could still come back `:superseded` and
  # quarantine those acked writes. The fence must be up while the revalidation is still in flight.
  test "a stop with streams open fences writes BEFORE it waits on a lapse revalidation",
       %{shard: shard, hb: hb} do
    Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
    Application.put_env(:fathom, :shard_idle_ms, 60_000)

    # settle_yield_ms = 8 s here, so the lapse settle may wait 2 s: far longer than the probe below.
    Env.put!(:shard_shutdown_ms, 24_000)

    {:ok, conn} = ShardExecutor.open(shard)
    {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
    {:ok, coordinator} = Shards.ensure(shard)

    assert is_integer(:sys.get_state(coordinator).acquire_gen),
           "fixture: the coordinator must be in HEARTBEAT mode, or the lapse path is unreachable"

    test_pid = self()

    Env.put!(:faulty_renew_lease, fn ->
      send(test_pid, {:renew_started, self()})

      receive do
        :release -> :ok
      after
        10_000 -> :ok
      end
    end)

    :sys.replace_state(hb, fn st ->
      Heartbeat.publish_status(%{st | generation: st.generation + 1, lapsed: true})
    end)

    send(coordinator, :revalidate_lapse)
    assert_receive {:renew_started, task_pid}, 2_000
    refute WriteFence.fenced?(shard), "fixture: the fence was already up before the stop"

    # The connection is STILL OPEN, so this is the with_conns clause.
    stopper =
      Task.async(fn -> capture_log(fn -> GenServer.stop(coordinator, :normal, 15_000) end) end)

    fenced_in_time? = Await.eventually?(fn -> WriteFence.fenced?(shard) end, 700)

    # Held storage call still in flight: the fence came up without waiting on it.
    send(task_pid, :release)
    Task.await(stopper, 15_000)

    assert fenced_in_time?,
           "writes were still accepted while the stop waited on the lapse revalidation"
  end

  # The settled verdict has a reader: the release and drop-flush that follow. A revalidation that
  # comes back `:superseded` means a peer owns the shard, and a normal stop must then NOT release (on a
  # weak-conditional-delete store that release deletes the peer's lock). The ok case is the control: the
  # same stop, same hook, DOES release, so the refusal below is the verdict's doing and not a stop that
  # never reaches the release.
  for {name, verdict, released?} <- [
        {"an ok verdict still releases", :ok, true},
        {"a superseded verdict does not release", {:error, :superseded}, false}
      ] do
    test "a coordinator stopping normally: #{name}", %{shard: shard, hb: hb} do
      Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
      Application.put_env(:fathom, :shard_idle_ms, 60_000)
      Env.put!(:shard_shutdown_ms, 3_000)

      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, coordinator} = Shards.ensure(shard)
      :ok = ShardExecutor.close(conn)
      :ok = Shards.flush(shard)
      assert is_integer(:sys.get_state(coordinator).acquire_gen)

      test_pid = self()

      Env.put!(:faulty_renew_lease, fn ->
        send(test_pid, {:renew_started, self()})

        receive do
          :release -> :ok
        after
          15_000 -> :ok
        end
      end)

      if unquote(verdict) != :ok, do: Env.put!(:faulty_renew_lease_result, unquote(verdict))

      :sys.replace_state(hb, fn st ->
        Heartbeat.publish_status(%{st | generation: st.generation + 1, lapsed: true})
      end)

      send(coordinator, :revalidate_lapse)
      assert_receive {:renew_started, task_pid}, 2_000
      Process.send_after(task_pid, :release, 50)

      Env.put!(:faulty_before, {
        :release,
        fn
          ^shard -> send(test_pid, :released)
          _other -> :ok
        end
      })

      capture_log(fn -> GenServer.stop(coordinator, :normal, 10_000) end)

      if unquote(released?) do
        assert_received :released
      else
        refute_received :released,
                        "a coordinator whose revalidation came back superseded released a lock a peer owns"
      end
    end
  end

  # A FAILED LAPSE RE-CHECK IS RETRIED (Jepsen 2026-10-29, Tier 0 hard-3). The broadcast arms one
  # re-check per episode. When that one renew failed just after a partition healed, nothing retried
  # it on a clean shard, so `acquire_gen` stayed behind a VALID heartbeat for good, and every commit
  # read `:revalidate` and was refused `:ownership_unconfirmed` for the rest of the run (shard 4,
  # 601 refusals in 6 minutes, every node up). Invariant: while the heartbeat is valid and the
  # generation still differs, the coordinator keeps re-checking until one succeeds.
  test "a failed lapse revalidation is retried until ownership is reconfirmed", %{
    shard: shard,
    hb: hb
  } do
    Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
    # The setup's 50 ms idle-stop would end the coordinator mid-test; this one must stay open.
    Application.put_env(:fathom, :shard_idle_ms, 60_000)

    capture_log(fn ->
      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, coordinator} = Shards.ensure(shard)
      # Clean, as the stuck shard was: no flush fence will run to rescue it.
      :ok = Shards.flush(shard)

      assert is_integer(:sys.get_state(coordinator).acquire_gen),
             "fixture: the coordinator must be in HEARTBEAT mode"

      test_pid = self()
      Env.put!(:faulty_renew_lease, fn -> send(test_pid, :renew_attempt) end)
      Env.put!(:faulty_renew_lease_result, {:error, {:transient, :blip}})

      # A closed episode: the generation moved, and the heartbeat is VALID again (not lapsed).
      :sys.replace_state(hb, fn st ->
        Heartbeat.publish_status(%{st | generation: st.generation + 1, lapsed: false})
      end)

      assert Heartbeat.valid_for_write?(:sys.get_state(coordinator).acquire_gen) == :revalidate,
             "fixture: the heartbeat must read :revalidate (valid, generation moved)"

      send(coordinator, :revalidate_lapse)
      assert_receive :renew_attempt, 2_000

      # The blip is over. Pre-fix nothing ever asked again.
      Application.delete_env(:fathom, :faulty_renew_lease_result)
      assert_receive :renew_attempt, 5_000

      # The hook runs BEFORE the renew result, so the verdict may still be in flight; wait for it.
      Await.until(
        fn -> Heartbeat.valid_for_write?(:sys.get_state(coordinator).acquire_gen) == :ok end,
        "the coordinator never reconfirmed ownership after the blip",
        2_000
      )

      :ok = ShardExecutor.close(conn)
    end)
  end

  # Expert review #34: the Heartbeat moduledoc promised a lapse "broadcasts so
  # coordinators can revalidate proactively instead of waiting for their next flush" —
  # but nothing subscribed, so a superseded coordinator kept accepting writes it would
  # later discard for up to a full flush interval (unboundedly with the durability
  # flush disabled). The invariant: the lapse broadcast alone makes a stolen shard's
  # coordinator revalidate and self-fence, no flush needed.
  #
  # Un-`:flaky`ed (expert review 2026-11-07 #84). It was excluded for a 2000 ms `assert_receive`
  # that a starved runner could exceed, which left the invariant with no default-suite coverage
  # (neither CI nor `mix test` runs `:flaky`). The wait was never a race: pre-fix the coordinator
  # NEVER stops, so a 30 s bound discriminates exactly like 2 s and only costs time on failure. The
  # lapse revalidation's jitter is pinned to 1 ms so the scheduled check fires at once instead of
  # drawing from `Shard.lapse_spread_ms/1`. The thief arrives BEFORE the lapse, so the
  # revalidation can only find the lock stolen.
  #
  # Mutation proof (run when this was written): `apply_lapse_verdict(:superseded, state)` returning
  # `{:noreply, state}` makes this test time out in the default run.
  test "a lapse broadcast proactively self-fences a stolen shard without waiting for a flush",
       %{shard: shard, hb: hb} do
    Env.put!(:lapse_revalidate_jitter_ms, 1)

    capture_log(fn ->
      {:ok, conn} = ShardExecutor.open(shard)

      {:ok, coordinator} = Shards.ensure(shard)
      ref = Process.monitor(coordinator)

      # CLEAN on purpose: no write has been issued. A dirty stolen shard also self-fences at its
      # next durability flush (`:fence_superseded`, ~5 s), which stops it with the same reason and
      # made an earlier version of this test pass with the lapse verdict mutated to a no-op.
      pre = :sys.get_state(coordinator)
      refute pre.counter_gen != Fathom.Shard.WriteCounter.generation()
      assert Fathom.Shard.WriteCounter.count(shard) <= pre.flushed_through

      # Heartbeat mode took: the coordinator recorded the acquire generation the lapse will move.
      assert Heartbeat.running?()
      assert is_integer(:sys.get_state(coordinator).acquire_gen)

      # A thief takes the lock during the lapse.
      put_raw_lock(shard, "thief@node", 999, now_ms() + 60_000)

      # Force the lapse: the renew tick bumps the generation and broadcasts.
      :sys.replace_state(hb, fn s ->
        %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
      end)

      send(hb, :renew)
      _ = :sys.get_state(hb)

      # The broadcast alone must fence the coordinator — the connection stays open,
      # no idle flush runs. Pre-fix nothing subscribed and the coordinator never stopped.
      assert_receive {:DOWN, ^ref, :process, ^coordinator, {:shutdown, :lease_lost}}, 30_000

      :ok = ShardExecutor.close(conn)
    end)
  end

  # Finding #5: the fence baseline (acquire_gen) must be sampled BEFORE acquire_lease. Force a
  # heartbeat lapse+recover DURING acquire (the VM-pause window the bug rides): if the baseline
  # is captured after acquire it records the post-lapse generation, so the later flush trusts
  # the heartbeat and clobbers a thief; captured before acquire, the lapse trips :revalidate and
  # the coordinator self-fences. (Unlike the test above, this forces the lapse during open, not
  # after — so it fails pre-fix.)
  test "a lapse during open leaves the baseline stale so the flush self-fences", %{
    shard: shard,
    hb: hb
  } do
    Env.put!(:shard_storage, Fathom.Test.FaultyStorage)

    lapse = fn ->
      :sys.replace_state(hb, fn s ->
        %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
      end)

      send(hb, :renew)
      _ = :sys.get_state(hb)
      :ok
    end

    Env.put!(:faulty_before, {:acquire, lapse})

    # Hold the PROACTIVE lapse revalidation (expert review 2026-10-10 #12) past the flush. Its
    # jitter scales with the number of open shards (`Shard.lapse_spread_ms/1`), so with this test's
    # one shard it fires within milliseconds, confirms the lock is still ours (the thief has not
    # arrived yet), and correctly re-baselines `acquire_gen` to the post-lapse generation. The thief
    # put below then lands with no further lapse, which production cannot produce (a steal needs a
    # lapse), so the flush trusts the heartbeat and writes the object. That made this test fail
    # every time it ran alone and whenever few shards were open (CI, 2026-10-13, both OTPs), and
    # pass in a busy suite where the jitter was longer. Pinning the jitter keeps the scenario this
    # test is about: the lazy flush-path fence with a stale baseline.
    Env.put!(:lapse_revalidate_jitter_ms, 60_000)

    capture_log(fn ->
      {:ok, conn} = ShardExecutor.open(shard)
      # Only wanted the lapse during the open's acquire_lease.
      Application.delete_env(:fathom, :faulty_before)

      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('alice')"))

      {:ok, coordinator} = Shards.ensure(shard)
      ref = Process.monitor(coordinator)

      # A thief takes the lock (possible only because our heartbeat lapsed during open).
      put_raw_lock(shard, "thief@node", 999, now_ms() + 60_000)

      :ok = ShardExecutor.close(conn)
      # The jitter is pinned to 60 s above, so the proactive revalidation (#12, which delivers a
      # lapse that landed before the open's subscription) cannot fire: the only terminal path is
      # the close-time flush fence, which stops `:normal` without writing. Observed `:normal` in
      # every run (2026-11-07); an exact match, so a `{:shutdown, :lease_lost}` here would mean the
      # pin stopped holding rather than being silently accepted.
      assert_receive {:DOWN, ^ref, :process, ^coordinator, reason}, 30_000
      assert reason == :normal, "exit reason: #{inspect(reason)}"
    end)

    refute File.exists?(remote_db(shard)),
           "a lapse during open must leave the acquire baseline stale so the flush self-fences"
  end

  # Expert review 2026-07-19 #3: a node reachable by clients but cut from object storage keeps its
  # coordinators alive — the heartbeat goes stale and durability flushes skip, but NOTHING on the
  # write path consulted that, so the coordinator kept ACKing writes that are quarantined on
  # partition-heal (loss window = the partition duration, not the flush interval the RPO contract
  # advertises). The coordinator now publishes a write-fence once its heartbeat has been not-valid
  # for margin + steal_margin ("provably stealable" — #13 corrected this from ttl + steal_margin,
  # which double-counted the margin; the describe block at the bottom pins the value); ShardExecutor refuses writes with 503
  # FILO_STALE_LEASE while READS still serve from the local copy, and a reconfirmed fence lifts it.
  test "a provably-stealable node fences writes (reads continue) and lifts it on recovery (#3)",
       %{shard: shard, hb: hb} do
    Env.put!(:fence_writes_when_stealable, true)

    test_pid = self()
    handler = "writefence-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      handler,
      [[:fathom, :shard, :write_fenced], [:fathom, :shard, :write_unfenced]],
      fn [_, _, event], _m, meta, _ -> send(test_pid, {event, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    capture_log(fn ->
      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('a')"))

      {:ok, coordinator} = Shards.ensure(shard)

      # Force the node heartbeat NOT comfortably valid (expired deadline, no renew) — the
      # cut-from-storage symptom the flush fence reads — and preset the coordinator's not-valid
      # clock an hour back so the very next fence verdict is already past ttl + steal_margin.
      :sys.replace_state(hb, fn s ->
        forged = %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
        Heartbeat.publish_status(forged)
        forged
      end)

      :sys.replace_state(coordinator, fn s ->
        %{s | not_valid_since: System.monotonic_time(:millisecond) - 3_600_000}
      end)

      # Drive the periodic durability flush: its fence returns not-valid → the coordinator fences.
      send(coordinator, :durability_flush)
      assert_receive {:write_fenced, %{shard_id: ^shard}}, 2_000
      assert WriteFence.fenced?(shard)

      # A WRITE is refused with a retryable 503; a READ still serves from the local copy.
      assert {:error, %{code: "FILO_STALE_LEASE", status: 503}} =
               ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('b')"))

      assert {:ok, %{rows: [["a"]]}} = ShardExecutor.execute(conn, stmt("SELECT v FROM kv"))

      # THE TWO BYPASSES (expert review 2026-08-26 #1), both verified by execution in the audit.
      #
      # The assertion above uses a plain INSERT, so it could not see either. `write?` was
      # `dml?(sql) or ddl?(sql)`, both leading-keyword tests, and the fence has NO engine backstop
      # — a fenced shard's handle is perfectly writable, so the predicate IS the enforcement.
      #
      # 1. A CTE-prefixed write. `lead(sql, 7)` is "with sr", matching no @dml_prefixes and no
      #    @ddl_leads, so the fence was never consulted and the write was ACKed on a node that had
      #    provably lost its lease — un-flushable, quarantined on partition-heal.
      assert {:error, %{code: "FILO_STALE_LEASE", status: 503}} =
               ShardExecutor.execute(
                 conn,
                 stmt("WITH src(v) AS (VALUES ('cte')) INSERT INTO kv SELECT v FROM src")
               ),
             "a CTE-prefixed INSERT slipped past the write fence"

      # 2. executescript(). `execute_sequence/2` never referenced WriteFence at all, while already
      #    presuming a script writes (it bumps WriteCounter unconditionally).
      assert {:error, %{code: "FILO_STALE_LEASE", status: 503}} =
               ShardExecutor.execute_sequence(conn, "INSERT INTO kv VALUES ('script');"),
             "a sequence/executescript request slipped past the write fence"

      # Neither write landed.
      assert {:ok, %{rows: [["a"]]}} = ShardExecutor.execute(conn, stmt("SELECT v FROM kv"))

      # TRANSACTION CONTROL MUST PASS THE FENCE (expert review 2026-09-05 follow-up). ROLLBACK and
      # SAVEPOINT ack no tenant write, so the fence must let them through — otherwise a fenced client
      # cannot cleanly abort/checkpoint its transaction and abandons the connection instead. Pre-fix
      # `write_candidate?/1` read `lead(sql, 7)`, and `String.starts_with?/2` on a 7-char head can
      # never match 8-char "rollback" or 9-char "savepoint", so BOTH were 503'd here. SAVEPOINT
      # begins an implicit transaction; the ROLLBACK closes it, so no transaction is left open for
      # the recovery section below.
      assert {:ok, _} = ShardExecutor.execute(conn, stmt("SAVEPOINT sp1")),
             "SAVEPOINT was refused by the write fence (misclassified as a write)"

      assert {:ok, _} = ShardExecutor.execute(conn, stmt("ROLLBACK")),
             "ROLLBACK was refused by the write fence (misclassified as a write)"

      # Recovery: the heartbeat is comfortably valid again → a revalidate reconfirms ownership and
      # lifts the fence.
      #
      # SYNCED ON `:write_unfenced`, not on `:sys.get_state`. This comment used to read
      # "revalidate_lapse runs the fence synchronously in the coordinator, so a :sys.get_state
      # after it is a clean sync point" — true when written, and no longer: expert review
      # 2026-08-26 #13a moved that check into a monitored task, because running a real
      # `check_lease` GET inline blocked the coordinator's mailbox and the lapse broadcast reaches
      # EVERY open coordinator at once. The behaviour under test is unchanged; only the sync point
      # was an implementation detail. The telemetry event is the observable, so this no longer
      # depends on where the check runs.
      :sys.replace_state(hb, fn s ->
        forged = %{s | mono_deadline_ms: System.monotonic_time(:millisecond) + 60_000}
        Heartbeat.publish_status(forged)
        forged
      end)

      send(coordinator, :revalidate_lapse)
      assert_receive {:write_unfenced, %{shard_id: ^shard}}, 2_000
      assert :sys.get_state(coordinator).not_valid_since == nil
      refute WriteFence.fenced?(shard)

      # And a write is accepted again.
      assert {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('c')"))

      # THE GUARD ON THE FIX ITSELF. `write_candidate?/1` is deliberately separate from `dml?/1`
      # because widening `dml?/1` to include "with" would make a read-only CTE report the inherited
      # sqlite3_changes() as affected_row_count — re-opening 2026-07-14 #42 from the other side.
      # Unfenced, a read-only CTE must still classify as a READ.
      assert {:ok, %{affected_row_count: 0}} =
               ShardExecutor.execute(
                 conn,
                 stmt("WITH src(v) AS (VALUES ('x')) SELECT v FROM src")
               ),
             "a read-only CTE is reporting a non-zero affected_row_count — dml?/1 was widened " <>
               "instead of adding a separate fence predicate"

      :ok = ShardExecutor.close(conn)
    end)
  end

  # #6 — the fence must not outlive the coordinator that published it.
  #
  # WriteFence rows are node-global ETS, and every WriteFence.forget/1 call site is inside
  # Fathom.Shard.terminate/2 — which is NOT guaranteed to run. The terminate clause that would run
  # for a fenced shard does a fence + checkpoint + full-object PUT against the object store, and
  # that state is reached precisely when the object store is unreachable: the case most likely to
  # blow the :shard_shutdown_ms budget and be brutally killed. The row then survived, and no
  # successor could clear it either — fresh coordinator state starts `not_valid_since: nil`, and
  # clear_write_fence/1 short-circuits on exactly that. The tenant read fine and every write 503'd
  # forever, across coordinator restarts and across the partition healing.
  #
  # The test above cannot see this: it fences and unfences within ONE coordinator's lifetime. This
  # one kills the coordinator while fenced (`restart: :temporary`, so nothing revives it), asserts
  # the row genuinely survived — otherwise the rest measures nothing — and then proves a fresh
  # coordinator lifts it. Fails against unfixed lib/ at the final write.
  test "a write fence left behind by a killed coordinator is lifted by the next open (#6)",
       %{shard: shard, hb: hb} do
    Env.put!(:fence_writes_when_stealable, true)

    # The fence is published from the flush verdict, which arrives from an off-process Task — so
    # :sys.get_state on the coordinator is NOT a sync point for it (the first draft used one and
    # the precondition assert below caught it). Wait on the telemetry event, as the #3 test does.
    test_pid = self()
    handler = "writefence-kill-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:fathom, :shard, :write_fenced],
      fn _e, _m, meta, _ -> send(test_pid, {:write_fenced, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    capture_log(fn ->
      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('a')"))
      {:ok, coordinator} = Shards.ensure(shard)

      # Same forging as the test above: heartbeat not comfortably valid, not-valid clock preset an
      # hour back, so the next fence verdict is already past margin + steal_margin.
      :sys.replace_state(hb, fn s ->
        forged = %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
        Heartbeat.publish_status(forged)
        forged
      end)

      :sys.replace_state(coordinator, fn s ->
        %{s | not_valid_since: System.monotonic_time(:millisecond) - 3_600_000}
      end)

      send(coordinator, :durability_flush)
      assert_receive {:write_fenced, %{shard_id: ^shard}}, 2_000
      assert WriteFence.fenced?(shard), "the fixture never published a write fence"

      # Brutal kill: terminate/2 does NOT run, so WriteFence.forget/1 never fires.
      ref = Process.monitor(coordinator)
      Process.exit(coordinator, :kill)
      assert_receive {:DOWN, ^ref, :process, ^coordinator, :killed}, 2_000

      # THE PRECONDITION. If the row did not survive the kill, everything below is vacuous.
      assert WriteFence.fenced?(shard),
             "the fixture did not reproduce a leaked fence — the row was cleared by the kill"

      # The partition heals: the heartbeat is comfortably valid again.
      :sys.replace_state(hb, fn s ->
        forged = %{s | mono_deadline_ms: System.monotonic_time(:millisecond) + 60_000}
        Heartbeat.publish_status(forged)
        forged
      end)

      # A fresh coordinator opens the shard. It holds a valid lease, so it is not stealable and
      # must lift the stale fence.
      {:ok, conn2} = ShardExecutor.open(shard)
      {:ok, _} = Shards.ensure(shard)

      refute WriteFence.fenced?(shard),
             "a successor coordinator holding a valid lease left the stale write fence in place"

      assert {:ok, _} = ShardExecutor.execute(conn2, stmt("INSERT INTO kv VALUES ('b')")),
             "writes are still fenced after the shard was re-opened by a healthy coordinator"

      :ok = ShardExecutor.close(conn2)
    end)
  end

  # #28 — the margin covers the START of a write whose duration it does not know.
  #
  # Fence.check runs ONCE, before quick_check + VACUUM INTO + the PUT. `valid_for_write?`'s
  # margin is a hardcoded ttl/3 (10s at the default TTL) and is not derived from that work.
  # Measured against Storage.Local with no network, the flush is dead linear at ~3.8 ms/MB
  # (1.4 MB → 8.9 ms; 284 MB → 1,070 ms), so the LOCAL half alone reaches the margin around
  # 2.6 GB — under the 4 GiB per-shard cap. So the coordinator re-checks immediately before the
  # PUT, and the margin then only has to cover the upload.
  #
  # This is a LOSS bias, not a clobber: the conditional PUT's etag is what actually prevents a
  # double-write. Shards whose flush outruns the margin self-fence and quarantine an interval of
  # acked writes; small ones never do.
  describe "#28 — ownership is re-checked between the snapshot and the PUT" do
    test "a heartbeat that lapses DURING the snapshot aborts before uploading",
         %{shard: shard, hb: hb} do
      # The window this fix exists for is AFTER Fence.check passed and BEFORE the PUT. Forging
      # the heartbeat before driving the flush does not test it — Fence.check catches that case
      # already, and such a test passes against the unfixed code (it did).
      #
      # So widen the window with SIZE, which is the same lever that makes the finding real: a
      # keystone big enough that quick_check + VACUUM INTO take ~100ms, then invalidate the
      # heartbeat partway through. Process.sleep here is STAGING a race, not synchronising on
      # one — there is no event to wait for between the snapshot and the PUT, which is precisely
      # why the exposure existed.
      capture_log(fn ->
        {:ok, pid, ref, path} = Shards.checkout(shard)
        {:ok, _} = Fathom.Keystone.build!(path, rows: 50_000)
        :ok = Fathom.Shard.stamp_local_provenance(shard)
        Fathom.Shard.checkin(pid, ref)

        {:ok, conn} = ShardExecutor.open(shard)
        {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
        {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('a')"))

        # One clean flush first, so there is a stored object whose etag we can watch.
        :ok = Fathom.Shards.flush(shard)
        {:ok, before_etag} = Fathom.Shard.Storage.object_etag(shard)

        {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('b')"))

        # Fence.check passes (heartbeat healthy), then the snapshot runs for ~100ms; this lands
        # inside it.
        test_hb = hb

        spawn(fn ->
          Process.sleep(25)

          :sys.replace_state(test_hb, fn s ->
            forged = %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
            Heartbeat.publish_status(forged)
            forged
          end)
        end)

        _ = Fathom.Shards.flush(shard)

        assert {:ok, ^before_etag} = Fathom.Shard.Storage.object_etag(shard),
               "the shard uploaded after its liveness went unconfirmed mid-snapshot — the " <>
                 "margin only covered the START of a write it does not know the length of"

        :ok = ShardExecutor.close(conn)
      end)
    end

    test "recheck_before_put is skipped in legacy mode, where it would cost a PUT" do
      # In legacy mode (acquire_gen nil) the equivalent check is a renew PUT — a store round trip
      # per flush. Paying network to shorten a network-bound window is the wrong trade, so the
      # re-check is heartbeat-mode only. Pinned because "just check everywhere" is the obvious
      # simplification and it is wrong.
      #
      # config/test.exs runs heartbeat_server: false, so a coordinator opened WITHOUT the
      # heartbeat above is genuinely in legacy mode — no forcing needed (AGENTS.md).
      id = "legacy_recheck_#{System.unique_integer([:positive])}"

      # This test RACED the file-wide `shard_idle_ms: 50` and failed in CI on 2026-08-14 (run
      # 31770…, OTP 29, seed 80394) with `{:error, :coordinator_stopped}` from the flush below:
      # `ShardExecutor.close/1` checks the connection in, and 50 ms later the coordinator
      # idle-stops on its own — so on a contended runner it was gone before `Shards.flush/1`
      # resolved it. The 50 ms exists for the tests in this file that exercise the IDLE flush path;
      # this one is about the legacy-mode flush and does not care when idle fires. Pin it long
      # enough that only the explicit flush can happen, and restore for the rest of the file.
      Env.put!(:shard_idle_ms, 600_000)

      on_exit(fn ->
        Shards.drain(id, 5_000)

        for s <- ["", "-wal", "-shm", ".etag", ".lock"],
            do: File.rm(Path.join(Fathom.Shard.data_dir(), "#{id}.db#{s}"))
      end)

      capture_log(fn ->
        {:ok, conn} = ShardExecutor.open(id)
        {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
        {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('x')"))
        :ok = ShardExecutor.close(conn)

        # A legacy-mode flush must still succeed end to end.
        assert :ok = Fathom.Shards.flush(id)
        assert {:ok, etag} = Fathom.Shard.Storage.object_etag(id)
        assert is_binary(etag), "the legacy-mode flush did not produce a stored object"
      end)
    end
  end

  # WHEN the fence trips, not just that it does (expert review 2026-08-01 #30 item 5).
  #
  # The test above presets `not_valid_since` an HOUR back, so it fires under any plausible
  # threshold — #13's bug (waiting `ttl + steal_margin` from a clock that already started early)
  # passed it unchanged. #13's whole content is the threshold value, so it needs an assertion
  # that can tell the two apart.
  #
  # At the defaults that is: margin = ttl/3 = 10s, steal_margin = 5s.
  #   correct  margin + steal = 15s
  #   #13 bug  ttl    + steal = 35s
  # An age of 20s sits between them: fenced under the fix, NOT fenced under the bug.
  describe "#13 — the write fence trips at margin + steal_margin, not ttl + steal_margin" do
    test "the threshold is strictly tighter than the pre-#13 one" do
      # Pure, and the cheapest statement of the bug: the clock that feeds this already started
      # early by exactly `margin`, so adding a full `ttl` double-counts it.
      # margin is ttl/3 by construction (heartbeat.ex:219), so ttl is 3 * margin — derived rather
      # than hardcoded, so this keeps meaning the same thing if the ratio is ever retuned.
      margin = Heartbeat.margin_ms()
      correct = margin + Fathom.Shard.Storage.steal_margin_ms()
      pre_13 = margin * 3 + Fathom.Shard.Storage.steal_margin_ms()

      assert correct < pre_13,
             "the fence would publish after a peer may already have stolen the shard"
    end

    test "an age between the two thresholds fences", %{shard: shard, hb: hb} do
      assert_fence_at(shard, hb, 20_000, :fenced)
    end

    test "an age below the correct threshold does NOT fence", %{shard: shard, hb: hb} do
      # The other side of the boundary — without this, "fence immediately, always" would pass.
      assert_fence_at(shard, hb, 5_000, :not_fenced)
    end
  end

  # Open a shard, force the heartbeat not-valid, backdate `not_valid_since` by `age_ms`, run one
  # fence verdict, and report whether the write-fence published.
  #
  # The verdict is ASYNC: `:durability_flush` spawns the flush task, and `note_not_valid/1` runs
  # when its `:fence_skip` result comes back through `handle_info({ref, result}, %{flush_task:
  # ...})`. So a `:sys.get_state` right after the send syncs only the spawn, not the decision —
  # the telemetry event is the real signal, which is why the test above uses it too.
  defp assert_fence_at(shard, hb, age_ms, expected) do
    Env.put!(:fence_writes_when_stealable, true)

    test_pid = self()
    handler = "fencetiming-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:fathom, :shard, :write_fenced],
      fn _e, _m, meta, _ -> send(test_pid, {:write_fenced, meta}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    capture_log(fn ->
      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
      {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('a')"))
      {:ok, coordinator} = Shards.ensure(shard)

      :sys.replace_state(hb, fn s ->
        forged = %{s | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000}
        Heartbeat.publish_status(forged)
        forged
      end)

      :sys.replace_state(coordinator, fn s ->
        %{s | not_valid_since: System.monotonic_time(:millisecond) - age_ms}
      end)

      send(coordinator, :durability_flush)

      case expected do
        :fenced ->
          assert_receive {:write_fenced, %{shard_id: ^shard}}, 2_000
          assert WriteFence.fenced?(shard)

        :not_fenced ->
          refute_receive {:write_fenced, %{shard_id: ^shard}}, 1_000

          refute WriteFence.fenced?(shard),
                 "fenced #{age_ms}ms in, before the shard is provably stealable — writes are " <>
                   "being refused while this node is still the legitimate owner"
      end

      :ok = ShardExecutor.close(conn)
    end)
  end

  defp hb_file,
    do: Path.join([Fathom.Shard.Storage.Local.dir(), "heartbeats", to_string(node())])

  # Expert review 2026-08-26 #40 — THE LAPSE PATH WAS NEVER EXERCISED THROUGH PUBSUB.
  #
  # `shard.ex` calls `subscribe_lapse/0` only when `acquire_gen != nil` (heartbeat mode), and
  # `config/test.exs` sets `heartbeat_server: false` — so in the default suite coordinators open in
  # LEGACY mode and never subscribe at all. Every existing lapse test hand-delivers the message
  # with `send(coordinator, {:heartbeat_lapsed, gen})`. Three links had zero coverage: that a
  # heartbeat-mode coordinator subscribes, that the broadcast reaches it, and that coalescing works
  # under a real broadcast to N coordinators rather than two hand-sends to one.
  #
  # Both `subscribe_lapse/0` and `broadcast_lapse/1` swallow every failure, so a PubSub
  # misconfiguration was silent BY CONSTRUCTION — proactive revalidation would simply stop, a
  # superseded coordinator would keep ACKing writes until its next flush (the defect review #34
  # exists to fix), and the suite would stay green. This is AGENTS.md Testing item 3's "the
  # environment already has the property" trap, against that exact config line.
  #
  # #13a and #13b in this same run changed this path; without these tests there was no harness that
  # exercised it end to end.
  describe "the lapse broadcast really reaches coordinators (#40)" do
    setup do
      # Pin the jitter so the scheduled revalidation does NOT fire during the assertion. #13b made
      # the spread population-derived, which at test scale is a few milliseconds — so
      # `lapse_revalidate_pending` would race from `true` to a `%Task{}` to `false` before it could
      # be observed. This is the operator override existing for exactly this reason.
      Env.put!(:lapse_revalidate_jitter_ms, 60_000)

      :ok
    end

    test "a REAL broadcast reaches every heartbeat-mode coordinator", %{shard: shard, hb: hb} do
      other = "#{shard}_b"
      on_exit(fn -> Shards.drain(other, 5_000) end)

      {:ok, c1} = ShardExecutor.open(shard)
      {:ok, c2} = ShardExecutor.open(other)
      {:ok, coord1} = Shards.ensure(shard)
      {:ok, coord2} = Shards.ensure(other)

      # ASSERT THE MODE ACTUALLY TOOK (AGENTS.md's two-mode rule). Without this the test could run
      # entirely in legacy mode and prove nothing, which is the whole shape of #40.
      for coord <- [coord1, coord2] do
        assert is_integer(:sys.get_state(coord).acquire_gen),
               "coordinator is in LEGACY mode, so it never subscribed — this test would pass " <>
                 "without exercising the subscription at all"
      end

      gen = :sys.get_state(hb).generation

      # The REAL broadcast, not a hand-delivered send/2. This is the link that had no coverage.
      :ok =
        Phoenix.PubSub.broadcast(
          Fathom.PubSub,
          Heartbeat.topic(),
          {:heartbeat_lapsed, gen + 1}
        )

      for {coord, id} <- [{coord1, shard}, {coord2, other}] do
        assert :sys.get_state(coord).lapse_revalidate_pending,
               "#{id}'s coordinator did not arm a revalidation from a real PubSub broadcast — " <>
                 "the subscription is not working, and both subscribe_lapse/0 and " <>
                 "broadcast_lapse/1 swallow failures, so nothing else would have told us"
      end

      :ok = ShardExecutor.close(c1)
      :ok = ShardExecutor.close(c2)
    end

    test "a repeat broadcast COALESCES onto the pending revalidation", %{shard: shard, hb: hb} do
      {:ok, conn} = ShardExecutor.open(shard)
      {:ok, coord} = Shards.ensure(shard)
      assert is_integer(:sys.get_state(coord).acquire_gen)

      gen = :sys.get_state(hb).generation

      for _ <- 1..5 do
        :ok =
          Phoenix.PubSub.broadcast(Fathom.PubSub, Heartbeat.topic(), {:heartbeat_lapsed, gen + 1})
      end

      _ = :sys.get_state(coord)

      # Five broadcasts, one armed revalidation — the coalescing round-2 #26 added, now exercised
      # under a real broadcast instead of two hand-sends.
      assert :sys.get_state(coord).lapse_revalidate_pending

      :ok = ShardExecutor.close(conn)
    end

    test "a LEGACY-mode coordinator does not subscribe", %{shard: shard} do
      # The other half of the two-mode rule. Legacy coordinators renew per shard and use the renew
      # fence; subscribing them would arm a revalidation path their mode does not use.
      stop_supervised!(Fathom.Shard.Heartbeat)

      legacy = "#{shard}_legacy"
      on_exit(fn -> Shards.drain(legacy, 5_000) end)

      {:ok, conn} = ShardExecutor.open(legacy)
      {:ok, coord} = Shards.ensure(legacy)

      assert :sys.get_state(coord).acquire_gen == nil,
             "fixture: the coordinator is not in legacy mode, so this asserts nothing"

      :ok = Phoenix.PubSub.broadcast(Fathom.PubSub, Heartbeat.topic(), {:heartbeat_lapsed, 999})
      _ = :sys.get_state(coord)

      refute :sys.get_state(coord).lapse_revalidate_pending,
             "a legacy-mode coordinator armed a lapse revalidation; it does not use that path"

      :ok = ShardExecutor.close(conn)
    end
  end
end
