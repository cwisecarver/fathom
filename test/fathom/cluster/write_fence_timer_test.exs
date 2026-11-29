defmodule Fathom.Cluster.WriteFenceTimerTest do
  @moduledoc """
  The write circuit-breaker arms at `stealable_after_ms` after the FIRST `:not_valid`, not on a
  later flush tick (expert review 2026-10-12 #9).

  ## The defect

  `note_not_valid/1` starts the clock on the first `:skip` but publishes `WriteFence.fence/1` only
  when it is CALLED again past `stealable_after_ms` — and it is called only from a flush fence or a
  lapse verdict. With a 30 s flush interval the fence armed up to ~60 s after the first `:not_valid`
  against a stealable-after of ~15 s, so a replication-off node kept acking writes after a peer was
  entitled to steal the shard, and quarantined them on heal.

  ## What is pinned

    * with NO further flush tick (the interval is set far out), the fence publishes on its own at
      ~`stealable_after_ms` — both liveness modes, mode asserted;
    * the timer re-checks first: a heartbeat that recovered before it fires closes the episode
      instead of fencing a healthy shard (a fence on a clean shard would never be lifted — no flush
      runs and no write can make one).
  """
  use Fathom.ClusterShardCase, async: false

  alias Fathom.Shard.{Heartbeat, WriteFence}
  alias Fathom.Test.Await
  alias Fathom.Test.Env
  alias Fathom.Test.LivenessMode

  @modes [:legacy, :heartbeat]

  setup %{shard: shard} do
    for {k, v} <- [
          fence_writes_when_stealable: true,
          steal_margin_ms: 50,
          shard_flush_interval_ms: 600_000,
          shard_idle_ms: 600_000,
          # The double, for its `:renew` fault (the legacy route to `:skip`).
          shard_storage: Fathom.Test.FaultyStorage
        ] do
      Env.put!(k, v)
    end

    on_exit(fn ->
      WriteFence.forget(shard)
      Shards.drain(shard, 2_000)
    end)

    test_pid = self()
    handler = "fence-timer-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:fathom, :shard, :write_fenced],
      fn _e, _m, %{shard_id: id}, _ -> if id == shard, do: send(test_pid, :write_fenced) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
    :ok
  end

  # Legacy: a short lease TTL makes `Heartbeat.margin_ms/0`'s heartbeat-down fallback small, and a
  # failing renew is what turns the flush fence into `:skip`.
  defp enter_mode!(:legacy) do
    LivenessMode.set!(:legacy)
    Env.put!(:shard_lease_ttl_ms, 1_500)

    nil
  end

  defp enter_mode!(:heartbeat) do
    LivenessMode.set!(:heartbeat)
    Process.whereis(Heartbeat)
  end

  # Make the next flush fence answer `:skip`, the cut-from-storage symptom.
  defp go_not_valid!(:legacy, _hb), do: Env.put!(:storage_fault, :renew)

  defp go_not_valid!(:heartbeat, hb) do
    # Same generation, expired deadline: `valid_for_write?/1` answers `:not_valid` (a different
    # generation would route to `:revalidate`). A small margin keeps stealable-after short.
    :sys.replace_state(hb, fn s ->
      Heartbeat.publish_status(%{
        s
        | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000,
          margin_ms: 50
      })
    end)
  end

  # Deliver exactly ONE fence verdict: re-send the flush tick only until the not-valid clock starts
  # (a tick that lands while a legacy renew task is in flight is deferred, not run), then stop — so
  # nothing but the timer under test can fence afterwards.
  defp first_not_valid!(coordinator) do
    Await.until(
      fn ->
        send(coordinator, :durability_flush)
        Process.sleep(20)
        is_integer(:sys.get_state(coordinator).not_valid_since)
      end,
      "the fixture never produced a :not_valid fence verdict",
      3_000
    )
  end

  defp open_dirty!(shard) do
    {:ok, conn} = ShardExecutor.open(shard)
    {:ok, _} = ShardExecutor.execute(conn, stmt("CREATE TABLE kv (v TEXT)"))
    {:ok, _} = ShardExecutor.execute(conn, stmt("INSERT INTO kv VALUES ('a')"))
    {:ok, coordinator} = Shards.ensure(shard)
    {conn, coordinator}
  end

  for mode <- @modes do
    test "#{mode} mode: the fence arms at stealable-after with no later flush tick", %{
      shard: shard
    } do
      hb = enter_mode!(unquote(mode))

      capture_log(fn ->
        {conn, coordinator} = open_dirty!(shard)
        LivenessMode.assert!(coordinator, unquote(mode))

        go_not_valid!(unquote(mode), hb)
        # ONE fence verdict: the first `:not_valid` observation. Nothing else will call it — the
        # flush interval is ten minutes out.
        first_not_valid!(coordinator)

        assert_receive :write_fenced,
                       3_000,
                       "the write fence waited for a later flush tick instead of arming at stealable-after"

        assert WriteFence.fenced?(shard)
        ShardExecutor.close(conn)
      end)
    end
  end

  test "heartbeat mode: a heartbeat that recovered before the timer closes the episode", %{
    shard: shard
  } do
    hb = enter_mode!(:heartbeat)

    # The episode is anchored at `deadline - margin` (audit 2026-11-22 #6), so the deadline has to be
    # barely past for there to be any timer left to recover before: a deadline 100 ms ago with a 50 ms
    # margin and a 1.5 s steal margin leaves ~1.4 s, independent of how slow the runner's first fence
    # verdict is (the previous fixture left ~0.5 s and would have become a CI flake).
    Env.put!(:steal_margin_ms, 1_500)

    capture_log(fn ->
      {conn, coordinator} = open_dirty!(shard)
      LivenessMode.assert!(coordinator, :heartbeat)

      :sys.replace_state(hb, fn st ->
        Heartbeat.publish_status(%{
          st
          | mono_deadline_ms: System.monotonic_time(:millisecond) - 100,
            margin_ms: 50
        })
      end)

      first_not_valid!(coordinator)

      # Recovered at the SAME generation (no lapse broadcast will come to clear it).
      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | mono_deadline_ms: System.monotonic_time(:millisecond) + 60_000,
            margin_ms: 50
        })
      end)

      refute_receive :write_fenced, 1_800
      refute WriteFence.fenced?(shard)
      assert :sys.get_state(coordinator).not_valid_since == nil
      ShardExecutor.close(conn)
    end)
  end

  # expert review 2026-10-12 #24: the timer above is anchored at the first OBSERVATION of
  # `:not_valid`, and on a shard that is not flushing that observation was the lapse revalidation's
  # verdict — which waits out a jitter of up to `Heartbeat.margin_ms()` first. The broadcast itself
  # must start the clock. Here the jitter is ten minutes and the flush interval is ten minutes, and
  # the shard is CLEAN (nothing would ever flush it): pre-fix nothing armed the fence at all.
  test "heartbeat mode: a lapse broadcast alone arms the fence, with no flush tick and no revalidation",
       %{shard: shard} do
    hb = enter_mode!(:heartbeat)
    Env.put!(:lapse_revalidate_jitter_ms, 600_000)

    capture_log(fn ->
      {:ok, coordinator} = Shards.ensure(shard)
      LivenessMode.assert!(coordinator, :heartbeat)
      refute Fathom.Shard.dirty?(coordinator)
      gen = :sys.get_state(coordinator).acquire_gen

      # A REAL lapse, as `mark_lapse/1` leaves it: generation bumped, deadline past.
      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | generation: gen + 1,
            mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000,
            margin_ms: 50
        })
      end)

      send(coordinator, {:heartbeat_lapsed, gen + 1})

      assert_receive :write_fenced,
                     3_000,
                     "the fence waited for the jittered revalidation instead of arming from the lapse"

      assert WriteFence.fenced?(shard)

      assert :sys.get_state(coordinator).lapse_revalidate_pending == true,
             "the fixture must not have run the (ten-minute-jittered) revalidation"
    end)
  end

  # Audit 2026-11-22 #6 (Fable decision). The episode started at the instant the lapse was OBSERVED,
  # which on a clean shard is the heartbeat's edge-detection at or after `deadline`, but
  # `valid_for_write?/1` has said `:not_valid` since `deadline - margin`. The breaker's formula
  # (`margin + steal_margin - skew`) assumes it starts counting at `deadline - margin`, so it armed
  # `margin` late: a peer may steal at `deadline + steal_margin`, the fence published at
  # `deadline + margin + steal_margin`. The episode now starts at `min(now, deadline - margin)`.
  # The restart edge (deadline `nil`: a restarted heartbeat has no deadline to anchor to) and the
  # suspend edge (deadline still ahead) keep starting at `now`, which is why the panel's
  # "steal_margin - skew" formula was NOT adopted: it would have fenced ~20 s early there.
  test "heartbeat mode: the clock starts at deadline - margin, not when the lapse was seen", %{
    shard: shard
  } do
    hb = enter_mode!(:heartbeat)
    Env.put!(:lapse_revalidate_jitter_ms, 600_000)

    capture_log(fn ->
      {:ok, coordinator} = Shards.ensure(shard)
      LivenessMode.assert!(coordinator, :heartbeat)
      gen = :sys.get_state(coordinator).acquire_gen

      # The deadline passed 1 s ago with a 2 s margin: `:not_valid` since 3 s ago. Stealable-after is
      # margin + steal_margin = 2.05 s, already elapsed against the anchored start; measured from
      # "now" it would be 2 s away.
      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | generation: gen + 1,
            mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000,
            margin_ms: 2_000
        })
      end)

      send(coordinator, {:heartbeat_lapsed, gen + 1})

      assert_receive :write_fenced,
                     500,
                     "the breaker armed a full margin after the shard became stealable"
    end)
  end

  test "heartbeat mode: a restarted heartbeat whose last deadline is still ahead starts the clock at now",
       %{shard: shard} do
    hb = enter_mode!(:heartbeat)
    Env.put!(:lapse_revalidate_jitter_ms, 600_000)

    capture_log(fn ->
      {:ok, coordinator} = Shards.ensure(shard)
      LivenessMode.assert!(coordinator, :heartbeat)
      gen = :sys.get_state(coordinator).acquire_gen

      # The ordinary restart: the last renewal's deadline (which outlives the process) is a minute
      # away, `init` publishes a nil deadline, and the stored heartbeat may be only `renew_ms` old.
      # Fencing early here is the outage the original rejection protected against. Pinned
      # explicitly: the persisted deadline is node-global, so an earlier test's forged past deadline
      # must not decide this one.
      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | mono_deadline_ms: System.monotonic_time(:millisecond) + 60_000,
            margin_ms: 2_000
        })
      end)

      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | generation: gen + 1,
            mono_deadline_ms: nil,
            margin_ms: 2_000
        })
      end)

      send(coordinator, {:heartbeat_lapsed, gen + 1})

      refute_receive :write_fenced, 1_000
      refute WriteFence.fenced?(shard)
    end)
  end

  # Audit 2026-11-28 #6. The restart edge anchored at "now" because the restarted row carries no
  # deadline, but the LAST confirmed deadline survives the process and a peer's steal clock runs from
  # it. A heartbeat that crashed inside the margin window, then restarted, armed the fence up to a
  # `margin` after a peer could steal. Here the last renewal's deadline passed 1 s ago with a 2 s
  # margin (`:not_valid` since 3 s ago); stealable-after is 2.05 s, already elapsed against that
  # anchor but 2 s away measured from the restart.
  test "heartbeat mode: a restarted heartbeat anchors the clock at its last confirmed deadline",
       %{shard: shard} do
    hb = enter_mode!(:heartbeat)
    Env.put!(:lapse_revalidate_jitter_ms, 600_000)

    capture_log(fn ->
      {:ok, coordinator} = Shards.ensure(shard)
      LivenessMode.assert!(coordinator, :heartbeat)
      gen = :sys.get_state(coordinator).acquire_gen

      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | mono_deadline_ms: System.monotonic_time(:millisecond) - 1_000,
            margin_ms: 2_000
        })
      end)

      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | generation: gen + 1,
            mono_deadline_ms: nil,
            margin_ms: 2_000
        })
      end)

      assert is_integer(Heartbeat.last_deadline_ms()), "fixture: no persisted deadline"
      send(coordinator, {:heartbeat_lapsed, gen + 1})

      assert_receive :write_fenced,
                     500,
                     "the breaker counted from the restart, not from the last confirmed renewal"
    end)
  end

  test "heartbeat mode: a lapse broadcast with the status already valid again starts no clock", %{
    shard: shard
  } do
    hb = enter_mode!(:heartbeat)

    capture_log(fn ->
      {:ok, coordinator} = Shards.ensure(shard)
      LivenessMode.assert!(coordinator, :heartbeat)
      gen = :sys.get_state(coordinator).acquire_gen

      # Lapsed and already renewed: a new generation, a healthy deadline -> `:revalidate`, not
      # `:not_valid`. Only the storage revalidation may decide this one.
      :sys.replace_state(hb, fn s ->
        Heartbeat.publish_status(%{
          s
          | generation: gen + 1,
            mono_deadline_ms: System.monotonic_time(:millisecond) + 60_000,
            margin_ms: 50
        })
      end)

      send(coordinator, {:heartbeat_lapsed, gen + 1})
      assert :sys.get_state(coordinator).not_valid_since == nil
      refute_receive :write_fenced, 300
    end)
  end

  test "legacy mode: a lapse broadcast is not this coordinator's signal", %{shard: shard} do
    enter_mode!(:legacy)

    capture_log(fn ->
      {:ok, coordinator} = Shards.ensure(shard)
      LivenessMode.assert!(coordinator, :legacy)
      send(coordinator, {:heartbeat_lapsed, 7})
      assert :sys.get_state(coordinator).not_valid_since == nil
    end)
  end

  # Expert review 2026-11-07 #59. A legacy coordinator's only liveness signal is its per-shard
  # renewal, and a FAILING renewal only logged: the clock started solely from a flush's `:fence_skip`
  # (a dirty shard) or a heartbeat lapse (heartbeat mode). A clean legacy shard on a node cut from
  # storage therefore observed nothing and never fenced. Clean on purpose: with no write no flush tick
  # runs, so only the renewal result can start the clock here. The fence must also LIFT when renewal
  # works again (nothing else clears it on a clean shard).
  test "legacy mode: a failing renewal starts the clock on a CLEAN shard, and a success lifts the fence",
       %{shard: shard} do
    enter_mode!(:legacy)

    capture_log(fn ->
      {:ok, coordinator} = Shards.ensure(shard)
      LivenessMode.assert!(coordinator, :legacy)
      refute Fathom.Shard.dirty?(coordinator), "fixture: the shard must be CLEAN"
      assert :sys.get_state(coordinator).not_valid_since == nil

      # The renewal timer runs every ttl/3 (500 ms here); stealable-after is margin + steal margin.
      Env.put!(:storage_fault, :renew)

      assert_receive :write_fenced,
                     5_000,
                     "a failing legacy renewal never started the write-fence clock"

      assert WriteFence.fenced?(shard)

      Application.delete_env(:fathom, :storage_fault)

      Fathom.Test.Await.until(
        fn -> not WriteFence.fenced?(shard) end,
        "a renewal that succeeded again did not lift the fence",
        5_000
      )

      assert :sys.get_state(coordinator).not_valid_since == nil
    end)
  end
end
