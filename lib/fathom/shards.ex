defmodule Fathom.Shards do
  @moduledoc """
  Find-or-start router for shard coordinators. Resolves a `shard_id` to its
  `Fathom.Shard` process — starting it on demand under the shard
  `DynamicSupervisor` — and hands back the path to the shard's database file.
  Callers open their own `Fathom.Shard.Connection` against that path (one per
  Hrana stream), which is what keeps per-stream transactions isolated.
  """
  require Logger

  @registry Fathom.ShardRegistry
  @supervisor Fathom.ShardSupervisor

  @default_drain_ms 5_000

  # drain/2's safety-net bound: how long a caller waits for the coordinator to EXIT after
  # the drain window before giving up (it normally replies via DOWN/:drain_aborted well
  # before this). The eviction path uses a much shorter budget instead — see evict/2.
  @default_exit_grace_ms 30_000

  # Total time the at-capacity admission path will spend WAITING for eviction to free a
  # slot before refusing (expert review 2026-07-14 #7). Bounds a new-tenant checkout's
  # coupling to OTHER tenants' flush-to-S3 latency: an evicted coordinator still runs its
  # full checkpoint + flush + drop + release in terminate (durability/lease unchanged) —
  # we just stop BLOCKING the checkout (Filo stream) process on it, so under slow/hung S3
  # admission 503s fast and the LB retries (the eviction completes in the background).
  @default_evict_budget_ms 2_000

  # Expert review #20: on a `{:shard_held}` at a pinned handoff target, how long a checkout will
  # HOLD + retry the acquire (backoff, capped) before falling back to the error — so the first
  # post-flip requests queue for the source's drain window instead of erroring. 0 disables the
  # hold (immediate error, the pre-#20 behavior). Only ever reached when the shard is pinned to
  # this node (a rebalancer handoff), so it's inert unless rebalancing is armed.
  @default_held_budget_ms 10_000
  @initial_held_backoff_ms 50
  @max_held_backoff_ms 1_000

  # Spread added to a sleep aimed at a known steal instant (expert review 2026-08-26 #23). Small
  # against a multi-second TTL wait, large enough to de-synchronize a whole keyspace slice whose
  # holders crashed together.
  @steal_wait_jitter_ms 100

  # Node-level graceful drain (expert review #28). Defaults sized for the common ~60s SIGTERM grace:
  # budget under 60s, a per-shard flush grace so a busy shard finishes its final flush before the
  # deadline, and bounded fan-out concurrency so the drain doesn't fire every coordinator's flush at
  # once (the #17 storm). All operator-tunable via config.
  @default_drain_all_budget_ms 55_000
  # 64, not 16 (expert review 2026-10-01 perf #16). A drain is RTT-bound (a clean one is a lock
  # DELETE; a dirty one adds checkpoint + PUT), so width is what sets drain throughput. Measured on
  # the chaos rig, 5,000 open shards on one node (1,000 dirty), 20 ms injected S3 latency each way:
  # 16-wide drained in 17.1 s, 64-wide in 4.1 s, neither timing out. 16-wide is ~290 shards/s, so a
  # node past ~16k open shards could not drain inside the 55 s budget and the remainder fell to
  # the unbounded supervisor teardown. 64 still bounds the #17 storm: the node is out of the LB
  # by then, and 64 concurrent PUTs sit well inside the 200-connection pool.
  @default_drain_all_concurrency 64
  @default_drain_all_flush_grace_ms 5_000

  # Minimum time a busy shard is given to check its streams back in BEFORE the flush grace begins
  # (expert review 2026-08-31 #3). `drain_pid/2` hands the coordinator `window - flush_grace`, so
  # the floor that matters is on the WINDOW, not the slice: a window at or below the grace gives a
  # busy shard ZERO drain time and it aborts `:busy`. This used to be `@min_drain_slice_ms 1_000`, a
  # floor on the SLICE that sat BELOW the 5_000 ms grace — so beyond ~160 open shards every window
  # collapsed to a 0 ms drain, exactly the no-op storm the drain was built to avoid. Better to
  # overshoot the budget slightly on a huge fleet than to convert every busy shard into a no-op.
  @min_useful_drain_ms 1_000

  # Expert review #21: how long a checkout HOLDS + retries a `{:shard_held}` when the holder is a
  # CRASHED node — heartbeat frozen and aging out within this window, so the steal is imminent. Turns
  # the TAIL of the hard-crash TTL window (RTO floor ≈ :shard_lease_ttl_ms + steal_margin) into
  # latency instead of client 503s. 0 disables. Separate from the handoff budget above — a crash and
  # a voluntary handoff have different natures and an operator may want to tune them apart.
  @default_crash_hold_ms 5_000

  # Mirrors `Fathom.Shard`'s own `@default_shutdown_ms` and reads the SAME config key, so
  # `stop_and_await/1` waits exactly as long as the supervisor's child `shutdown` budget would
  # have (expert review 2026-08-26 #9). Kept in sync by `shards_stop_test.exs`, which asserts the
  # two agree rather than trusting this comment.
  @default_shard_shutdown_ms 60_000

  # Per-shard admission single-flight (expert review 2026-10-21 r7 #6, see `admit/3`). A follower
  # waits this long for the leader's admission, which is bounded by the eviction budget (2 s) plus
  # the novelty read, the limiter call and an optional template fork; past it the follower admits
  # by itself. Rejoins bound the re-resolve loop when a leader finishes or dies before sharing.
  @admit_flight_wait_ms 15_000
  @admit_flight_rejoins 3

  # How long an `:inline` migrate-on-touch checkout waits for a `Fathom.Shard.BackgroundScanGate`
  # permit before degrading to the async rollout (expert review 2026-10-29 #3). A tenant is waiting.
  @inline_scan_wait_ms 3_000

  @typedoc """
  A held checkout: the coordinator, the ref that identifies THIS checkout, and the local file path.

  The `ref` is not decoration — `Fathom.Shard.checkin/2` takes it, and the coordinator monitors the
  checking-out process against it, so a stream that dies without checking in is still released.
  """
  @type checkout :: {:ok, pid(), reference(), Path.t()}

  @doc """
  Ensures `shard_id`'s coordinator is running and checks out the shard for the
  caller, returning `{:ok, coordinator_pid, ref, path}` (or `{:error, reason}` for
  an invalid id / start failure). The caller opens its own connection at `path`
  and passes `ref` back via `Fathom.Shard.checkin/2` when it closes.
  """
  # `term()` in, not `ShardId.t()`: this is a TRUST BOUNDARY. It is called with request-derived
  # values and its first act is `ShardId.cast/1`, so promising a validated id here would describe
  # the opposite of what it does.
  @spec checkout(term()) :: checkout() | {:error, term()}
  def checkout(shard_id) do
    # Normalize (validate + downcase) at this trust boundary so the whole checkout — telemetry
    # tag, ensure, record_use, ShardLoad — and every downstream key uses the one canonical id
    # (finding #19). Direct callers (migration jobs, admin, tests) are covered here;
    # request-path callers are covered again in Fathom.ShardExecutor.open/1 (cast is idempotent).
    case Fathom.ShardId.cast(shard_id) do
      {:ok, id} ->
        # A `:telemetry.span` so each checkout is an OpenTelemetry trace span (cold-open cost shows
        # up here on a cold checkout) and a duration metric, tagged by outcome. See Fathom.Telemetry.
        :telemetry.span([:fathom, :shards, :checkout], %{shard_id: id}, fn ->
          result = do_checkout(id, 3)
          {result, %{shard_id: id, outcome: checkout_outcome(result)}}
        end)

      :error ->
        {:error, :invalid_shard_id}
    end
  end

  @doc """
  Pooling-aware checkout: `checkout/1`'s grant, plus a reusable `scope` handle from the coordinator's
  per-shard pool when `:connection_pool` is on. Returns `{:ok, pid, ref, path, {:reuse, conn} | :open}`.
  The grant (and its whole retry machinery) is untouched — the pool is a separate `Fathom.Shard.pool_take/2`
  call after a successful grant, which the held ref keeps stable. Used by the request path;
  every other caller keeps `checkout/1`.
  """
  @spec checkout(term(), :ro | :rw) ::
          {:ok, pid(), reference(), Path.t(), {:reuse, Fathom.Shard.Connection.pooled()} | :open}
          | {:error, term()}
  def checkout(shard_id, scope) when scope in [:ro, :rw] do
    # ONE coordinator round-trip now: the grant and the pool take fold into a single `:checkout`
    # reply (expert review 2026-09-18 #18), instead of `checkout/1` + a separate `pool_take/2`. The
    # coordinator returns `:open` for the pool when pooling is off, so this path needs no
    # `connection_pool?` branch — pooling-off is unchanged (still one round-trip), pooling-on drops
    # the second. Same validation + telemetry span as `checkout/1`, via the shared `do_checkout/4`.
    case Fathom.ShardId.cast(shard_id) do
      {:ok, id} ->
        :telemetry.span([:fathom, :shards, :checkout], %{shard_id: id}, fn ->
          result = do_checkout(id, 3, nil, scope)
          {result, %{shard_id: id, outcome: checkout_outcome(result)}}
        end)

      :error ->
        {:error, :invalid_shard_id}
    end
  end

  # `scope` (nil | :ro | :rw) threads through the retry machinery unchanged (expert review 2026-09-18
  # #18): when set, the grant is the FOLDED `Fathom.Shard.checkout/2` that returns the pool reuse in
  # the same coordinator round-trip, so the request path no longer pays a second `:pool_take` call.
  # `grant/2` normalizes to a 4-tuple (reuse `:open` when scope is nil), so this `with` and every
  # retry path stay one shape; `checkout_result/5` drops the reuse for the plain (nil-scope) caller.
  defp do_checkout(shard_id, attempts, held \\ nil, scope \\ nil) do
    with :ok <- maybe_lazy_migrate(shard_id),
         {:ok, pid} <- do_ensure(shard_id, true, attempts < 3),
         {:ok, ref, path, reuse} <- pid |> grant(scope) |> note_held(shard_id) do
      record_use(shard_id, pid)
      # Per-shard load: the checkout (traffic) signal for the rebalancer. Lock-free
      # ETS bump, gated + off by default (see Fathom.ShardLoad).
      Fathom.ShardLoad.record_checkout(shard_id)
      # Recency for idle-eviction has ONE writer — the coordinator's release/1 stamps it
      # when the shard goes back to idle (review 2026-07-23 #17; a caller-side touch here
      # double-stamped every cycle from a second process). While a stream is held the
      # shard is busy-filtered from eviction anyway, so the release stamp is the one that
      # defines its LRU order.
      checkout_result(pid, ref, path, reuse, scope)
    else
      # Expected in-flight handoff (expert review #20): the LB flips to the target BEFORE the
      # source drains, so this node's acquire is `{:shard_held, source}` for the drain window.
      # `retry_checkout?` deliberately excludes `:held` (a genuinely-held foreign lease must not
      # spin), and the tenant's driver doesn't retry a mid-request 503 — so a handoff turns into a
      # burst of client errors on the HOTTEST shard. If this node is the pinned handoff target,
      # hold and retry the acquire with backoff up to a bounded budget (~the drain window) so the
      # first post-flip requests QUEUE instead of erroring. Anything else (foreign lease, no pin,
      # budget exhausted) falls back to the current error.
      {:error, {:shard_held, _, _}} = err ->
        held_retry(shard_id, attempts, held, err, scope)

      # Race: `ensure` resolved a coordinator that lost a race with its own lifecycle, so a
      # 1 ms re-resolve to a fresh coordinator fixes it (see retry_checkout?/1). Bounded so a
      # genuinely unavailable shard still surfaces the error rather than spinning. Only the
      # (rare) race path sleeps; the happy path is untouched.
      {:error, reason} when attempts > 1 ->
        if retry_checkout?(reason) do
          note_checkout_retry(reason)
          Process.sleep(1)
          do_checkout(shard_id, attempts - 1, held, scope)
        else
          {:error, reason}
        end

      other ->
        other
    end
  end

  # Feeds `HeldCache` from a REAL held answer: the coordinator's open (acquire_lease) ran and said
  # held, and that surfaces here through the first grant, not through `ensure`. A cached answer
  # never reaches this (it returns before a coordinator exists), so it cannot refresh its own
  # window and the ceiling really bounds it. `do_checkout/4` is checkout-only.
  defp note_held({:error, {:shard_held, owner, at}} = err, shard_id) do
    Fathom.Shards.HeldCache.put(shard_id, owner, at)
    err
  end

  defp note_held(other, _shard_id), do: other

  # The grant, normalized to `{:ok, ref, path, reuse}` so `do_checkout/4` and the retry paths stay
  # one shape. nil scope ⇒ the plain `checkout/1` with `reuse: :open`; a scope ⇒ the folded
  # `checkout/2` that carries the pool reuse (#18).
  defp grant(pid, nil) do
    with {:ok, ref, path} <- Fathom.Shard.checkout(pid), do: {:ok, ref, path, :open}
  end

  defp grant(pid, scope), do: Fathom.Shard.checkout(pid, scope)

  # The plain caller (`checkout/1`) gets the 4-tuple it always did; the scope caller (`checkout/2`)
  # gets the reuse folded in (#18).
  defp checkout_result(pid, ref, path, _reuse, nil), do: {:ok, pid, ref, path}
  defp checkout_result(pid, ref, path, reuse, _scope), do: {:ok, pid, ref, path, reuse}

  # `held` is nil until the first `{:shard_held}` error, then
  # `{deadline_ms, next_backoff_ms, stealable_at_ms | nil}`.
  # On the FIRST held error we decide once whether this is our in-flight handoff (one Overrides
  # read); if so we open a time-bounded retry window and carry the deadline so we don't re-query
  # Postgres per retry. A reverted handoff just exhausts the (bounded) budget and then errors.
  defp held_retry(
         shard_id,
         attempts,
         nil,
         {:error, {:shard_held, owner, from_acquire}} = err,
         scope
       ) do
    cond do
      # #20 — an in-flight handoff to THIS node: hold for the source's drain window. No steal
      # instant to aim at — the source releases when its drain finishes, which is not a clock
      # value anyone can read — so this one polls.
      handoff_held_budget_ms() > 0 and handoff_pin_here?(shard_id) ->
        # The queue polls the real acquire for the source's drain; a cached "held" would only add up
        # to the cache ceiling of latency to the first post-flip requests (`HeldCache`).
        Fathom.Shards.HeldCache.clear(shard_id)

        start_held_retry(
          shard_id,
          attempts,
          handoff_held_budget_ms(),
          :handoff_wait,
          err,
          nil,
          scope
        )

      # #21 — a hard-crash failover: the holder's heartbeat is frozen (dead) and ages out within the
      # budget, so the steal is imminent. Hold the TAIL of the TTL window as latency instead of a
      # 503. A LIVE holder keeps renewing (its expiry stays ~ttl ahead > budget), so this never
      # holds for one.
      crash_failover_hold_ms() > 0 ->
        case holder_stealable_at(shard_id, owner, crash_failover_hold_ms(), from_acquire) do
          {:ok, at} ->
            start_held_retry(
              shard_id,
              attempts,
              crash_failover_hold_ms(),
              :crash_wait,
              err,
              at,
              scope
            )

          :no ->
            err
        end

      true ->
        err
    end
  end

  defp held_retry(shard_id, attempts, {deadline, backoff, stealable_at}, err, scope),
    do: backoff_held(shard_id, attempts, deadline, backoff, stealable_at, err, scope)

  defp start_held_retry(shard_id, attempts, budget, event, err, stealable_at, scope) do
    :telemetry.execute([:fathom, :shards, event], %{count: 1}, %{shard_id: shard_id})
    deadline = System.monotonic_time(:millisecond) + budget
    backoff_held(shard_id, attempts, deadline, @initial_held_backoff_ms, stealable_at, err, scope)
  end

  # Whether the foreign holder's lease will become stealable within `budget`. A crashed holder's
  # signals are frozen at crash+ttl, so as they age this crosses into the budget (the crash-window
  # TAIL); a LIVE holder keeps renewing, so its stealable instant stays ~ttl ahead of now and this
  # is false — we never hold for a live owner.
  #
  # ASKS THE BACKEND rather than re-deriving the rule. This used to read the heartbeat itself and
  # compare `hb_exp + steal_margin` against the budget. Then #12 changed the rule under it: an
  # owner is dead only when BOTH its heartbeat and its lock TTL have lapsed. The predictor and the
  # performer disagreed from that point on, so a checkout whose holder had a lapsing heartbeat but
  # a still-fresh lock would hold and retry for the WHOLE budget waiting for a steal that could
  # not happen yet, then return the same error it would have returned immediately — the tenant
  # pays `crash_failover_hold_ms` of latency for nothing. Bounded, and never wrong in the unsafe
  # direction, but pure waste on an already-failing request.
  #
  # `lease_stealable_at/1` and `owner_live?/3` are derived from ONE function inside each backend,
  # so this class of drift cannot recur: whatever teaches the steal a new condition teaches the
  # prediction the same one.
  #
  # A different owner than the one our `acquire_lease` raced against ⇒ don't hold: the lock moved
  # while we were asking, so the error we already have is the fresher answer. `:free` likewise —
  # it is stealable NOW, so retrying immediately (the normal retry path) is right, not a hold.
  #
  # RETURNS THE INSTANT, it does not merely answer yes/no (expert review 2026-08-26 #23). The
  # backend has just computed the exact system-clock millisecond at which the hold becomes
  # stealable; the old shape reduced that to a boolean and then had `backoff_held/6` rediscover it
  # by polling — 50, 100, 200, 400, 800, 1 000, 1 000, 1 000 ms, roughly eight retries inside the
  # 5 s budget, each of which re-enters `do_checkout/3` and re-pays a create_lock PUT plus a
  # get_lock GET. Sleeping TO the known instant makes it one or two.
  # USES THE INSTANT THE ACQUIRE ALREADY COMPUTED when there is one (expert review 2026-08-26 #23,
  # the tier parked in the first pass). `acquire_lease` decided `:live` by reading the lock and the
  # holder's heartbeat — everything `stealable_at` needs — and used to throw the answer away, so
  # this function paid for a second `get_lock` GET to rediscover it on every first held error. The
  # backend now hands it back through the error, and the round trip is gone.
  #
  # `nil` still falls back to asking. Two backends' paths cannot compute an instant — S3's
  # lost-create-race (`:exists`, where the winner's lock has not been read) and a `put_lock` held
  # error — and a re-read is the honest answer there rather than a fabricated deadline.
  defp holder_stealable_at(_shard_id, _owner, budget, at) when is_integer(at),
    do: if(at - System.system_time(:millisecond) <= budget, do: {:ok, at}, else: :no)

  defp holder_stealable_at(shard_id, owner, budget, _nil) do
    case Fathom.Shard.Storage.lease_stealable_at(shard_id) do
      {:held, ^owner, at} ->
        if at - System.system_time(:millisecond) <= budget, do: {:ok, at}, else: :no

      _ ->
        :no
    end
  rescue
    _ -> :no
  catch
    :exit, _ -> :no
  end

  defp crash_failover_hold_ms,
    do: Application.get_env(:fathom, :crash_failover_hold_ms, @default_crash_hold_ms)

  # Sleeps to the steal instant when one is known, otherwise backs off (expert review #23).
  #
  # `stealable_at` is used AT MOST ONCE and then cleared. Two reasons, and the second is the one
  # that bites: the instant is now in the past, so recomputing the wait would be <= 0 and the loop
  # would busy-spin through the rest of the budget; and the steal may legitimately not have
  # happened on the first attempt (a peer won it, a clock differs), for which polling is the right
  # shape. So it is one aimed sleep followed by today's backoff.
  #
  # `remaining` is a monotonic-clock duration and `stealable_at` a system-clock instant. Only the
  # DURATION derived from each is compared, never the instants themselves — a system-clock step
  # can make the aimed wait wrong, and the `min(_, remaining)` clamp plus the budget deadline is
  # what bounds the damage to today's behaviour.
  defp backoff_held(shard_id, attempts, deadline, backoff, stealable_at, err, scope) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining > 0 do
      wait = min(held_wait_ms(backoff, stealable_at), remaining)

      # Emitted so the RETRY SHAPE is observable, not just the outcome. Both shapes end in a served
      # request, so nothing in the result distinguishes "slept once to the known instant" from
      # "polled eight times to rediscover it" — the same reason #3's flush route and #5's drain
      # window are emitted rather than inferred.
      :telemetry.execute(
        [:fathom, :shards, :held_retry],
        %{wait_ms: wait},
        %{shard_id: shard_id, aimed: stealable_at != nil}
      )

      Process.sleep(wait)
      next_backoff = min(backoff * 2, @max_held_backoff_ms)
      do_checkout(shard_id, attempts, {deadline, next_backoff, nil}, scope)
    else
      err
    end
  end

  # Jittered so a takeover of many shards — whose holders all crashed at ~the same moment, and
  # whose steal instants are therefore ~the same instant — does not wake every waiter together and
  # hand the survivor a synchronized burst of lock PUTs.
  defp held_wait_ms(backoff, nil), do: backoff

  defp held_wait_ms(backoff, stealable_at) do
    case stealable_at - System.system_time(:millisecond) do
      ahead when ahead > 0 -> ahead + :rand.uniform(@steal_wait_jitter_ms)
      _ -> backoff
    end
  end

  # Whether this node is the pinned target of an active (not reverted) handoff for this shard —
  # i.e. a `{:shard_held}` here is the expected post-flip / pre-drain window, not a foreign lease.
  # Fails CLOSED (false ⇒ surface the error) on any Postgres doubt, so a directory blip never
  # converts a real held-error into a multi-second stall.
  #
  # THE POSTGRES READ IS NOT FREE ON THE HELD PATH (expert review 2026-11-07 #47). Every held
  # checkout — including a `HeldCache` replay, which re-enters `held_retry/5` — used to do one
  # synchronous `Overrides` read, whether or not a rebalancer exists, and a hard crash makes every
  # request for every tenant of the dead node a held checkout on a survivor: thousands of queries
  # through the pool that `Revocations` needs on the stream-open path, and a stalled Postgres turned
  # an immediate 503 into a multi-second one. Three bounds, none of which changes a decision the old
  # code could have made differently except in the direction it already failed (no pin ⇒ the held
  # error):
  #
  #   * gated on `:command_poller`: a handoff drains its SOURCE through the command channel, so a
  #     pin can only matter on a fleet that runs the poller (the config is fleet-uniform, the same
  #     gate `ShardMigration.remote_drain_viable?/1` and `RemoteFlush` use). Without it the answer
  #     is `false` with no query;
  #   * cached per shard for ~1 s (`HeldCache.pin/1`), so a storm is one read per shard per second,
  #     not one per request;
  #   * the read carries a `timeout:` (`:handoff_pin_read_timeout_ms`, 500 ms).
  defp handoff_pin_here?(shard_id) do
    Application.get_env(:fathom, :command_poller, false) == true and
      case Fathom.Shards.HeldCache.pin(shard_id) do
        {:ok, here?} ->
          here?

        :miss ->
          here? = read_pin_here(shard_id)
          Fathom.Shards.HeldCache.put_pin(shard_id, here?)
          here?
      end
  end

  defp read_pin_here(shard_id) do
    case Fathom.Rebalancer.Overrides.for_shard(shard_id, timeout: pin_read_timeout_ms()) do
      %{pinned_node: node, failed_at: nil} -> node == Fathom.Rebalancer.node_key()
      _ -> false
    end
  rescue
    _ -> false
  catch
    :exit, _ -> false
  end

  defp pin_read_timeout_ms, do: Application.get_env(:fathom, :handoff_pin_read_timeout_ms, 500)

  defp handoff_held_budget_ms,
    do: Application.get_env(:fathom, :handoff_held_retry_budget_ms, @default_held_budget_ms)

  # Two checkout errors are transient lifecycle races, not real failures — both clear on a
  # re-resolve to a fresh coordinator:
  #   * `:unavailable` (`:noproc`) — the coordinator had already stopped and its Registry
  #     entry lingered in the window before the Registry handled the `:DOWN`.
  #   * `:normal` — the checkout call was queued behind an `:idle_timeout`/drain stop, so the
  #     coordinator processed the stop first and the pending `GenServer.call` exited `:normal`.
  #     Idle stops are routine at scale, so without this a steady trickle of checkouts a 1 ms
  #     retry would have fixed surfaced as spurious `{:error, :normal}` to the client.

  # Watch-only counter (expert review 2026-11-04 #10): how often a checkout lost a race with the
  # coordinator's lifecycle and had to re-resolve. `:normal` is a checkout that landed while the
  # coordinator was stopping (idle-stop, drain), so it waited out the stop's whole drop flush and
  # then cold-reopens; `:unavailable` is a dead pid lingering in the Registry. Read it on the
  # `tpc-churn` arm to decide whether the idle-stop collision is worth any behaviour change. Only
  # the (rare) retry path emits; the happy path is untouched. Bounded `reason` tag, no shard id.
  @doc false
  @spec note_checkout_retry(:unavailable | :normal) :: :ok
  def note_checkout_retry(reason) do
    :telemetry.execute([:fathom, :shards, :checkout, :retry], %{count: 1}, %{reason: reason})
  end

  @doc false
  @spec retry_checkout?(term()) :: boolean()
  def retry_checkout?(reason), do: reason in [:unavailable, :normal]

  defp checkout_outcome({:ok, _, _, _}), do: :ok
  # The folded scope-carrying checkout (#18) returns the reuse handle as a 5th element.
  defp checkout_outcome({:ok, _, _, _, _}), do: :ok
  defp checkout_outcome({:error, {:shard_held, _, _}}), do: :held
  defp checkout_outcome({:error, :unavailable}), do: :unavailable
  defp checkout_outcome({:error, :node_at_capacity}), do: :at_capacity
  defp checkout_outcome({:error, :novel_shard_rate_limited}), do: :novel_rate_limited
  defp checkout_outcome({:error, _}), do: :error

  # Migrate-on-touch: once a fleet version is released, a shard behind HEAD can serve the new
  # app version's traffic only after it migrates. Three modes (expert review #40), the whole
  # feature off by default — the deliberate hot-path/Postgres exception (a directory-cache would
  # remove the per-checkout reads):
  #
  #   :off (default) — nothing on checkout; the hourly ReconcileJob converges the cold tail (a
  #     stale-schema window up to the cron interval; expand-contract makes serving vN-1 correct).
  #   :async — spot the laggard and ENQUEUE its ShardMigrationJob (deduped per shard), then serve
  #     vN-1 THIS request. Converges the touched tenant within a job cycle with no inline blocking —
  #     the middle ground.
  #   :inline — block the checkout on the full blue/green migration (drain + copy + replay + S3
  #     round-trips). Zero stale window, but multi-second first-request latency at real S3 latency.
  #
  # `:migrate_on_touch` selects the mode (the pre-#40 `:lazy_migrate` boolean is gone; unset is :off).
  defp maybe_lazy_migrate(shard_id) do
    case migrate_on_touch_mode() do
      :off -> :ok
      :async -> enqueue_migrate_on_touch(shard_id)
      :inline -> lazy_migrate(shard_id)
    end
  end

  @doc """
  The resolved migrate-on-touch mode: `:off` | `:async` | `:inline`.

  Public because `Fathom.Migrator.HeadCache` has to gate its background poll on the SAME answer.
  It used to read the pre-#40 `:lazy_migrate` boolean directly, so turning on the current `:migrate_on_touch` knob
  enabled the cache's only consumer without enabling the poll that fills it — the cache stayed at
  its initial 0, `head > 0` was never true, and migrate-on-touch silently did nothing in either
  mode. One predicate, one place, so the two cannot drift again.
  """
  @spec migrate_on_touch_mode() :: :off | :async | :inline
  def migrate_on_touch_mode do
    case Application.get_env(:fathom, :migrate_on_touch) do
      mode when mode in [:off, :async, :inline] -> mode
      _ -> :off
    end
  end

  # Enqueue-on-touch: hand the laggard to the async rollout and serve vN-1 now. Best-effort — a
  # control-plane blip must never fail the checkout (the whole point of not blocking inline). The
  # job's `unique: [keys: [:shard_id]]` dedups, so repeated touches of the same laggard don't pile
  # up jobs.
  defp enqueue_migrate_on_touch(shard_id) do
    head = Fathom.Migrator.HeadCache.get()

    # One node-local ETS lookup per checkout instead of a directory read (perf review 2026-10-14
    # #9); see `HeadCache.settled?/2` for the invalidation argument. Settled only after a clean
    # read/insert, so a Postgres blip is retried on the next touch.
    if head > 0 and not Fathom.Migrator.HeadCache.settled?(shard_id, head) do
      if behind?(shard_id, head) do
        job = Fathom.Migrator.ShardMigrationJob.new(%{shard_id: shard_id, target: head})

        with {:ok, _} <- Oban.insert(job), do: Fathom.Migrator.HeadCache.settle(shard_id, head)
      else
        Fathom.Migrator.HeadCache.settle(shard_id, head)
      end
    end

    :ok
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  # TWO WAYS THIS USED TO FAIL A CHECKOUT THAT `:async` WOULD HAVE SERVED (expert review 2026-10-08
  # #16):
  #
  #   * A Postgres error. `behind?/2` reads the directory, unrescued, on every checkout, so a blip or
  #     pool exhaustion raised through `checkout/1` and failed every request on every shard of the
  #     node — while the rest of the data path is built never to fail on the directory. Rescued now,
  #     degrading to the async hand-off (which is itself best-effort).
  #   * A shard already OPEN here. The inline migration drains it, and a drain with a stream still
  #     checked out holds the coordinator `draining` — refusing every sibling checkout — for the
  #     whole drain window, then aborts `:busy`, which failed this checkout too. For a busy laggard
  #     that repeated on every new stream. An open shard is handed to the async rollout and served,
  #     and a `:shard_busy` retry degrades the same way; inline migration is for the cold touch.
  defp lazy_migrate(shard_id) do
    # HEAD from the TTL cache (persistent_term), not a per-checkout Postgres
    # `max(version)` — see Fathom.Migrator.HeadCache.
    head = Fathom.Migrator.HeadCache.get()

    cond do
      head == 0 -> :ok
      Fathom.Migrator.HeadCache.settled?(shard_id, head) -> :ok
      Registry.lookup(@registry, shard_id) != [] -> enqueue_migrate_on_touch(shard_id)
      behind?(shard_id, head) -> run_inline_migration(shard_id, head)
      true -> Fathom.Migrator.HeadCache.settle(shard_id, head)
    end
  rescue
    e ->
      Logger.warning(
        "shard #{shard_id}: inline migrate-on-touch could not run (#{Exception.message(e)}); " <>
          "serving the shard at its current version and handing it to the async rollout"
      )

      enqueue_migrate_on_touch(shard_id)
  catch
    :exit, reason ->
      Logger.warning(
        "shard #{shard_id}: inline migrate-on-touch could not run (#{inspect(reason)}); " <>
          "serving the shard at its current version and handing it to the async rollout"
      )

      enqueue_migrate_on_touch(shard_id)
  end

  defp run_inline_migration(shard_id, head) do
    # A TENANT is waiting on this checkout, so a scan permit gets a few seconds, not the two minutes
    # an Oban job gets: past it the migration degrades to the async rollout (below).
    case Fathom.Shard.BackgroundScanGate.with_wait_ms(@inline_scan_wait_ms, fn ->
           # `remote_drain: false`: a tenant is waiting on this checkout, and the remote-drain
           # command wait is up to ~46 s (expert review 2026-12-01 #14). A held lease is
           # `{:retry, {:held, _}}` at once and the async job does the asking.
           Fathom.Migrator.ShardMigration.run(
             shard_id,
             head,
             Fathom.Migrator.ShardMigration.make_token(),
             remote_drain: false
           )
         end) do
      :ok ->
        :ok

      {:ok, _} ->
        :ok

      # Nothing stored to migrate yet: a brand-new shard was born empty (or, with
      # :fork_from_template enabled, already at HEAD via maybe_fork_novel/1) and
      # hasn't flushed — there is nothing behind HEAD to copy.
      {:error, :no_live_object} ->
        :ok

      # HEAD dropped (a yank) between this node's cache refresh and the run
      # (round-2 #23): the target no longer exists, and serving the shard at its
      # OLD version is exactly correct — never fail the client checkout for a
      # version the fleet just reverted away from.
      {:error, {:unknown_version, _}} ->
        :ok

      # STRANDED ON A YANKED VERSION (expert review 2026-12-01 #11): the shard is served as it is and
      # nothing about it will change until an operator reverts it. Not an error and not worth an
      # async job per touch: the job would cancel the same way.
      {:error, {:stranded_on_yanked, _}} ->
        :ok

      # Streams opened on it between the check above and the drain: serve it, hand it to the
      # async rollout (see the comment on lazy_migrate/1).
      {:retry, :shard_busy} ->
        enqueue_migrate_on_touch(shard_id)

      # No background-scan permit within `@inline_scan_wait_ms` (expert review 2026-10-29 #3): the
      # node's migration scan budget is spent. Not a failure and not worth an error log: the same
      # degrade as `:shard_busy`, hand it to the async job (which snoozes on this) and serve now.
      {:error, :background_scan_busy} ->
        enqueue_migrate_on_touch(shard_id)

      # A lease held on ANOTHER NODE (`remote_drain: false` returns it at once): the checkout fails as
      # an ordinary open of a remotely held shard does, but the shard is handed to the async job, which
      # does the asking (the command-poller drain) the comment on this call promises. Before, nothing
      # was queued: the laggard waited for the rollout sweep or a touch after the holder idled out
      # (2026-12-04 review #9).
      {:retry, {:held, _} = reason} ->
        enqueue_migrate_on_touch(shard_id)
        {:error, {:shard_migrating, reason}}

      # Another worker holds it — the caller retries.
      {:retry, reason} ->
        {:error, {:shard_migrating, reason}}

      # A migration that FAILED (bad captured SQL, a shard whose schema was advanced out of band,
      # anything deterministic) used to fail the CHECKOUT, which takes the tenant completely
      # offline — the client sees an opaque stream error on every request, forever, because the
      # next checkout retries the same doomed copy. That is the worst possible response: the shard
      # is intact at its current version, and serving vN-1 is safe by the same expand-contract
      # argument that makes `:off` and `:async` correct modes. So degrade to exactly what `:async`
      # does — hand the shard to the async rollout (which owns retry and quarantine) and serve it
      # now — instead of an outage plus a multi-second failed copy on every request.
      #
      # Found live 2026-07-31: a demo fleet whose tenants had been provisioned by a direct
      # per-shard `manage.py migrate` (so their schema was ahead of fathom's stamp) had every one
      # of its pages fail with STREAM_NOT_FOUND the moment a version was released, because the
      # replay hit "table already exists" on each page view.
      {:error, reason} ->
        Logger.error(
          "shard #{shard_id}: inline migrate-on-touch to v#{head} FAILED (#{inspect(reason)}); " <>
            "serving the shard at its current version and handing it to the async rollout. If " <>
            "this repeats, the shard's schema is likely ahead of its fathom version stamp — a " <>
            "direct `manage.py migrate` against a tenant does that (see :block_tenant_ddl)."
        )

        :telemetry.execute(
          [:fathom, :migrator, :inline_migrate_failed],
          %{count: 1},
          %{shard_id: shard_id, target: head}
        )

        enqueue_migrate_on_touch(shard_id)
    end
  end

  defp behind?(shard_id, head) do
    # NEVER migrate-on-touch the reserved capture template. Django migrates it directly, so its
    # directory stamp never advances and it perpetually reads as a laggard — but replaying its OWN
    # captured DDL back onto itself is "already exists", and a drain racing an in-flight
    # `manage.py migrate` can drop the capture buffer and fork the fleet from the template.
    #
    # `Fathom.Directory.laggard_query/1` already excludes it for the reconcile/rollout sweep (expert
    # review 2026-07-14 #8). Migrate-on-touch (expert review #40) added a SECOND, independent
    # "is this shard behind HEAD?" path and did not inherit that exclusion, which reopened the same
    # bug through a different door: with `:inline`, every connection Django opens to migrate the
    # template first blocks on a doomed self-migration (capture then never sees the real migration —
    # the fleet silently stops receiving versions); with `:async` it enqueues a ShardMigrationJob per
    # touch that retries into `migration_failed` quarantine. Either way, turning on the documented
    # convergence knob broke the migration engine's own entry point.
    if capture_template?(shard_id) do
      false
    else
      # Only an `active` row is a migration candidate (expert review 2026-10-10 #16). A suspended,
      # tombstoned, `migration_failed` (quarantined) or already-`migrating` laggard used to read as
      # "behind" too: every checkout then inserted a job that cancels `:not_active`, and inline mode
      # ran a doomed migration and logged an ERROR + telemetry on each cold touch. The status is
      # read in the same row as the version, so this adds no query.
      case Fathom.Directory.get(shard_id) do
        {:ok, %{schema_version: v, status: "active"}} -> v < head
        {:ok, %{}} -> false
        # Not yet in the directory (brand-new): nothing to migrate — the shard is born
        # empty (or at HEAD via the gated fork-from-template, which registers its row).
        :error -> false
      end
    end
  end

  # Compare NORMALIZED ids (finding #19), so a mixed-case :template_shard_id still matches.
  defp capture_template?(shard_id) do
    case Fathom.ShardId.cast(Application.get_env(:fathom, :template_shard_id)) do
      {:ok, id} -> id == shard_id
      :error -> false
    end
  end

  # Record the shard's use in the Postgres directory (control plane). Off the hot
  # path: a lock-free ETS buffer write that `Fathom.Directory.Recorder` coalesces
  # and batch-flushes. Gated by config; the data path never blocks on or fails
  # because of the directory, so a Postgres outage just means a missed touch.
  #
  # The coordinator pid is the Recorder's coalescing key (expert review 2026-10-19 #5): a hot
  # shard's checkouts from one coordinator incarnation collapse to ~one buffer write per second,
  # while the first touch from a NEW incarnation (e.g. after a cutover) always lands.
  defp record_use(shard_id, coordinator) do
    if Application.get_env(:fathom, :directory_touch, true) do
      Fathom.Directory.Recorder.record(shard_id, coordinator)
    end

    :ok
  end

  # The longest a default `drain/1` can take: its timeout plus the exit grace it waits after it. What a
  # caller holding a `MigrationGate` across the drain must close it for (expert review 2026-12-01 #18).
  @doc false
  @spec drain_worst_case_ms() :: pos_integer()
  def drain_worst_case_ms, do: @default_drain_ms + @default_exit_grace_ms

  @doc """
  Stands a shard's coordinator down so the migrator can take over: refuse new
  checkouts, let in-flight connections drain (up to `drain_timeout` ms), flush the
  latest data to storage, drop the local copy, release the lease, and stop.

  Returns `:ok` once the coordinator has fully stopped (data is durable in storage
  and the lease is free), or `:ok` if it wasn't running (already cold). Returns
  `{:error, :unflushed_local_copy}` if the stop kept a local copy its flush could not make
  durable — retryable. Returns `{:error, {:release_failed, reason}}` if the lease release failed
  even after its retries (the lock still names this node; a handoff target or the migrator would
  be refused behind our live heartbeat — expert review 2026-11-07 #13). Returns
  `{:error, :busy}` if connections didn't drain in time — the coordinator keeps
  serving and the caller should retry later. Blocks until the coordinator exits.
  """
  # `ShardId.t()`, not `term()`: unlike `checkout/1` this is an INTERNAL caller's entry point
  # (eviction, the rebalancer handoff, tenant delete), and every one of them already holds a cast
  # id. It looks the shard up in the registry rather than casting, so an uncast id would silently
  # miss instead of being rejected.
  #
  # A STOP THAT KEPT THE LOCAL COPY IS NOT A DRAIN (expert review 2026-10-08 #4, verified by
  # execution). When the drop flush fails (S3 error, `:drop_flush_timeout`, a fence skip, an
  # inconclusive 412) the coordinator deliberately keeps the `.db` with its acked-but-unflushed
  # writes, releases the lease, and still exits `:normal` — so this returned `:ok` while the stored
  # object lacked those writes. The migrator then took the free lease and migrated the STALE object,
  # and the tenant's next open quarantined the kept copy as `.forked.<ts>`. `flush/1` was fixed for
  # the same state in 2026-09-29 #13; this is the drain half. A clean stop deletes the local file,
  # so one still there means the data is not provably durable — the same signal `flush/1` uses.
  #
  # The same answer with NO coordinator running: a kept copy left by an earlier stop is not "already
  # cold". Drain does not re-open it to flush — callers drain in teardown paths that must not start a
  # coordinator as a side effect — so a caller that needs the copy durable calls `flush/1` (which
  # re-opens and flushes it) and drains again; `ShardMigration.with_lease` does exactly that.
  @spec drain(Fathom.ShardId.t(), non_neg_integer()) :: :ok | {:error, term()}
  def drain(shard_id, drain_timeout \\ @default_drain_ms) do
    # Canonicalize at the entry (expert review 2026-10-10 #9): the Registry, the ETS gates and the
    # file path are all lowercase-keyed, so a raw "ACME" would miss the live "acme" coordinator.
    case Fathom.ShardId.cast(shard_id) do
      {:ok, id} -> do_drain(id, drain_timeout)
      :error -> {:error, :invalid_shard_id}
    end
  end

  defp do_drain(shard_id, drain_timeout) do
    case registry_lookup(shard_id) do
      {:error, :unavailable} = unavailable ->
        unavailable

      {:ok, []} ->
        if kept_local_copy?(shard_id), do: {:error, :unflushed_local_copy}, else: :ok

      {:ok, [{pid, _}]} ->
        ref = Process.monitor(pid)
        Fathom.Shard.request_drain(pid, drain_timeout, self())

        # Preserve drain/2's public contract for its migration/admin callers: the
        # safety-net timeout still reads as :busy (the coordinator normally replies via
        # DOWN or :drain_aborted well before this). Only the eviction path (evict/2) uses
        # a shorter budget and keeps the :exit_timeout as "couldn't confirm this exited".
        result =
          case await_coordinator_exit(pid, ref, drain_timeout + @default_exit_grace_ms) do
            {:error, :exit_timeout} -> {:error, :busy}
            :ok -> stopped_clean(shard_id, false)
            other -> other
          end

        # A STOP WHOSE LEASE RELEASE FAILED IS NOT A DRAIN (expert review 2026-11-07 #13). The
        # coordinator retried the release and, on giving up, told us before it exited (the message
        # precedes its DOWN). The lock still names this node, so a handoff target or the migrator
        # would be refused behind our live heartbeat while this answered `:ok`. Always consumed, so
        # the message never lingers in a long-lived caller's mailbox; a kept local copy is the
        # stronger failure and wins.
        case {result, take_release_failure(pid)} do
          {:ok, {:failed, reason}} -> {:error, {:release_failed, reason}}
          {other, _} -> other
        end
    end
  end

  defp take_release_failure(pid) do
    receive do
      {:drain_release_failed, ^pid, reason} -> {:failed, reason}
    after
      0 -> :none
    end
  end

  # A clean-retained copy (expert review 2026-10-20-2027 #22) is not a kept copy: the object holds it.
  defp kept_local_copy?(shard_id),
    do: Fathom.Shard.Retained.unflushed_local?(Fathom.Shard.db_path(shard_id))

  @doc """
  Node-level graceful drain (expert review #28): the ordered voluntary alternative to funnelling
  every deploy / scale-down through the crash-adjacent supervisor-shutdown path. Marks this node
  draining (`Fathom.HealthPlug.begin_draining/0`, so the LB deregisters it first), optionally waits
  `:drain_lb_settle_ms` for the LB to notice, then fans out `request_drain` across every open
  coordinator — refuse new checkouts → let in-flight streams finish → flush + release the lease + stop
  — with bounded concurrency and a **bounded overall budget**. Returns `%{drained, busy, timed_out, kept_local}`.

  Each coordinator gets a **slice** of the remaining budget — sized per wave of the bounded
  fan-out, so one busy shard cannot consume the whole window and strand the rest (expert review
  2026-08-26 #5; before it, this sentence described a property the code did not have). Wire it as a release **pre-stop** (`bin/fathom rpc
  "Fathom.Shards.drain_all()"`) ahead of SIGTERM — see `docs/runbooks/cluster.md`. It never
  clears the flag itself: the node is on its way down. If the stop does NOT follow (the
  orchestrator aborted, a rollout was paused), run `Fathom.Shards.undrain/0` — there is no
  auto-expiry (see `undrain/0`), so the node otherwise stays out of the LB and refuses every cold
  open until it is restarted. `drain_all` logs a warning on completion saying exactly that.

  While the flag is set a request-path checkout that would start a coordinator is refused with the
  retryable `{:error, :draining}` (expert review 2026-11-07 #46), so a drained shard is not
  re-opened — and its lease re-taken — by the next request; coordinators that still registered after
  the first snapshot are drained by a final sweep with the budget that is left. A cancelled drain
  MUST call `undrain/0`, or this node refuses every cold open.
  """
  @spec drain_all(pos_integer()) :: %{
          drained: non_neg_integer(),
          busy: non_neg_integer(),
          timed_out: non_neg_integer(),
          kept_local: non_neg_integer()
        }
  def drain_all(budget_ms \\ drain_all_budget_ms()) do
    Fathom.HealthPlug.begin_draining()
    settle = drain_lb_settle_ms()
    if settle > 0, do: Process.sleep(settle)

    deadline = System.monotonic_time(:millisecond) + budget_ms
    pids = registered_coordinators()

    first = drain_batch(pids, deadline, budget_ms)

    # THE FINAL SWEEP (expert review 2026-11-07 #46). The snapshot above is taken ONCE, so a
    # coordinator that registered after it — a request that passed the cold-open gate in
    # `do_ensure/3` just before `begin_draining/0`, or a bare `ensure/1` from an admin / flush path,
    # neither of which that gate covers — is not in it and used to be left for the supervisor
    # teardown's unbounded path. Anything registered by now is drained with what is left of the
    # budget; the tally is the sum of both batches.
    seen = MapSet.new(pids, fn {_id, pid} -> pid end)

    outcome =
      case Enum.reject(registered_coordinators(), fn {_id, pid} -> MapSet.member?(seen, pid) end) do
        [] -> first
        late -> Map.merge(first, drain_batch(late, deadline, budget_ms), fn _k, a, b -> a + b end)
      end

    # LOUD, because the flag outlives this call (expert review 2026-11-07 follow-up to #46): when the
    # stop that should follow never comes, the node is out of the LB and refusing cold opens, and the
    # only trace of why is this line.
    Logger.warning(
      "drain_all finished #{inspect(outcome)}: this node stays DRAINING — /health is 503 and every " <>
        "request-path cold open is refused — until it stops. If it is NOT about to stop (aborted " <>
        "deploy, paused rollout), run Fathom.Shards.undrain() to put it back in service."
    )

    outcome
  end

  @doc """
  Take this node out of the draining state: `/health` returns 200 again (the LB re-admits it) and
  request-path cold opens are accepted again. The operator's undo for `drain_all/1` when the stop it
  was the pre-stop of never arrives — `bin/fathom rpc 'Fathom.Shards.undrain()'`. Idempotent: a node
  that is not draining is left alone (and logs nothing).

  It does NOT reopen what the drain closed: shards `drain_all` flushed and released stay closed until
  their next request (a cold open, which re-acquires the lease). A shard the drain reported `busy` or
  `timed_out` already resumed serving on its own when its window lapsed.

  **Why there is no auto-expiry.** A timer (the flag's start time plus `drain_all`'s budget and a
  grace) would also fire on a node that IS stopping: the gap between the pre-stop rpc and the
  orchestrator's SIGTERM is the orchestrator's, unbounded from here, and the supervisor teardown
  after `prep_stop` runs for `SHARD_SHUTDOWN_MS` more. A stopping node that re-opens shards re-takes
  leases it has just released, which is the bug #46 fixed. Nothing in the code can tell "stop is
  coming" from "stop was abandoned", so the clear is an explicit operator decision, made visible by
  the warning `drain_all/1` logs.
  """
  @spec undrain() :: :ok
  def undrain do
    if Fathom.HealthPlug.draining?() do
      Logger.warning(
        "undrain: this node is back in service — /health is 200 and cold opens are accepted again"
      )
    end

    Fathom.HealthPlug.end_draining()
  end

  # One bounded, wave-sliced drain of `pids` against `deadline` (see the slice note below).
  defp drain_batch(pids, deadline, budget_ms) do
    # A SLICE OF THE BUDGET, NOT ALL OF IT (expert review 2026-08-26 #5).
    #
    # This used to pass `deadline - now` to every coordinator, i.e. the WHOLE remaining budget,
    # while the docstring above claimed "each coordinator gets a slice". With the defaults
    # (55 s budget, concurrency 16, 5 s flush grace) the first 16 coordinators each got a 50 000 ms
    # drain window. A coordinator with a checked-out stream sets `draining: true` and arms a timer
    # for that whole window, exiting early only if its streams happen to check in — so a handful of
    # busy shards in the FIRST WAVE burned the entire budget, `deadline - now` went <= 0, and
    # `drain_pid/2`'s first clause returned `:timed_out` for every remaining shard WITHOUT
    # CONTACTING IT. Those shards then took the unbounded supervisor teardown, which is the exact
    # path `Fathom.Application.prep_stop/1` exists to avoid: "every open coordinator ran its
    # checkpoint/snapshot + full-object PUT at once… whatever had not finished when the shutdown
    # budget expired was killed mid-flush."
    #
    # So on a rolling deploy of a node serving long-lived django-libsql streams, the voluntary
    # drain drained close to nothing and reported `busy: 16, timed_out: N`.
    #
    # The slice is computed per WAVE (`ceil(pending / concurrency)`), not per shard, because the
    # waves run sequentially while the shards within a wave run in parallel. `pending` is recomputed
    # from a counter as the stream progresses, so shards that drain quickly hand their unused time
    # to the ones behind them rather than the slice being fixed up front.
    waves = max(1, ceil(length(pids) / drain_all_concurrency()))
    remaining_count = :counters.new(1, [:atomics])
    :counters.put(remaining_count, 1, length(pids))

    pids
    |> Task.async_stream(
      fn {shard_id, pid} ->
        # A coordinator whose id cannot be read (dead, or not answering) is one we could not drain.
        # Count it as `:timed_out` and move on: an exit here used to kill the task, and through the
        # linked async stream, the whole node drain (expert review 2026-10-12 #36).
        case shard_id || coordinator_id(pid) do
          nil -> :timed_out
          shard_id -> drain_slice(shard_id, pid, deadline, remaining_count, waves)
        end
      end,
      max_concurrency: drain_all_concurrency(),
      # A real per-task bound, not `:infinity` (expert review 2026-10-10 #34, AGENTS.md: a bounded
      # budget, never `:infinity`). Each coordinator's own drain is already bounded by its window
      # (`drain_pid/3`), so this is the backstop for a task that stops making progress anyway: the
      # budget plus one flush grace. `on_timeout: :kill_task` reclaims the task, and the stream
      # reports it as `{:exit, :timeout}`, which the reducer tallies as `:timed_out`.
      timeout: budget_ms + drain_all_flush_grace_ms(),
      on_timeout: :kill_task,
      ordered: false
    )
    |> Enum.reduce(%{drained: 0, busy: 0, timed_out: 0, kept_local: 0}, fn
      {:ok, outcome}, acc -> Map.update!(acc, outcome, &(&1 + 1))
      {:exit, _reason}, acc -> Map.update!(acc, :timed_out, &(&1 + 1))
    end)
  end

  # One coordinator's share of `drain_all/1`: take its slice of the remaining budget, then drain it.
  defp drain_slice(shard_id, pid, deadline, remaining_count, waves) do
    left = max(0, deadline - System.monotonic_time(:millisecond))
    pending = max(1, :counters.get(remaining_count, 1))
    :counters.sub(remaining_count, 1, 1)

    window =
      drain_window(
        left,
        pending,
        waves,
        drain_all_concurrency(),
        drain_all_flush_grace_ms(),
        @min_useful_drain_ms
      )

    # The window each coordinator was actually given. Emitted because it is the DECISION this
    # fix makes, and it is otherwise unobservable: a shard handed a zero window aborts `:busy`
    # immediately, which is indistinguishable from a shard that waited its full slice and then
    # aborted. (The audit predicted the leftovers would show up as `:timed_out`; traced, they
    # do not — a zero-window shard returns fast rather than exhausting the budget, so the
    # outcome tally looks identical either way.)
    :telemetry.execute(
      [:fathom, :shards, :drain_all, :slice],
      %{window_ms: window},
      %{}
    )

    drain_pid(shard_id, pid, window)
  end

  # Drain one coordinator within `remaining` ms of budget. The coordinator waits for its streams up
  # to `remaining - flush_grace`, then flushes + releases + stops within the grace, so it exits
  # before the budget deadline and we observe `:drained`; a still-busy shard aborts (`:busy`) and one
  # that neither finishes nor aborts in the window is `:timed_out` (left to the supervisor shutdown).
  # One that stopped but KEPT its local copy (its drop flush failed) is `:kept_local`, never
  # `:drained` (expert review 2026-10-08 #4): on a deploy the node is about to exit, and on an
  # ephemeral disk that copy — acked writes the store does not hold — goes with it.
  defp drain_pid(_shard_id, _pid, remaining) when remaining <= 0, do: :timed_out

  defp drain_pid(shard_id, pid, remaining) do
    ref = Process.monitor(pid)
    Fathom.Shard.request_drain(pid, max(0, remaining - drain_all_flush_grace_ms()), self())

    case await_coordinator_exit(pid, ref, remaining) do
      :ok -> drained_or_kept(shard_id)
      {:error, :busy} -> :busy
      _ -> :timed_out
    end
  end

  defp drained_or_kept(shard_id) do
    if kept_local_copy?(shard_id) do
      Logger.error(
        "drain_all: shard #{shard_id} stopped but kept its local copy (its drop flush failed, " <>
          "or streams were still checked out); its latest acked writes may not be in storage"
      )

      :kept_local
    else
      :drained
    end
  end

  # The window a single coordinator is granted, as a pure function of the remaining budget so the
  # "never <= flush grace" invariant (#3) is testable without standing up a fleet.
  #
  # Each coordinator gets its fair per-wave slice of the remaining budget, but the window is floored
  # at `grace + min_useful` (bounded by `left`) so `drain_pid/3`'s `window - grace` wait is positive
  # whenever the budget can afford it. `waves_left` shrinks as shards finish, so quick shards hand
  # their unused time to the ones behind them. When `left <= grace` (the tail of the budget) the
  # floor collapses to `left` and a busy shard genuinely has no time left — unavoidable there, and
  # confined to the very end rather than the whole fleet.
  @doc false
  def drain_window(left, pending, waves, concurrency, grace, min_useful) do
    waves_left = max(1, min(waves, ceil(pending / concurrency)))
    slice = div(left, waves_left)
    min_window = min(left, grace + min_useful)
    min(left, max(slice, min_window))
  end

  defp drain_all_budget_ms,
    do: Application.get_env(:fathom, :drain_all_budget_ms, @default_drain_all_budget_ms)

  defp drain_all_concurrency,
    do: Application.get_env(:fathom, :drain_all_concurrency, @default_drain_all_concurrency)

  defp drain_all_flush_grace_ms,
    do: Application.get_env(:fathom, :drain_all_flush_grace_ms, @default_drain_all_flush_grace_ms)

  defp drain_lb_settle_ms, do: Application.get_env(:fathom, :drain_lb_settle_ms, 0)

  @doc """
  Force-stops `shard_id`'s coordinator for tenant deletion (#15). Unlike `drain/2`, it does
  NOT wait for in-flight connections — a delete deliberately kicks them — and it terminates
  the coordinator via the supervisor **while its lease is still valid**, so the shutdown
  flushes/releases cleanly (or is brutal-killed) and NEVER takes the self-fence path that
  would quarantine the tenant's data to a `.fenced.<ts>` file the caller would then have to
  hunt down. Caller purges storage AFTER this returns. Returns `:ok` (stopped or already cold).
  """
  @spec stop(Fathom.ShardId.t()) :: :ok
  def stop(shard_id) do
    # Canonicalize (expert review 2026-10-10 #9); an invalid id can have no coordinator, so it is
    # trivially "already cold".
    with {:ok, id} <- Fathom.ShardId.cast(shard_id),
         {:ok, [{pid, _}]} <- lookup_for_stop(id) do
      stop_and_await(pid)
    else
      _ -> :ok
    end
  end

  # A delete must not mistake "the Registry partition is down" for "already cold" (the caller purges
  # storage next): scan the supervisor's children for the coordinator instead (expert review
  # 2026-10-12 #14). Rare and O(n), so a `:sys.get_state` per child is fine.
  defp lookup_for_stop(id) do
    case registry_lookup(id) do
      {:error, :unavailable} ->
        for {_, pid, _, _} <- DynamicSupervisor.which_children(@supervisor),
            is_pid(pid),
            (try do
               coordinator_id(pid) == id
             catch
               :exit, _ -> false
             end) do
          {pid, nil}
        end
        |> then(&{:ok, Enum.take(&1, 1)})

      found ->
        found
    end
  end

  # The stop AND the wait both happen in the CALLING process (expert review 2026-08-26 #9).
  #
  # This was `DynamicSupervisor.terminate_child/2`, which is a `handle_call` served INSIDE the
  # supervisor process: it monitors the child, sends the shutdown exit, and blocks in a `receive`
  # until the `:DOWN` arrives or the child's `shutdown` budget elapses. `Fathom.ShardSupervisor`
  # is the single process every cold open goes through (`start/1` → `DynamicSupervisor.start_child`),
  # so for the entire duration of ONE coordinator's `terminate/2` — settle + checkpoint +
  # `VACUUM INTO` + full-object PUT + lease release, seconds at real S3 latency and budgeted up to
  # `:shard_shutdown_ms` (60 s default) — no other shard on the node could be started. Filo streams
  # sit in `Shard.checkout/1`'s 75 s call rather than erroring, so it surfaced as a latency cliff,
  # not an error rate. Measured with a standalone probe: a child whose `terminate/2` slept 3 s
  # blocked an unrelated `start_child` for 2801 ms of the 3002 ms terminate.
  #
  # The ordering guarantee `Tenants.purge/1` depends on — "the coordinator has fully stopped before
  # we delete the objects" — is UNCHANGED, because this still blocks until the `:DOWN`. What
  # changes is *who* blocks: this caller, instead of the supervisor every other tenant needs.
  #
  # Safe because the coordinator is `restart: :temporary` (verified at runtime:
  # `Fathom.Shard.child_spec/1` returns `%{restart: :temporary, shutdown: 60_000}`), so one that
  # exits on its own is reaped by the supervisor's async `handle_info` and never restarted. On a
  # `:permanent` or `:transient` child this change would be wrong.
  #
  # Do NOT swap `GenServer.stop` for `Process.exit(pid, :shutdown)`: the coordinator traps exits and
  # its `handle_info({:EXIT, _, _}, state)` SWALLOWS a non-parent exit signal, so that would
  # silently do nothing at all. `GenServer.stop` goes through `:proc_lib.stop`, which a trapping
  # process handles as a system message and runs `terminate/2` for.
  defp stop_and_await(pid) do
    ref = Process.monitor(pid)
    budget = Application.get_env(:fathom, :shard_shutdown_ms, @default_shard_shutdown_ms)

    try do
      GenServer.stop(pid, :shutdown, budget)
    catch
      # It exited concurrently — the old `{:error, :not_found}` branch, also done.
      :exit, :noproc ->
        :ok

      # `terminate/2` outran its own shutdown budget. Brutal-kill it at exactly the deadline the
      # supervisor would have, so the behaviour a caller sees is unchanged.
      :exit, _ ->
        Process.exit(pid, :kill)
    end

    # `GenServer.stop/3` only returns once the process is down, and the kill above is
    # unconditional, so a `:DOWN` is already in flight on every branch. The `after` is a backstop
    # against a wedged VM, not an expected path — `stop/1` must never block a caller forever.
    receive do
      {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
    after
      budget ->
        Process.demonitor(ref, [:flush])
        :ok
    end
  end

  @doc """
  Force-flushes `shard_id`'s live coordinator so its current on-disk state is durable in storage,
  WITHOUT dropping/stopping it (it keeps serving) — the flush-before-fork primitive (#10). Returns
  `:ok` once the shard is durably clean, `:ok` if NOBODY holds the shard's lease (the stored object is
  already current), or `{:error, reason}` on a flush error.

  **A coordinator on ANOTHER node** (expert review 2026-10-12 #7): this node has none, but the S3
  lease says a live node does. The flush is routed to that node through the `Fathom.Rebalancer.Commands`
  channel (`Fathom.Shards.RemoteFlush`, the migration drain's route) and awaited. If the holder can't
  be reached (command poller off, heartbeat lapsed, command failed or timed out) the answer is
  `{:error, :remote_holder_unflushed}` — never `:ok`, which let export / fork / `flush:true` snapshot
  read the last periodic flush as the tenant's current state.

  `remote: false` is the executing side of that command: flush only what THIS node has.
  """
  @spec flush(Fathom.ShardId.t(), keyword()) :: :ok | {:error, term()}
  def flush(shard_id, opts \\ []) do
    # Canonicalize at the entry (expert review 2026-10-10 #9). A raw "ACME" used to miss the
    # lowercase Registry key AND the lowercase `db_path`, fall to the `[] -> File.exists?` branch,
    # answer `:ok` without flushing, and let `POST /snapshots {"flush":true}` 201 a stale snapshot
    # (and made the uncast File.exists? a `*.db` existence oracle).
    case Fathom.ShardId.cast(shard_id) do
      {:ok, id} -> do_flush(id, Keyword.get(opts, :remote, true))
      :error -> {:error, :invalid_shard_id}
    end
  end

  defp do_flush(shard_id, remote?) do
    # The shared registry read, not a bare `Registry.lookup/2` (expert review 2026-10-12 #37). A
    # dead partition answers `[]` to a bare lookup, so it read as "no coordinator" and fell through
    # to the local-file / remote branches, which could answer `:ok` for a shard that is open. Map it
    # to the retryable error instead.
    case registry_lookup(shard_id) do
      {:error, :unavailable} = unavailable ->
        unavailable

      # NO COORDINATOR IS NOT PROOF THE OBJECT IS CURRENT (expert review 2026-09-29 #13). A drop
      # whose flush failed (S3 brownout, `:drop_flush_timeout`, a fence skip, an inconclusive 412)
      # deliberately KEEPS the local `.db` with its acked-but-unflushed writes and exits
      # (`Fathom.Shard.keep_local_release_lease/3`); every clean stop deletes it. So a local file
      # with no coordinator is exactly the state where "the stored object is current" is FALSE, and
      # answering `:ok` let an export or a keystone fork read the stale object as the tenant's
      # complete data. Re-open it (a warm open marks it dirty) and flush; never report success on
      # a copy we could not make durable.
      {:ok, []} ->
        flush_without_coordinator(shard_id, remote?)

      {:ok, [{pid, _}]} ->
        flush_pid(shard_id, pid, remote?)
    end
  end

  defp flush_without_coordinator(shard_id, remote?) do
    cond do
      kept_local_copy?(shard_id) -> flush_kept_local(shard_id, remote?)
      remote? -> Fathom.Shards.RemoteFlush.flush(shard_id)
      true -> :ok
    end
  end

  defp flush_kept_local(shard_id, remote?) do
    case ensure(shard_id) do
      {:ok, pid} -> flush_pid(shard_id, pid, remote?)
      {:error, reason} -> {:error, {:unflushed_local_copy, reason}}
    end
  end

  defp flush_pid(shard_id, pid, remote?) do
    try do
      Fathom.Shard.flush_now(pid)
    catch
      # A hung/slow store (or a live-writer livelock) past @flush_now_timeout: the shard is
      # NOT durably clean, so the flush-before-fork primitive (Tenants.fork flush_source:, the
      # tenant API flush endpoint) must NOT report success — a keystone-fork would clone stale
      # bytes on a swallowed timeout (expert review #14). Surface it as an error.
      :exit, {:timeout, _} ->
        {:error, :flush_timeout}

      # The coordinator legitimately went away mid-call (an idle drop flushes on its way out; a
      # `:normal` / `:shutdown` stop) — its stored state stands, so best-effort
      # :ok. A force-stop with a pending waiter returns via an explicit reply, not this catch
      # (review 2026-07-18 #4 settles flush_waiters in every terminate clause).
      #
      # Unless it went away LEAVING a local copy — a drop whose own flush failed (#13 above).
      :exit, {reason, _} when reason in [:noproc, :normal, :shutdown] ->
        stopped_clean(shard_id, remote?)

      # A SELF-FENCE (or any `{:shutdown, _}` stop: a lost lease, a failed open) with the call still
      # queued is NOT a clean stop (expert review 2026-11-07 #50). `terminate/2` replies
      # `{:error, :lease_lost}` only to waiters already in `flush_waiters`; a `:flush_now` still in the
      # mailbox exits here, and `stopped_clean/1` answered `:ok` unless a local copy survived — but
      # `quarantine_fenced!` had just renamed the `.db` away, and the new owner is a REMOTE node that
      # may hold unflushed writes. Export, keystone fork and `flush: true` snapshots then read a stale
      # object after being told it was current. The coordinator is gone and the holder unknown, which
      # is exactly the no-coordinator state: a kept local copy, then the remote holder check. It
      # cannot answer `:ok` over a dirty marker (`RemoteFlush.free_or_unflushed/1`). A `:normal` /
      # `:shutdown` exit above goes to `stopped_clean/2`: those stops flushed on their way out, unless
      # that flush found the lease gone (2026-12-01 #9), which it then asks the remote holder about.
      :exit, {{:shutdown, _}, _} ->
        flush_without_coordinator(shard_id, remote?)

      # Any other exit (a genuine coordinator crash reason) left durability unknown — surface
      # it rather than swallow it as a false success.
      :exit, {reason, _} ->
        {:error, {:flush_exited, reason}}

      :exit, reason ->
        {:error, {:flush_exited, reason}}
    end
  end

  # A clean stop deletes the local file. One still there means the stop kept it (its drop flush
  # failed), or a fresh coordinator has already warm-opened it — either way this call did not make
  # it durable, and the error is retryable (the retry finds the running coordinator and flushes it).
  #
  # A STOP THAT SELF-FENCED LOOKS CLEAN TOO (expert review 2026-12-01 #9). `terminate/2` of an idle
  # stop, a drain or a SIGTERM that learns it was superseded in its drop flush QUARANTINES the dirty
  # copy (`.fenced.*`) and still exits `:normal`; no local copy is left to say so. A `flush_now`
  # queued behind it was answered `:ok` while another node held the lease and the writes (the #50
  # failure reached by a second route, probed at 80b03e30). So a clean stop with no local copy asks
  # what a missing coordinator always asks: who holds the lease, and is it dirty (`RemoteFlush`). A
  # free lease is `:ok`, so a genuinely clean drop costs one lease read. `remote: false` callers
  # (the command poller executing a remote flush) still get `:ok`, as they do with no coordinator.
  # `drain/2` passes `false`: it reports that the coordinator EXITED, not that the object is current.
  defp stopped_clean(shard_id, remote?) do
    cond do
      kept_local_copy?(shard_id) -> {:error, :unflushed_local_copy}
      remote? -> Fathom.Shards.RemoteFlush.flush(shard_id)
      true -> :ok
    end
  end

  # Wait up to `exit_wait_ms` for the coordinator to exit after a drain request, cleaning
  # the monitor and mailbox the SAME way on every branch (expert review #41): a bounded
  # wait must never leak the monitor or a stale {:drain_aborted, pid} — a later drain/2 or
  # evict/2 pins a DIFFERENT coordinator pid, so an unmatched abort would sit in a
  # long-lived caller's mailbox forever. Returns the drain outcome; the timeout is
  # {:error, :exit_timeout} so callers can distinguish it from a busy abort (drain/2 maps
  # it to :busy; evict/2 keeps it — the coordinator is stopping in the background).
  defp await_coordinator_exit(pid, ref, exit_wait_ms) do
    receive do
      {:DOWN, ^ref, :process, ^pid, reason} ->
        flush_drain_aborted(pid)
        drain_down_result(reason)

      {:drain_aborted, ^pid} ->
        Process.demonitor(ref, [:flush])
        {:error, :busy}
    after
      exit_wait_ms ->
        Process.demonitor(ref, [:flush])
        flush_drain_aborted(pid)
        {:error, :exit_timeout}
    end
  end

  # Consume a counterpart {:drain_aborted, pid} the coordinator may have sent before
  # (or instead of) the branch we resolved on (expert review #41): a later drain/2
  # call pins a DIFFERENT coordinator pid, so a stale message left behind is never
  # matched again — an unbounded mailbox leak in long-lived callers (migration job
  # runners, admin shells) and a hazard for any future bare receive. The [:flush]
  # demonitor already covers the DOWN side symmetrically.
  defp flush_drain_aborted(pid) do
    receive do
      {:drain_aborted, ^pid} -> :ok
    after
      0 -> :ok
    end
  end

  # The drain goal — coordinator stopped, no longer holding the file/lease — is met on a
  # clean `:normal` stop and equally on `:noproc`: the coordinator had already died in the
  # window between the Registry lookup and our monitor, so it is already cold. Both are `:ok`;
  # only a genuinely abnormal exit is a drain failure.
  @doc false
  @spec drain_down_result(term()) :: :ok | {:error, {:drain_failed, term()}}
  def drain_down_result(reason) when reason in [:normal, :noproc], do: :ok
  def drain_down_result(reason), do: {:error, {:drain_failed, reason}}

  @doc "Returns `{:ok, pid}` for `shard_id`, starting the coordinator if needed."
  @spec ensure(Fathom.ShardId.t()) :: {:ok, pid()} | {:error, term()}
  def ensure(shard_id) when is_binary(shard_id) do
    # Cast, not just `valid?` (expert review 2026-10-10 #9): the ETS gates and Registry are keyed
    # lowercase, so an uppercase id must be canonicalized before any of them is consulted.
    case Fathom.ShardId.cast(shard_id) do
      {:ok, id} -> do_ensure(id, false, true)
      :error -> {:error, :invalid_shard_id}
    end
  end

  # `live?` filters dead registry entries out of the lookup (see `maybe_alive/2`). It is OFF on a
  # first-attempt checkout (the hot path pays nothing) and ON for the checkout retry and the public
  # `ensure/1` (admin/bench/tests, never the request path).
  defp do_ensure(shard_id, refusal_cache?, live?) do
    cond do
      # Lifecycle denies, checked on EVERY checkout (not just a new open) so a deleted or
      # suspended tenant is refused even when a coordinator is still running — closing the
      # window between a delete/suspend and the coordinator's stop. Both are O(1) ETS lookups
      # off the Postgres hot path (`Fathom.Tenants.Tombstones` / `.Suspensions`).
      Fathom.Tenants.tombstoned?(shard_id) ->
        {:error, :shard_tombstoned}

      Fathom.Tenants.suspended?(shard_id) ->
        {:error, :shard_suspended}

      true ->
        case registry_lookup(shard_id, live?) do
          {:ok, [{pid, _}]} ->
            {:ok, pid}

          # Just drained for another node's migration (expert review 2026-10-12 #23): re-opening
          # here would re-take the lease before the migrator's acquire and livelock a hot tenant's
          # migration. Refused with the retryable migrating error until the short gate expires.
          # Only on this cold-open branch, so a running shard's checkout never pays for it.
          {:ok, []} ->
            cond do
              # A DRAINING NODE OPENS NOTHING COLD (expert review 2026-11-07 #46). `drain_all/1`
              # flips `HealthPlug` to draining and snapshots the coordinators once, but nothing on
              # the data path read the flag: the moment a coordinator exited, the next request took
              # this branch and started a NEW one that re-acquired the lease it had just released
              # (and was not in the snapshot), so a survivor saw `{:shard_held, draining_node}` until
              # the supervisor teardown, and the bounded-drain guarantee was void on a live fleet.
              # The shipped OSS nginx has no active health check and keeps pooled keepalives, so the
              # LB keeps sending. Refused with the retryable `:draining` (`FILO_DRAINING`, 503; the
              # shipped nginx retries a 503 on the next upstream). Request-path checkouts only
              # (`refusal_cache?`): a bare `ensure/1` — `flush_kept_local`, admin, bench — is not a
              # request and still opens. Cold branch only, so a running shard's checkout is
              # untouched; one persistent_term read.
              refusal_cache? and Fathom.HealthPlug.draining?() ->
                {:error, :draining}

              Fathom.Shards.MigrationGate.closed?(shard_id) ->
                {:error, {:shard_migrating, :drained_for_migration}}

              # NEGATIVE CACHE for a floor refusal (expert review 2026-10-13 #11). A refused open
              # had already stolen the lease, touched and pulled the object before refusing, and
              # every 503 retry repeated all of it. A refusal under a few seconds old answers the
              # retry here, before any coordinator starts: zero Storage calls. Cold branch only —
              # a running shard's checkout never reaches it, and a bare `ensure/1` (admin, drain, tests)
              # is not a request and is never answered from it. See `Recovery.recent_refusal/2`.
              cached =
                  refusal_cache? && Fathom.Shard.Replication.Recovery.recent_refusal(shard_id) ->
                {:refuse, unavailable} = cached
                {:error, {:open_failed, unavailable}}

              # NEGATIVE CACHE for "held by another node" (expert review 2026-10-14 N4). While a dead
              # owner's lease is still held, each retry started a coordinator whose overlapped cold
              # pull was cancelled by the held acquire: the bytes were wasted (~33 MiB per steal for a
              # 5 MiB object on the rig). A held answer under ~2 s old is replayed here, the SAME
              # error, zero Storage calls. Checkout-originated only; see `HeldCache` for the decisions
              # (early release, handoff, this node's own lease).
              held = refusal_cache? && Fathom.Shards.HeldCache.recent(shard_id) ->
                {:error, held}

              true ->
                admit(shard_id, refusal_cache?, @admit_flight_rejoins)
            end

          {:error, :unavailable} = unavailable ->
            unavailable
        end
    end
  end

  # ONE ADMISSION PER COLD SHARD (expert review 2026-10-21 r7 #6). K concurrent first requests for
  # one cold id used to run `start_if_capacity/1` K times: K evictions at the cap (measured: K=16
  # evicted 16 tenants to admit one shard), K `NovelLimiter` tokens, K directory reads, K fork
  # attempts; only `start/1` deduped, after all of it. Now the first caller leads and the rest take
  # its result (`Fathom.Shards.AdmissionFlight`), so a refusal is inherited for that attempt.
  #
  # A follower whose leader finished before the result could be shared (or died) re-resolves from
  # the Registry: the coordinator the leader started is normally there. `rejoins` bounds that loop;
  # a follower that runs out of it, or out of `@admit_flight_wait_ms`, admits by itself as before
  # (`start/1` still dedups), so the flight can delay an admission but never wedge one.
  defp admit(shard_id, refusal_cache?, rejoins) do
    case Fathom.Shards.AdmissionFlight.join(shard_id, @admit_flight_wait_ms) do
      :leader ->
        result =
          try do
            shard_id |> start_if_capacity() |> note_start(shard_id, refusal_cache?)
          rescue
            e ->
              Fathom.Shards.AdmissionFlight.finish(shard_id, :retry)
              reraise e, __STACKTRACE__
          catch
            kind, reason ->
              Fathom.Shards.AdmissionFlight.finish(shard_id, :retry)
              :erlang.raise(kind, reason, __STACKTRACE__)
          end

        Fathom.Shards.AdmissionFlight.finish(shard_id, result)
        result

      {:shared, :retry} ->
        readmit(shard_id, refusal_cache?, rejoins)

      {:shared, result} ->
        note_start(result, shard_id, refusal_cache?)

      :retry ->
        readmit(shard_id, refusal_cache?, rejoins)

      :timeout ->
        shard_id |> start_if_capacity() |> note_start(shard_id, refusal_cache?)
    end
  end

  defp readmit(shard_id, refusal_cache?, rejoins) do
    case registry_lookup(shard_id, true) do
      {:ok, [{pid, _}]} ->
        {:ok, pid}

      {:ok, []} when rejoins > 0 ->
        admit(shard_id, refusal_cache?, rejoins - 1)

      {:ok, []} ->
        shard_id |> start_if_capacity() |> note_start(shard_id, refusal_cache?)

      {:error, :unavailable} = unavailable ->
        unavailable
    end
  end

  # A bare `ensure/1` never reads or writes the held cache, and a coordinator it starts clears the
  # entry: this node is then the one acquiring the lease, so "held elsewhere" is stale.
  defp note_start({:ok, _} = ok, shard_id, false) do
    Fathom.Shards.HeldCache.clear(shard_id)
    ok
  end

  defp note_start(other, _shard_id, _refusal_cache?), do: other

  # Per-node admission control: only NEW opens are gated — an already-running shard
  # (the branch above) is always checkoutable. At the cap we refuse cleanly with
  # `{:error, :node_at_capacity}` so the LB/client backs off, rather than letting
  # DynamicSupervisor spawn past the fd cliff (emfile) and degrade the whole node.
  # Off by default (`:max_open_shards` == :infinity); the operator sets it from the
  # measured fd/RSS density budget (`mix fathom.scale --ramp`).
  defp start_if_capacity(shard_id) do
    # The deleted/suspended lifecycle denies are enforced in ensure/1 (above), before we ever
    # reach here — so start_if_capacity only weighs capacity + novel-rate.
    #
    # Novelty ("nothing knows the shard") is consulted by BOTH the rate limiter and
    # fork-from-template, so it's computed AT MOST ONCE per open (review 2026-07-23 #28 —
    # with both gates on it ran twice: two File.exists? stats + two synchronous directory
    # reads, doubling novel-open control-plane latency under exactly the signup/spray
    # traffic these gates target). Neither gate on ⇒ no stat and no Postgres read at all.
    # `NovelLimiter.enabled?/0`, NOT `!= nil` (expert review 2026-08-24 #20). The gate must be
    # ON only for a POSITIVE rate: `NOVEL_SHARD_RATE=0` is the natural operator spelling of
    # "disabled" — the docs say "unset = off" — and `0` is not nil, so it used to reach
    # `allow/2`, crash the limiter on a `CaseClauseError`, and (via the plane supervisor's
    # `max_restarts: 30` in `max_seconds: 10`) take the data plane down after 31 novel-shard
    # requests in ten seconds. See that function for the whole sequence.
    #
    # Novelty ("nothing knows the shard") is consulted by BOTH the rate limiter and fork-from-
    # template, so it's computed AT MOST ONCE per open (review 2026-07-23 #28). The `(rate_gated? or
    # fork_gated?) and …` short-circuit means neither gate on ⇒ no stat and no Postgres read at all.
    rate_gated? = Fathom.Shards.NovelLimiter.enabled?()
    fork_gated? = Application.get_env(:fathom, :fork_from_template, false)

    {rate_novel?, fork_novel?} =
      novelty(rate_gated?, fork_gated?, Fathom.Shards.KnownShards.known?(shard_id), fn ->
        novel_shard?(shard_id)
      end)

    cond do
      # THE NOVEL-RATE GATE COMES FIRST, BEFORE ANY EVICTION (expert review 2026-09-18 #9). A spray
      # of unseen ids must be refused before it can churn a warm legitimate co-tenant — the
      # `NovelLimiter` contract is "refused before any of that work runs". The old order checked
      # `at_capacity?() and not evicted_for_room?()` first, but `evicted_for_room?/0` is NOT a
      # predicate: it flushes + drops + releases the lease of an LRU IDLE shard (real S3 I/O). So at
      # the cap, a novel-shard spray evicted a legitimate tenant and only THEN got rate-refused —
      # exploitable in the default `:hrana_auth=:disabled` posture. Gating novelty first means an
      # eviction is only ever spent to admit a request that will actually be admitted.
      rate_novel? and limiter_refused?(shard_id) ->
        {:error, :novel_shard_rate_limited}

      # At the cap, try to make room by evicting the least-recently-used IDLE shard (soft cap). Only
      # if nothing idle can be evicted do we refuse — a node saturated with *active* connections
      # genuinely has no room, and 503 tells the LB/client to back off rather than letting
      # DynamicSupervisor spawn past the fd cliff (emfile) and degrade the whole node.
      at_capacity?() and not evicted_for_room?() ->
        :telemetry.execute([:fathom, :shards, :at_capacity], %{count: 1}, %{shard_id: shard_id})
        {:error, :node_at_capacity}

      true ->
        if fork_novel?, do: fork_novel(shard_id)

        with {:ok, _pid} = ok <- start(shard_id) do
          Fathom.Shards.KnownShards.put(shard_id)
          maybe_pre_evict()
          ok
        end
    end
  end

  @doc false
  # Which gates see this open as novel: `{rate_novel?, fork_novel?}` (expert review 2026-10-01
  # #18). `fresh` is the real check (a stat plus a synchronous directory read), run AT MOST ONCE
  # (review 2026-07-23 #28) and only when a gate needs it.
  #
  # `known?` — the node-local KnownShards set — answers for the RATE gate only. A shard waking from
  # an idle drop has no local file, so without it every cold reopen read Postgres to learn what
  # this node already knew. The FORK decision always takes the fresh answer: a stale "known" there
  # would let a deleted-and-recreated tenant skip its template fork and be born empty.
  @spec novelty(boolean(), boolean(), boolean(), (-> boolean())) :: {boolean(), boolean()}
  def novelty(rate_gated?, fork_gated?, known?, fresh) do
    novel? = (fork_gated? or (rate_gated? and not known?)) and fresh.()
    {rate_gated? and not known? and novel?, fork_gated? and novel?}
  end

  # Fork-from-template (finding #10), gated OFF by default (`:fork_from_template`): when
  # enabled and this id is genuinely NOVEL, birth it AT HEAD by copying the retained
  # `template@HEAD` snapshot into its stored object (Fathom.Migrator.fork_from_template/1)
  # BEFORE the coordinator starts — the coordinator's normal cold-open pull then picks the
  # forked object up, so the lease/pull path is untouched. Best-effort in every direction:
  # any fork outcome other than success (no release yet, no snapshot retained, storage or
  # Postgres trouble, a concurrent forker holding the lease) falls back to today's
  # born-empty behavior — a checkout is NEVER failed for the fork. Flag off ⇒ one get_env
  # on the (already cold) novel-open path, nothing on the hot path.
  #
  # The fallback is LOUD (2026-07-31). With the flag on, the fork IS the birth path: a tenant
  # that falls back is born with no schema, so its first ORM query fails, and the rollout
  # cannot rescue it either — `django_migrations` is created by Django's recorder in
  # autocommit BEFORE any migration, so it belongs to no captured version and replaying v1
  # onto an empty file dies on `no such table: django_migrations` (pinned as characterization
  # in test/fathom/migrator/django_replay_test.exs). Silently swallowing the outcome made that
  # tenant indistinguishable from a healthy one. It still never fails the checkout — a fleet
  # whose object store blips must not stop minting tenants — but it is now alertable.
  defp fork_novel(shard_id) do
    # The rescue wraps ONLY the fork, so the reporter below can never re-enter it. A raise
    # inside the rescue clause is no longer caught, and this runs on the checkout path.
    outcome =
      try do
        Fathom.Migrator.fork_from_template(shard_id)
      rescue
        e -> {:error, {:exception, e}}
      catch
        :exit, reason -> {:error, {:exit, reason}}
      end

    report_fork(outcome, shard_id)
  end

  # Public (`@doc false`) so the CLASSIFICATION can be tested directly. Which outcomes are benign
  # and which page is the whole content of this function — expert review 2026-08-20 #35 was a
  # misclassification, not a logic error — and reaching every branch through a real fork race would
  # need a concurrent lease holder per case.
  @doc false
  # Born at HEAD — the intended path, no noise.
  def report_fork({:ok, _}, _shard_id), do: :ok

  # The reserved capture template opening itself. Django migrates it directly and it is
  # excluded from every rollout sweep; refusing to fork it onto itself is correct, not a
  # fallback worth alarming on.
  def report_fork({:error, :template_shard}, _shard_id), do: :ok

  # A stored object already exists for this id (a flushed-then-forgotten shard whose
  # directory row is gone). The fork correctly refuses to clobber it, and the shard is NOT
  # born empty — it cold-opens onto its own data. Not a fallback.
  def report_fork({:error, :dst_exists}, _shard_id), do: :ok

  # A CONCURRENT FORKER WON, WHICH MEANS THE FORK SUCCEEDED (expert review 2026-08-20 #35).
  #
  # `ensure/1` is a find-or-start with a genuine race: two callers can both see
  # `Registry.lookup == []` and both enter `start_if_capacity/1`, and with `:fork_from_template`
  # on both call `fork_novel/1`. The loser gets `{:retry, reason}` — a DECLARED return of
  # `Migrator.fork_from_template/1`, and the comment above `fork_novel/1` already names "a
  # concurrent forker holding the lease" as expected.
  #
  # It fell through to the generic clause, which logs at ERROR that "the tenant is born EMPTY and
  # serving with NO schema … Delete the tenant and re-mint it", and pages via
  # `[:fathom, :migrator, :fork_fallback]` on ANY occurrence. All of that is FALSE here: the other
  # caller's fork succeeded and the tenant has its schema. An ordinary signup race produced a
  # page-worthy alarm instructing an operator to delete a healthy tenant.
  #
  # Still reported, on a DISTINCT event, because it is not nothing: it means two opens raced, and
  # the loser has already spent a `NovelLimiter` token, so one novel id can consume two. Keeping it
  # on `fork_fallback` would defeat the point — that alert pages on any occurrence precisely
  # because a born-empty tenant is a silent hard outage.
  def report_fork({:retry, reason}, shard_id) do
    Logger.info(
      "shard #{shard_id}: fork-from-template deferred to a concurrent forker " <>
        "(#{inspect(reason)}); the winner births the tenant at HEAD. Not a fallback."
    )

    :telemetry.execute(
      [:fathom, :migrator, :fork_retry],
      %{count: 1},
      %{shard_id: shard_id}
    )

    :ok
  end

  def report_fork(outcome, shard_id) do
    reason = fork_failure_reason(outcome)

    Logger.error(
      "shard #{shard_id}: :fork_from_template is ON but the fork FAILED " <>
        "(#{inspect(outcome)}); the tenant is born EMPTY and serving with NO schema. Its " <>
        "first ORM query will fail, and the rollout cannot heal it (replay onto an empty " <>
        "file dies on `no such table: django_migrations`). If this reason is " <>
        ":no_template_snapshot, the prerequisite never ran — release a version and then " <>
        "`mix fathom.snapshot template-head`. Delete the tenant and re-mint it once the " <>
        "fork works; do not leave it serving."
    )

    :telemetry.execute(
      [:fathom, :migrator, :fork_fallback],
      %{count: 1},
      %{shard_id: shard_id, reason: reason}
    )

    :ok
  end

  # Metadata rides into Telemetry.Metrics tags, so the reason must be a BOUNDED atom set —
  # a `{:retry, term}` carrying an arbitrary storage error would be unbounded cardinality.
  # The full outcome stays in the log line above.
  defp fork_failure_reason({:error, reason}) when is_atom(reason), do: reason
  defp fork_failure_reason({:error, {:exception, _}}), do: :exception
  defp fork_failure_reason({:error, {:exit, _}}), do: :exit
  defp fork_failure_reason({:error, _}), do: :error
  # `{:retry, _}` no longer reaches here — it is handled as the benign concurrent-forker case
  # above (expert review 2026-08-20 #35) — so there is deliberately no clause for it. The
  # catch-all below still covers any shape a future `fork_from_template/1` return adds.
  defp fork_failure_reason(_), do: :unknown

  # Novel = nothing knows the shard: no local file (a present file is an authoritative
  # un-flushed copy) and no directory row — the same definition novel_refused?/1 uses.
  # The directory read fails OPEN (treated as known ⇒ no fork), so a Postgres outage
  # births empty rather than blocking the open; the fork itself additionally refuses a
  # dst that already has a stored object (`:dst_exists`), so a flushed-then-forgotten
  # shard is never overwritten.
  defp novel_shard?(shard_id) do
    # `presence/1 == :absent`, not `not exists?/1` (expert review 2026-11-07 #21): an indeterminate
    # stat (EIO, EACCES, ESTALE) over a shard that DOES have an unflushed local copy must not read
    # as "novel" — that licenses the template fork, which would put a stored object under a copy
    # whose sidecar says "born against no object" and quarantine its acked writes at the next open.
    Fathom.FS.presence(Fathom.Shard.db_path(shard_id)) == :absent and
      not known_to_directory?(shard_id)
  end

  # How many least-recently-used shards to probe for idleness before giving up and
  # refusing. If the LRU-coldest handful are all still actively serving connections,
  # the node is genuinely hot and refusing is correct — bounding the probe keeps the
  # at-capacity path from doing O(open-shards) drain calls on a saturated node.
  @max_evict_probes 16
  # Adopt-then-walk rounds when a walk meets only in-flight claims (expert review 2026-10-21 r7 #7).
  @make_room_rounds 3

  # Evict the least-recently-used *idle* shard to free a slot, returning whether one was
  # freed. Off when `:evict_idle_at_capacity` is false (hard cap). `evict/2` is the atomic
  # evict-if-idle primitive: it stops the coordinator (flush + drop + release lease) iff it
  # has zero checked-out connections, else returns `{:error, :busy}` untouched. Walks
  # Clean candidates are tried before dirty ones (expert review 2026-10-17 #6): a clean victim
  # drops with no flush, while a dirty one pays a checkpoint + S3 PUT inside the admitting stream.
  # Within each group the order stays LRU, so with no clean candidate the choice is unchanged.
  #
  # Victim choice is a hint, not a correctness decision: `evict/2` still re-checks idleness under
  # the coordinator, so a stale dirty/clean reading can at worst pick a slightly worse victim.
  #
  # Time-bounded by `:evict_budget_ms` (expert review 2026-07-14 #7): probing stops once
  # the total wait would exceed the budget, and each probe's wait for the coordinator to
  # exit is capped at the REMAINING budget — so a slow/hung S3 flush in an evicted
  # coordinator's terminate can't block the checkout stream for tens of seconds (up to
  # 16 × 30 s across probes). Over budget we refuse fast; the LB retries.
  defp evicted_for_room? do
    if Fathom.Shards.Lru.enabled?() do
      deadline = System.monotonic_time(:millisecond) + evict_budget_ms()

      # At the cap is the deepest "near the cap" there is: wake the pre-evictor now, not only after
      # the next successful admission, so a burst that starts on a full node has offers to adopt.
      maybe_pre_evict()
      make_room(deadline, @make_room_rounds)
    else
      false
    end
  end

  # Adopt, else walk. A walk that found nothing but CLAIMED candidates raced an eviction already in
  # flight (typically a pre-evictor batch that claimed the LRU front between our listing and our
  # probes; measured: 1-2 of 160 admissions refused `:node_at_capacity` with 16 idle shards all
  # "claimed"). Those claims are slots on their way, so adopt again rather than refuse; bounded by
  # `@make_room_rounds` (defined with `@max_evict_probes`).

  defp make_room(deadline, rounds) do
    adopted_slot?(deadline) or
      case walk_for_room(deadline) do
        :claimed when rounds > 0 -> make_room(deadline, rounds - 1)
        found -> found == true
      end
  end

  # THE SLOT HAND-OFF (expert review 2026-10-21 r7 #7, user default Q2: an admission may wait for a
  # slot another process is freeing). With the background pre-evictor draining victims, an admission
  # that still found the node at the cap used to skip those victims (claimed) and drain one of its
  # own, paying a whole drop inline while slots were already on their way: measured K=16 concurrent
  # admissions, 25 ms release/pull, 69-82 of 160 admissions evicted inline even with the pre-evictor
  # running. Now it first adopts ONE in-flight pre-eviction (`Lru.adopt_slot/0`, a CAS, so no two
  # admissions count the same slot) and waits, within the same budget, for that victim's exit. A
  # slot lost (the victim turned busy) or an offer whose coordinator is already gone falls back to
  # the walk. No `evicted` event: the pre-evictor already reported that victim as `pre_evicted`.
  defp adopted_slot?(deadline) do
    case Fathom.Shards.Lru.adopt_slot() do
      {:ok, shard_id, coordinator, ref} ->
        remaining = max(deadline - System.monotonic_time(:millisecond), 0)

        freed? =
          receive do
            {:DOWN, ^ref, :process, ^coordinator, :noproc} ->
              # Stale offer (its evictor was killed): drop it, it frees nothing for us.
              Fathom.Shards.Lru.withdraw_slot(shard_id, true)
              false

            {:DOWN, ^ref, :process, ^coordinator, reason} ->
              drain_down_result(reason) == :ok

            {:slot_lost, ^ref} ->
              false
          after
            remaining -> false
          end

        :erlang.demonitor(ref, [:flush])
        :erlang.unalias(ref)
        flush_slot_lost(ref)
        freed?

      :none ->
        false
    end
  end

  defp flush_slot_lost(ref) do
    receive do
      {:slot_lost, ^ref} -> :ok
    after
      0 -> :ok
    end
  end

  # The adoption spent part of the budget; the walk's first probe sees what remains. `true` when it
  # freed a slot, `:claimed` when every candidate it could not take was being evicted by someone
  # else, `false` otherwise.
  defp walk_for_room(deadline) do
    Fathom.Shards.Lru.lru_order(@max_evict_probes)
    |> Enum.filter(&shard_open?/1)
    |> prefer_clean()
    |> Enum.reduce_while(:none, fn shard_id, acc ->
      remaining = deadline - System.monotonic_time(:millisecond)

      cond do
        # Budget spent: stop probing and refuse fast (503) rather than block the checkout
        # stream on another tenant's slow flush. Any coordinator we already told to drain
        # frees its slot in the background; the LB's retry finds the room.
        remaining <= 0 ->
          {:halt, false}

        true ->
          case evict(shard_id, remaining) do
            :ok ->
              :telemetry.execute([:fathom, :shards, :evicted], %{count: 1}, %{
                shard_id: shard_id
              })

              {:halt, true}

            # Accepted the drain but its terminate (S3 flush) didn't finish within the
            # remaining budget: it's stopping in the background, so stop probing and 503
            # fast — the freed slot shows up on the next admission attempt.
            {:error, :exit_timeout} ->
              {:halt, false}

            {:error, :claimed} ->
              {:cont, if(acc == :other, do: :other, else: :claimed)}

            # Busy (connections checked out) or a drain failure — leave it, try the next.
            _ ->
              {:cont, :other}
          end
      end
    end)
    |> case do
      result when result in [true, :claimed] -> result
      _ -> false
    end
  end

  # Bounded-wait eviction primitive, used ONLY by the at-capacity admission path. Like
  # `drain(id, 0)` — the atomic evict-if-idle — but it waits at most `budget_ms` (the
  # remaining admission budget) for the coordinator to exit rather than drain/2's 30 s
  # safety net (expert review 2026-07-14 #7). On :exit_timeout the coordinator has already
  # accepted the drain and is stopping in the background — its terminate still runs the
  # full checkpoint + flush + drop + release (durability/lease untouched); admission just
  # stops waiting. Monitor/mailbox cleanup is shared with drain/2 via await_coordinator_exit
  # (expert review #41), so a bounded wait never leaks a monitor or a stale abort.
  # Slack over the probe's own budget so the ordinary path is resolved by the probe's timeout
  # rather than by the caller shutting it down.
  @evict_probe_grace_ms 250

  #
  # ONE SLOT, COUNTED ONCE (expert review 2026-10-21 rv6 F10). The inline admission path and the
  # background pre-evictor can pick the same victim. Both used to answer `:ok` for it: a victim
  # already gone answered `:ok` outright, and two probes draining one live coordinator both saw its
  # `:normal` DOWN. Each caller then counted the one freed slot, and an admission landed one shard
  # over the soft cap. Now a victim already gone is `{:error, :gone}` (we freed nothing), and the
  # probe holds an eviction claim (`Lru.claim_eviction/1`) for the whole drain: a victim another
  # probe is already dropping is `{:error, :claimed}`. Both route the inline path to its next
  # candidate. Public for the test.
  @doc false
  #
  # `offer?` (the pre-evictor only, expert review 2026-10-21 r7 #7): publish the slot this drain
  # will free so an admission at the cap can adopt it (`Lru.offer_slot/2`) instead of draining a
  # victim of its own. An inline admission's victim is never offered: its slot is already spoken for.
  @spec evict(String.t(), non_neg_integer(), boolean()) :: :ok | {:error, term()}
  def evict(shard_id, budget_ms, offer? \\ false) do
    case registry_lookup(shard_id) do
      {:error, :unavailable} = unavailable ->
        unavailable

      {:ok, []} ->
        {:error, :gone}

      {:ok, [{pid, _}]} ->
        # Probe from a SHORT-LIVED process, not the caller (expert review 2026-08-01 #34).
        #
        # `await_coordinator_exit/3`'s timeout branch peeks for a counterpart
        # `{:drain_aborted, pid}` with `after 0`, which can only consume one that has ALREADY
        # arrived. On the `:exit_timeout` branch the coordinator is by definition still alive
        # and has not yet acted on the drain cast, so the abort lands *after* the peek and is
        # never matched again — a later probe pins a different pid.
        #
        # That matters because of WHO calls this: `evicted_for_room?/0` runs eviction probing
        # inline in the admitting Filo stream process, with a 2s budget over up to 16
        # candidates, and a django-libsql WebSocket stream lives for hours. A coordinator
        # blocked in a legacy-mode renew PUT, a cold pull, or a settling flush will not dequeue
        # in 2s — so at-capacity nodes, where probing is the designed steady state, slowly
        # accumulated unmatched messages in exactly their longest-lived processes, invisible to
        # every metric.
        #
        # Running the monitor + wait in a task means the mailbox that can leak dies with the
        # probe. `Task.yield` + `shutdown` keeps the caller's own wait bounded, and the task is
        # unlinked so a probe crash cannot take the stream down with it.
        task =
          Task.Supervisor.async_nolink(Fathom.TaskSupervisor, fn ->
            if Fathom.Shards.Lru.claim_eviction(shard_id) do
              if offer?, do: Fathom.Shards.Lru.offer_slot(shard_id, pid)

              try do
                outcome = evict_claimed(pid, budget_ms)
                if offer?, do: Fathom.Shards.Lru.withdraw_slot(shard_id, outcome == :ok)
                outcome
              after
                # A no-op after the line above; it tells an adopter on a raise.
                if offer?, do: Fathom.Shards.Lru.withdraw_slot(shard_id, false)
                Fathom.Shards.Lru.release_eviction(shard_id)
              end
            else
              {:error, :claimed}
            end
          end)

        case Task.yield(task, budget_ms + @evict_probe_grace_ms) ||
               Task.shutdown(task, :brutal_kill) do
          {:ok, outcome} -> outcome
          _ -> {:error, :exit_timeout}
        end
    end
  end

  defp evict_budget_ms,
    do: Application.get_env(:fathom, :evict_budget_ms, @default_evict_budget_ms)

  # A coordinator already dead when we monitor it was freed by someone else (rv6 F10): the
  # `:noproc` DOWN of a local pid is in the mailbox when `monitor/1` returns.
  defp evict_claimed(pid, budget_ms) do
    ref = Process.monitor(pid)

    receive do
      {:DOWN, ^ref, :process, ^pid, :noproc} -> {:error, :gone}
    after
      0 ->
        Fathom.Shard.request_drain(pid, 0, self())
        await_coordinator_exit(pid, ref, budget_ms)
    end
  end

  # THE LOW-WATERMARK PRE-EVICTOR (perf review 2026-10-21 #14, user decision: headroom 1% of the
  # cap, minimum 16). At the cap, every admitted cold open used to pay a victim's WHOLE drop inline
  # — drain, `terminate/2`, the lock release (an S3 conditional DELETE round trip), plus a PUT when
  # the victim was dirty — before its own cold open began. A node sized from its fd budget sits at
  # the cap by design, so that was every reopen. Now, when an admission leaves the node within
  # `headroom` of the cap, one background task drops LRU idle shards until it is back below
  # `cap - headroom`, and admissions find a free slot.
  #
  # It reuses the inline path's machinery unchanged, so its safety is the inline path's: candidates
  # come from `Lru.lru_order/1` (busy shards filtered), clean before dirty (`prefer_clean/1`), and
  # `evict/2` is the atomic evict-if-idle — a shard holding a connection answers `:busy` and is left
  # alone, and a dirty one flushes in its `terminate/2` before it drops. The inline eviction stays as
  # the fallback for a burst that outruns the evictor. The trade (the user's): idle tenants are
  # dropped slightly before strictly necessary, so they pay their cold reopen a little sooner.
  #
  # Single-flight by a registered name, not a flag: the name dies with the task, so a crash cannot
  # leave the evictor "running" forever. Off for a cap too small to hold the headroom twice over
  # (tests and dev use caps of 1-2; pre-evicting there would empty the node), and with
  # `:pre_evict_headroom` set to 0.
  @pre_evict_name Fathom.Shards.PreEvictor
  @pre_evict_min_headroom 16
  # Each background eviction may wait this long for its victim's terminate (a dirty victim's flush).
  # Nothing waits on the evictor, so it is drain's safety net rather than the 2 s admission budget.
  @pre_evict_budget_ms 30_000
  # Victims drained at once per pass: each is an independent coordinator stop (its own DELETE), so a
  # burst of admissions is not refilled one round trip at a time.
  #
  # SCALED WITH THE DEFICIT (expert review 2026-10-21 r7 #7, user default Q3: up to 32). A fixed 8
  # drained about 8 / (drop latency) victims a second, ~300/s at a 25 ms DELETE, so a concurrent
  # admission burst outran it and every admission fell back to an inline eviction (measured K=16:
  # 160 of 160 inline before rv6 F10's claims, 69 of 160 after). A pass now drains
  # `min(excess, 32)` at once, `drain_all`'s shape (it uses 64). Dirty victims stay at the old 8,
  # and below the FlushGate cap, since each one flushes before it drops.
  @pre_evict_concurrency 32
  @pre_evict_dirty_concurrency 8
  # Skip candidates used within this long (expert review 2026-10-21 rv6 F10). Dropping a shard a
  # client touched a moment ago mostly buys an immediate cold reopen: evict-before-checkout churn.
  # The inline path ignores it; it needs room now. `:pre_evict_min_idle_ms`, 0 disables.
  @default_pre_evict_min_idle_ms 1_000

  @doc false
  # The headroom for a cap: `:pre_evict_headroom` (an integer, 0 = off), or `:auto` (the default) =
  # 1% of the cap, at least 16. 0 when the cap cannot hold twice the headroom. Public for the test.
  @spec pre_evict_headroom(pos_integer()) :: non_neg_integer()
  def pre_evict_headroom(cap) do
    headroom =
      case Application.get_env(:fathom, :pre_evict_headroom, :auto) do
        :auto -> max(div(cap, 100), @pre_evict_min_headroom)
        n when is_integer(n) and n >= 0 -> n
      end

    if headroom > 0 and cap > 2 * headroom, do: headroom, else: 0
  end

  # Called after an admitted open: one config read, one O(1) `Registry.count`, one `whereis`.
  defp maybe_pre_evict do
    with cap when is_integer(cap) <- max_open_shards(),
         true <- Fathom.Shards.Lru.enabled?(),
         headroom when headroom > 0 <- pre_evict_headroom(cap),
         true <- open_count() >= cap - headroom,
         nil <- Process.whereis(@pre_evict_name) do
      _ =
        Task.Supervisor.start_child(Fathom.TaskSupervisor, fn ->
          pre_evict(cap - headroom)
        end)
    end

    :ok
  catch
    # The task supervisor is down (shutdown): the inline fallback still admits correctly.
    :exit, _ -> :ok
  end

  defp pre_evict(low) do
    # A racing kick lost the name: the winner is already evicting.
    if register_pre_evictor(), do: pre_evict_pass(low)
  end

  defp register_pre_evictor do
    Process.register(self(), @pre_evict_name)
  rescue
    ArgumentError -> false
  end

  # Evict until the node is below `low`. Each pass takes up to `excess` candidates; a pass that
  # frees nothing (every candidate busy, or an empty Lru) ends the run — the next admission
  # re-kicks, so there is no spin.
  defp pre_evict_pass(low) do
    excess = open_count() - low + 1
    min_idle_ms = pre_evict_min_idle_ms()

    with true <- excess > 0,
         [_ | _] = victims <-
           Fathom.Shards.Lru.lru_order(
             max(@max_evict_probes, 2 * min(excess, @pre_evict_concurrency))
           )
           |> Enum.filter(&shard_open?/1)
           |> Enum.reject(&Fathom.Shards.Lru.touched_within?(&1, min_idle_ms))
           |> pre_evict_victims(min(excess, @pre_evict_concurrency)),
         freed when freed > 0 <- pre_evict_batch(victims) do
      pre_evict_pass(low)
    else
      _ -> :ok
    end
  end

  # Up to `n` victims, clean before dirty, at most `pre_evict_dirty_limit/0` of them dirty (each
  # dirty victim flushes, so it takes a FlushGate slot that tenants' own flushes also need).
  defp pre_evict_victims(candidates, n) do
    {clean, dirty} = Enum.split_with(candidates, &clean?/1)
    clean = Enum.take(clean, n)
    clean ++ Enum.take(dirty, min(n - length(clean), pre_evict_dirty_limit()))
  end

  defp pre_evict_dirty_limit do
    case Fathom.Shard.FlushGate.cap() do
      nil -> @pre_evict_dirty_concurrency
      cap -> max(1, min(@pre_evict_dirty_concurrency, cap - 1))
    end
  end

  defp pre_evict_min_idle_ms,
    do: Application.get_env(:fathom, :pre_evict_min_idle_ms, @default_pre_evict_min_idle_ms)

  defp pre_evict_batch(victims) do
    Fathom.TaskSupervisor
    |> Task.Supervisor.async_stream_nolink(victims, &pre_evict_one/1,
      max_concurrency: length(victims),
      timeout: @pre_evict_budget_ms + @evict_probe_grace_ms + 1_000,
      on_timeout: :kill_task,
      ordered: false
    )
    |> Enum.count(&match?({:ok, true}, &1))
  end

  # Only a CLEAN victim's slot is offered: it frees after a drop with no flush. A dirty victim's
  # flush + PUT can outlast an admission's 2 s budget, and an admission that adopted it would then
  # refuse where the walk would have found a clean victim.
  defp pre_evict_one(shard_id) do
    case evict(shard_id, @pre_evict_budget_ms, clean?(shard_id)) do
      :ok ->
        :telemetry.execute([:fathom, :shards, :pre_evicted], %{count: 1}, %{shard_id: shard_id})
        true

      _ ->
        false
    end
  end

  # Is this shard currently open on this node? Filters stale Lru rows (a coordinator that
  # already stopped without its `forget` having landed) so we don't count a no-op
  # `drain/2` on an already-gone shard as having freed a slot.
  # A dead partition reads as "not open": the row is not counted as a freed slot.
  defp shard_open?(shard_id), do: match?({:ok, [_ | _]}, registry_lookup(shard_id))

  # Stable partition: clean candidates first, then the rest, each in LRU order (expert review
  # 2026-10-17 #6).
  defp prefer_clean(candidates) do
    {clean, dirty} = Enum.split_with(candidates, &clean?/1)
    clean ++ dirty
  end

  # ETS-only read of "is this shard clean" (no GenServer.call on the admission path). Mirrors the
  # expression `Fathom.Shard.unflushed?/1` uses: the published flush watermark is current only if
  # its counter generation matches and the write count has not passed `flushed_through`. A missing
  # row is unknown, so it is NOT treated as clean.
  defp clean?(shard_id) do
    case :ets.lookup(Fathom.Admin.FlushWatermark, shard_id) do
      [{^shard_id, flushed_through, counter_gen, _flushed_at}] ->
        counter_gen == Fathom.Shard.WriteCounter.generation() and
          Fathom.Shard.WriteCounter.count(shard_id) <= flushed_through

      _ ->
        false
    end
  rescue
    ArgumentError -> false
  end

  # THE ONE REGISTRY READ for the shard-keyed paths (expert review 2026-10-12 #14). While a Registry
  # partition is down its ETS table is gone and `Registry.lookup/2` raises ArgumentError until the
  # partition restarts; only `open_count/0` and the coordinator's `registered?/1` used to survive
  # that, so checkout, drain, evict and stop crashed the caller (a Hrana stream 500, a failed
  # delete). `{:error, :unavailable}` is already retryable (503).
  #
  # MEASURED (Elixir 1.20, test/fathom/shards_open_count_test.exs): on a UNIQUE registry `lookup/2`
  # does NOT raise on a dead partition, it answers `[]` ("nobody here") for a key it simply cannot
  # see, and the open that follows then dies in `register_name` with `{:error, {:badarg, ...}}`. So
  # the panel's "rescue ArgumentError" alone would have fixed nothing here. `Registry.match/3` DOES
  # raise on the dead partition, so an empty `lookup` is re-confirmed with it. Hits (the hot
  # path) cost only the lookup; the confirm runs on a miss, i.e. a cold open or an already-cold
  # drain/stop, which are far heavier than one extra ETS select.
  defp registry_lookup(shard_id, live? \\ false) do
    case maybe_alive(Registry.lookup(@registry, shard_id), live?) do
      [] -> {:ok, maybe_alive(Registry.match(@registry, shard_id, :_), live?)}
      found -> {:ok, found}
    end
  rescue
    ArgumentError -> {:error, :unavailable}
  end

  # The Registry partition removes a dead pid's entry ASYNCHRONOUSLY (it handles the EXIT as a
  # message), and neither `lookup/2` nor `match/3` filters that window: a coordinator that had just
  # crashed came back from `ensure/1` as a dead pid and the caller's first call exited `:noproc`
  # (CI 2026-10-15, seed 906875). Filtering EVERY lookup with `Process.alive?/1` was tried (d3e5fc0b)
  # and reverted (c8298047): liveness of another process is a signal round trip, and it cost
  # same_shard_checkout_per_s -47%. So the check runs only where the hot path is not: the public
  # `ensure/1` and the checkout RETRY (a first attempt that hit a dead pid returns `:unavailable`,
  # which `retry_checkout?/1` retries). A dead entry is "nobody here"; the open that follows
  # replaces it (`register_name` evicts a dead registrant).
  defp maybe_alive(entries, false), do: entries

  defp maybe_alive(entries, true),
    do: Enum.filter(entries, fn {pid, _} -> Process.alive?(pid) end)

  # Every `{shard_id, pid}` registered on this node. If a partition is down the select raises, so
  # fall back to the supervisor's children (they ARE the coordinators) with the id resolved lazily
  # from the coordinator itself (`coordinator_id/1`), keeping `drain_all` able to drain the node.
  defp registered_coordinators do
    Registry.select(@registry, [{{:"$1", :"$2", :_}, [], [{{:"$1", :"$2"}}]}])
  rescue
    ArgumentError ->
      for {_, pid, _, _} <- DynamicSupervisor.which_children(@supervisor),
          is_pid(pid),
          do: {nil, pid}
  end

  # `nil` when the coordinator is dead or does not answer within 5 s: the caller counts that shard as
  # not drained rather than letting the exit take down the drain (expert review 2026-10-12 #36).
  defp coordinator_id(pid) do
    :sys.get_state(pid, 5_000).id
  catch
    :exit, _ -> nil
  end

  # The limiter call needs the same exit protection the directory read below has
  # (expert review #28): the limiter's own backpressure model is mailbox saturation,
  # which is exactly when GenServer.call starts exiting :timeout — and a limiter
  # crash/restart window exits :noproc. Un-caught, those exits crashed the whole open
  # path (Hrana stream 500s) under precisely the novel-shard spray the limiter exists
  # to absorb, with each saturated caller pinning its connection 5 s. Fail CLOSED
  # (refused) on an exit: under a spray, refusing is the limiter doing its job; a
  # crashed limiter recovering for a few ms refusing a genuinely novel mint is the
  # cheap direction (existing shards never reach this call).
  defp limiter_refused?(shard_id) do
    match?({:error, _}, Fathom.Shards.NovelLimiter.allow(shard_id))
  catch
    :exit, _ -> true
  end

  # The directory read fails OPEN (treat as known): the data path never blocks on or fails
  # because of Postgres (the Recorder principle) — an outage disables the limiter, it never
  # refuses real traffic. An existing-but-never-recorded shard costs one token; the bucket
  # absorbs it.
  defp known_to_directory?(shard_id) do
    match?({:ok, _}, Fathom.Directory.get(shard_id))
  rescue
    _ -> true
  catch
    :exit, _ -> true
  end

  # Soft cap: `Registry.count` is O(1) and a couple of concurrent opens may overshoot
  # by the concurrency — fine, since the cap sits below the hard fd limit with headroom.
  defp at_capacity? do
    case max_open_shards() do
      :infinity -> false
      cap when is_integer(cap) -> open_count() >= cap
    end
  end

  defp max_open_shards, do: Application.get_env(:fathom, :max_open_shards, :infinity)

  @doc """
  How many shard coordinators are open on this node, right now.

  `Registry.count/1` is O(1) (it sums the partitions' `:ets.info(_, :size)`), which is what makes
  it usable from a per-shard decision. Added for expert review 2026-08-26 #13b: the heartbeat-lapse
  revalidation jitter has to be derived from the POPULATION being spread, and this module already
  owns the registry that knows it.

  A soft, instantaneous read — a concurrent open or stop moves it. Every caller so far wants an
  order of magnitude, not an exact count.

  It never raises. When a Registry partition has just died (its ETS table goes with it, and
  `Registry.count/1` then raises on the missing table until the partition restarts), it falls back to
  the coordinator supervisor's child count. Before that, the admission check (`at_capacity?/0`) raised
  in that window, so every shard open on the node failed until the partition came back (CI run
  38106971382, an ArithmeticError from `0 + :undefined` inside `Registry.count/1`).
  """
  @spec open_count() :: non_neg_integer()
  def open_count do
    Registry.count(@registry)
  rescue
    _ in [ArithmeticError, ArgumentError] -> count_children_active(@supervisor)
  end

  # `DynamicSupervisor.count_children/1` EXITS `:noproc` while the supervisor is down (a data-plane
  # restart): the gauge answers 0, which is true — no coordinator is open — instead of raising into
  # the telemetry poller (expert review 2026-11-07 #77). Public for the test, which names a
  # supervisor that does not exist.
  @doc false
  @spec count_children_active(GenServer.server()) :: non_neg_integer()
  def count_children_active(supervisor) do
    DynamicSupervisor.count_children(supervisor).active
  catch
    :exit, _ -> 0
  end

  defp start(shard_id) do
    case DynamicSupervisor.start_child(@supervisor, {Fathom.Shard, shard_id}) do
      {:ok, pid} -> {:ok, pid}
      # The Registry `:via` name wins the race when two callers start at once.
      {:error, {:already_started, pid}} -> {:ok, pid}
      {:error, _} = error -> error
    end
  end
end
