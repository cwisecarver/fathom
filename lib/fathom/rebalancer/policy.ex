defmodule Fathom.Rebalancer.Policy do
  @moduledoc """
  The rebalance decision — pure functions from load samples to proposed shard moves. No
  DB, no side effects: the orchestrator (`Fathom.Rebalancer.RebalanceJob`) fetches the
  inputs and executes the output.

  ## The hot rule (the `--hotspots` finding, encoded)

  A shard is a **hot candidate** when its current query rate clears the bar, where the bar
  is an **absolute q/s floor** if one is configured, else **`p99_multiple × fleet-p99`** —
  never `K × median` (at fleet scale the cold tail pulls the median to ~0, so a median
  multiple flags hundreds; p99-relative and absolute floors stay tight). The p99-relative
  bar self-scales: a uniform fleet has p99≈max so `mult × p99` flags nothing (no false
  hotspot); a sharp Zipf head has a low p99 so the head clears it.

  The **fleet p99 is supplied by the orchestrator** (`:fleet_p99` — the TRUE pooled-distribution
  p99 of the fleet's per-shard q/s, from the live nodes' merged q/s histograms; see
  `Fathom.Rebalancer.Nodes.fleet_p99/2`). This is what makes it genuinely fleet-relative (finding
  #2): computing p99 from the truncated top-N *head* the reporter publishes gives a
  systematically high bar that under-flags. When the orchestrator supplies `:fleet_p99` but it's
  `nil` (below the sample floor / no data), the policy makes **no** p99-relative move rather than
  falling back to the head percentile #2 removed (finding #4). Only a *direct* caller that passes
  no `:fleet_p99` at all uses the legacy `mult × percentile(samples, 99)` over the full
  distribution it supplied (interpolating, so a small-N sharp head isn't pinned to the max).

  ## Anti-flap + safety

  - **Confirm windows:** a candidate must clear the bar in ≥ `confirm_windows` recent
    samples before it's moved — a one-window spike doesn't trigger a move.
  - **Cooldown:** a shard pinned within `cooldown_ms` is skipped, so a shard isn't
    ping-ponged.
  - **Improvement guard:** a move is proposed only if the target's *post-move* load stays
    below the source's *current* load — otherwise the move just relocates the hotspot.
    A uniformly-loaded fleet (nowhere better to put it) yields no moves.
  - **Affinity (Phase 2 C):** among viable targets whose load is within `band × q` of the
    least-loaded (`q` = the load being moved), prefer one that already holds the shard warm — an A2
    replica of it (`:warm_locations`) — a cheap peer-pull instead of a full cold S3 pull. The band
    is anchored to the coldest option, so affinity never lands more than `band × q` worse
    (post-move) than the best available balance.
  - **max_moves:** at most N moves per tick (default 1), hottest first, one shard per
    target per tick — moves are deliberate and re-evaluated against fresh samples next
    tick.

  - **Lifecycle:** `:ineligible` (a `MapSet` of shard ids) are never proposed. The orchestrator
    fills it with shards that are not `active` (suspended, deleted, quarantined, mid-migration) or
    have a `ShardMigrationJob`/`RevertJob` in flight — handing off a tenant that is being erased,
    suspended or migrated pins an LB override for it and drains a shard that must not serve
    (expert review 2026-10-10 #27).
  - **Draining nodes are not targets:** `:draining_nodes` (a `MapSet` of node keys publishing
    `draining: true`) are excluded from the target set only (expert review 2026-11-07 #56) — a node
    in `drain_all` sheds its shards, so it reads as the least loaded and the policy would favour it.

  Config (all overridable via `opts`): `:floor` (absolute q/s, default from
  `:rebalance_hot_qps_floor`, nil ⇒ p99-relative), `:p99_multiple` (20), `:confirm_windows`
  (2), `:cooldown_ms` (300_000), `:max_moves` (1).

  ## Trust assumption (expert review #17)

  The hot decision trusts `q_per_s`, a signal a tenant fully controls from the data path. So
  enabling the rebalancer (`REBALANCER_ENABLED`) presumes the Hrana trust boundary is
  enforced — the network boundary (LB-only reachability, the default posture) or
  `HRANA_AUTH=required`. Without it, an LB-reachable caller could drive a shard they don't
  own over the bar to induce a handoff (a brief drain blip on the victim). The anti-flap
  guards above bound the abuse, but the boundary is the defense, not the policy.
  """

  alias Fathom.Rebalancer.Stats

  @type move :: %{
          shard_id: String.t(),
          from_node: String.t(),
          to_node: String.t(),
          q_per_s: float(),
          threshold: float(),
          reason: String.t()
        }

  @typedoc """
  A hot candidate the policy did NOT move, with the first guard that declined it (admin
  observability, expert review 2026-10-15 #13). `guard` is one of `:not_backend`, `:cooldown`,
  `:ineligible`, `:unconfirmed`, `:no_improving_target`, `:max_moves`.
  """
  @type decline :: %{
          shard_id: String.t(),
          node_key: String.t(),
          q_per_s: float(),
          guard:
            :not_backend
            | :cooldown
            | :ineligible
            | :unconfirmed
            | :no_improving_target
            | :max_moves
        }

  @doc """
  Proposes moves from `samples` (a short recent history), the current `overrides` (for
  cooldown), and the `backends` set (`%{node_key => address}`, the candidate targets).
  Returns `{moves, declined}`: the moves (`[]` when nothing is safely worth moving), plus the hot
  candidates that were NOT moved, each tagged with the first guard that declined it. Only
  candidates that cleared the hot bar are reported (a cold shard is not a "decline"). Pure.

  The caller that only wants the moves takes `elem(0)`; recording the declines cannot change a
  decision because this one function is the whole policy.
  """
  @spec propose_traced([map()], [map()], %{optional(String.t()) => String.t()}, keyword()) ::
          {[move()], [decline()]}
  def propose_traced(samples, overrides, backends, opts \\ []) do
    floor = Keyword.get(opts, :floor, Application.get_env(:fathom, :rebalance_hot_qps_floor))
    fleet_p99 = Keyword.get(opts, :fleet_p99)
    # Whether the ORCHESTRATOR is driving detection with a fleet p99 (the key is present even
    # when the value is nil below the sample floor). In that mode a nil p99 means "no trustworthy
    # bar → make no p99-relative move" — NOT a fall-through to the truncated-head percentile that
    # #2 removed (review #4). Absent key ⇒ a direct/test caller passing the full distribution,
    # where the interpolating head percentile is correct.
    fleet_mode? = Keyword.has_key?(opts, :fleet_p99)
    mult = Keyword.get(opts, :p99_multiple, cfg(:rebalance_p99_multiple, 20)) / 1.0
    confirm = Keyword.get(opts, :confirm_windows, cfg(:rebalance_confirm_windows, 2))
    cooldown_ms = Keyword.get(opts, :cooldown_ms, cfg(:rebalance_cooldown_ms, 300_000))
    max_moves = Keyword.get(opts, :max_moves, cfg(:rebalance_max_moves, 1))
    warm_locations = Keyword.get(opts, :warm_locations, %{})
    band = Keyword.get(opts, :locality_band, cfg(:rebalance_locality_band, 0.5)) / 1.0
    alive_nodes = Keyword.get(opts, :alive_nodes)
    # Nodes that publish `draining: true` (expert review 2026-11-07 #56): never a handoff TARGET.
    draining_nodes = Keyword.get(opts, :draining_nodes, MapSet.new())
    # Shards the orchestrator found ineligible to move (not `active`, or a migration/revert in
    # flight) — expert review 2026-10-10 #27. Pure here: the DB lookups live in `RebalanceJob`.
    ineligible = Keyword.get(opts, :ineligible, MapSet.new())
    now = Keyword.get(opts, :now, DateTime.utc_now())

    latest = latest_per_shard(samples)
    rates = latest |> Map.values() |> Enum.map(& &1.q_per_s)
    threshold = hot_threshold(floor, mult, fleet_p99, fleet_mode?, rates)
    node_load = node_load(latest)
    cooling = cooling_shards(overrides, now, cooldown_ms)
    backend_keys = Map.keys(backends)
    # Only a node that's actually reporting is a viable handoff TARGET (review 2026-07-09 #1):
    # a silent/dead backend reads as load 0.0 (the most attractive target) but pinning to it
    # would be unavailable + immediately reconciled. The SOURCE filter stays `backend_keys`
    # (a hot shard's current node is inherently reporting).
    target_keys = target_keys(backend_keys, alive_nodes, draining_nodes)

    hot =
      latest
      |> Map.values()
      |> Enum.filter(&(&1.q_per_s >= threshold and threshold > 0.0))

    # Each guard is the same pure filter the chain always applied, in the same order; a declined
    # candidate is recorded against the FIRST guard that rejected it.
    {candidates, declined} =
      {hot, []}
      |> guard(:not_backend, &(&1.node_key in backend_keys))
      |> guard(:cooldown, &(&1.shard_id not in cooling))
      |> guard(:ineligible, &(not MapSet.member?(ineligible, &1.shard_id)))
      |> guard_confirmed(samples, threshold, confirm)

    # Hottest first, tie-broken by shard_id for a canonical (not iteration-order) choice (#18).
    sorted = Enum.sort_by(candidates, &{-&1.q_per_s, &1.shard_id})

    {moves, plan_declined} =
      plan_moves(sorted, node_load, target_keys, threshold, max_moves, warm_locations, band)

    {moves, Enum.map(declined ++ plan_declined, &decline_entry/1)}
  end

  defp guard({kept, declined}, name, keep?) do
    {pass, fail} = Enum.split_with(kept, keep?)
    {pass, declined ++ Enum.map(fail, &{name, &1})}
  end

  defp decline_entry({guard, s}),
    do: %{shard_id: s.shard_id, node_key: s.node_key, q_per_s: s.q_per_s, guard: guard}

  # The viable target set: reporting nodes only, minus the draining ones. nil / empty alive ⇒ don't
  # filter (fail-open — the beat mechanism may be nascent, and the reconciler also fails open on an
  # empty alive set).
  #
  # A DRAINING NODE IS NOT A TARGET (expert review 2026-11-07 #56). `drain_all` publishes
  # `draining: true` on the node's beat and then sheds every shard, so a draining node is the LEAST
  # loaded node in the fleet — exactly what `best_target/5` prefers — and it is about to stop. The
  # handoff pinned the hottest shard to it, flipped the LB, and the source's drain left that shard
  # effectively unserved until the pin was reverted. Applied to the TARGET set only: the SOURCE
  # filter stays `backend_keys` and the orchestrator's dead-pin reconciler keeps its own `alive`
  # (excluding draining nodes there would unpin shards a draining node is still serving
  # cooperatively).
  defp target_keys(backend_keys, alive, draining) do
    reporting =
      cond do
        is_nil(alive) -> backend_keys
        MapSet.size(alive) == 0 -> backend_keys
        true -> Enum.filter(backend_keys, &MapSet.member?(alive, &1))
      end

    Enum.reject(reporting, &MapSet.member?(draining, &1))
  end

  # max_moves ≤ 0 means "make no moves" — short-circuit before the reduce, which otherwise
  # appended one move and only then checked the bound (#18).
  defp plan_moves(hot, _node_load, _keys, _threshold, max_moves, _warm, _band)
       when max_moves <= 0,
       do: {[], Enum.map(hot, &{:max_moves, &1})}

  # Walk the hot shards (hottest first), assigning each to the best viable target, updating a
  # running projected node-load so we don't pile several onto one target in a single tick.
  # Stops at max_moves.
  defp plan_moves(hot, node_load, backend_keys, threshold, max_moves, warm_locations, band) do
    {moves, _load, declined} =
      Enum.reduce_while(hot, {[], node_load, []}, fn s, {moves, load, declined} ->
        warm_nodes = Map.get(warm_locations, s.shard_id, MapSet.new())

        case best_target(s, load, backend_keys, warm_nodes, band) do
          nil ->
            {:cont, {moves, load, [{:no_improving_target, s} | declined]}}

          target ->
            move = %{
              shard_id: s.shard_id,
              from_node: s.node_key,
              to_node: target,
              q_per_s: s.q_per_s,
              threshold: threshold,
              reason:
                "hot #{Float.round(s.q_per_s / 1, 1)} q/s ≥ #{Float.round(threshold / 1, 1)} q/s"
            }

            # Reflect the move in the running load so the next hot shard sees the target
            # heavier and the source lighter.
            load =
              load
              |> Map.update(target, s.q_per_s, &(&1 + s.q_per_s))
              |> Map.update(s.node_key, 0.0, &max(&1 - s.q_per_s, 0.0))

            new_moves = [move | moves]

            if length(new_moves) >= max_moves,
              do: {:halt, {new_moves, load, declined}},
              else: {:cont, {new_moves, load, declined}}
        end
      end)

    # Hot candidates the walk never reached (halted at max_moves) are declined by that cap.
    visited =
      MapSet.new(Enum.map(moves, & &1.shard_id) ++ Enum.map(declined, &elem(&1, 1).shard_id))

    unvisited = for s <- hot, not MapSet.member?(visited, s.shard_id), do: {:max_moves, s}

    {Enum.reverse(moves), Enum.reverse(declined) ++ unvisited}
  end

  # Pick a handoff target among the backends other than the source whose POST-move load stays
  # below the source's current load (the improvement guard — else we'd just move the hotspot).
  # nil when no target improves balance (uniform fleet).
  #
  # Affinity (Phase 2 C): among the viable targets within a load BAND of the least-loaded
  # (`least + band × (from_load − least)`), prefer one that already has the shard warm
  # (`warm_nodes`) — a cheap 304 handoff instead of a full S3 pull. The band keeps affinity
  # from ever picking a materially-more-loaded target, so balance still improves; outside it,
  # or with no warm target, it's strict least-loaded (tie-broken by node_key, #18).
  defp best_target(sample, node_load, backend_keys, warm_nodes, band) do
    from = sample.node_key
    from_load = Map.get(node_load, from, sample.q_per_s)

    viable =
      backend_keys
      |> Enum.reject(&(&1 == from))
      |> Enum.map(&{&1, Map.get(node_load, &1, 0.0)})
      |> Enum.filter(fn {_t, t_load} -> t_load + sample.q_per_s < from_load end)

    case viable do
      [] ->
        nil

      _ ->
        {_, least} = Enum.min_by(viable, fn {_t, l} -> l end)
        # The affinity ceiling is anchored to the least-loaded viable node + a fraction of the
        # load being MOVED — NOT to `from_load`. Anchoring to from_load ballooned the band on a
        # hot source and admitted a warm target that ended up the new hotspot, hotter than the
        # source became (review 2026-07-09 #3). Now affinity prefers a warm target only when it
        # is within `band × q` of the coldest option, so it never lands more than band×q worse
        # (post-move) than the best available balance.
        ceiling = least + band * sample.q_per_s

        warm_within =
          Enum.filter(viable, fn {t, l} -> l <= ceiling and MapSet.member?(warm_nodes, t) end)

        chosen = if warm_within == [], do: viable, else: warm_within
        {target, _load} = Enum.min_by(chosen, fn {t, l} -> {l, t} end)
        target
    end
  end

  # The hot bar, in precedence order (findings #2/#4):
  #   1. an absolute floor if configured (the recommended prod config);
  #   2. else `mult × fleet_p99` when the orchestrator supplies a usable fleet-wide p99 (the true
  #      pooled percentile the reporters' merged histograms give — Nodes.fleet_p99/2);
  #   3. else, IN FLEET MODE with no usable p99 (below the sample floor / no data): NO p99 bar —
  #      return 0.0 so the `q_per_s >= threshold and threshold > 0.0` filter flags nothing. This
  #      deliberately does NOT fall back to the truncated-head percentile (#4): that head-only
  #      p99 was systematically too high AND computed over the top-N head #2 set out to avoid.
  #      Prod should configure an absolute floor for such a fleet.
  #   4. else (direct/test caller, no :fleet_p99 supplied): the legacy `mult ×
  #      percentile(samples, 99)` over the full distribution the caller passed (interpolating, so
  #      a small-N sharp head isn't pinned to max).
  defp hot_threshold(floor, _mult, _fleet_p99, _fleet?, _rates)
       when is_number(floor) and floor > 0,
       do: floor / 1.0

  defp hot_threshold(_floor, mult, fleet_p99, _fleet?, _rates)
       when is_number(fleet_p99) and fleet_p99 > 0,
       do: mult * fleet_p99

  defp hot_threshold(_floor, _mult, _fleet_p99, true, _rates), do: 0.0

  defp hot_threshold(_floor, mult, _fleet_p99, false, rates),
    do: mult * Stats.percentile(rates, 99)

  # Anti-flap (finding #9): a candidate must clear the bar in ≥ confirm DISTINCT windows on
  # its CURRENT serving node. Filtering to `candidate.node_key` stops an LB remap (where the
  # same shard_id is reported by both the old and new serving node) from double-counting one
  # hot window across nodes to reach `confirm`; de-duping by `sampled_at` counts windows, not
  # rows. (Recency is already bounded by the caller's read horizon; the latest-rate filter in
  # propose_traced/4 ensures the shard is still hot right now.)
  #
  # ONE pass over `samples` builds the distinct-window count per `{shard_id, node_key}`, and each
  # candidate is then a map lookup. This used to filter the whole sample list once per candidate:
  # O(candidates x samples) every minute on the Oban leader (2026-12-07 perf review #16). The index
  # is built only when a candidate survived the earlier guards, so a tick with nothing hot pays
  # nothing. Same answer as the per-candidate filter: a window counts when its own row clears the
  # threshold, windows are de-duplicated by `sampled_at`, and the node match is on the pair.
  defp guard_confirmed({[], _declined} = acc, _samples, _threshold, _confirm), do: acc

  defp guard_confirmed(acc, samples, threshold, confirm) do
    windows = confirmed_windows(samples, threshold)

    guard(acc, :unconfirmed, fn c ->
      Map.get(windows, {c.shard_id, c.node_key}, 0) >= confirm
    end)
  end

  defp confirmed_windows(samples, threshold) do
    samples
    |> Enum.reduce(%{}, fn s, acc ->
      if s.q_per_s >= threshold do
        Map.update(
          acc,
          {s.shard_id, s.node_key},
          MapSet.new([s.sampled_at]),
          &MapSet.put(&1, s.sampled_at)
        )
      else
        acc
      end
    end)
    |> Map.new(fn {key, windows} -> {key, MapSet.size(windows)} end)
  end

  # Newest sample per shard (current rate + serving node).
  defp latest_per_shard(samples) do
    samples
    |> Enum.sort_by(& &1.sampled_at, {:desc, DateTime})
    |> Enum.reduce(%{}, fn s, acc -> Map.put_new(acc, s.shard_id, s) end)
  end

  defp node_load(latest) do
    latest
    |> Map.values()
    |> Enum.reduce(%{}, fn s, acc -> Map.update(acc, s.node_key, s.q_per_s, &(&1 + s.q_per_s)) end)
  end

  defp cooling_shards(overrides, now, cooldown_ms) do
    for o <- overrides, cooling?(o, now, cooldown_ms), into: MapSet.new(), do: o.shard_id
  end

  # A nil/absent updated_at can't happen on a persisted row (timestamps always set it), but
  # guard it (#18): a nil would crash DateTime.diff and drop the whole tick. Treat it as
  # cooling (conservative — don't move a shard whose pin time is unknown).
  defp cooling?(o, now, cooldown_ms) do
    case Map.get(o, :updated_at) do
      nil -> true
      ts -> DateTime.diff(now, ts, :millisecond) < cooldown_ms
    end
  end

  defp cfg(key, default), do: Application.get_env(:fathom, key, default)
end
