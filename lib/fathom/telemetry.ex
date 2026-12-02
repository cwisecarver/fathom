defmodule Fathom.Telemetry do
  @moduledoc """
  Cluster-phase observability (S5).

  - Defines `Telemetry.Metrics` over the `:telemetry` events the shard / lease / checkout paths
    emit (cold-open latency, lease churn = the per-node S3 lease RPS, self-fence/split-brain
    signal, active-shard count, checkout outcomes). Wire a reporter (Prometheus / StatsD /
    OTLP) to `metrics/0` to export them — see `docs/runbooks/cluster.md`.
  - Runs a `telemetry_poller` that gauges the active-shard coordinator count on this node.
  - Bridges the `Fathom.Shards.checkout` `:telemetry.span` to an **OpenTelemetry trace span**
    (so a cold checkout shows its cold-open cost in traces). The bridge attach is gated by
    `:otel_spans`, which defaults **off** and is set true by `config/runtime.exs` only when
    `OTEL_EXPORTER_OTLP_ENDPOINT` configures a real exporter — without a collector the
    handlers built full recording spans on every checkout and exported them to nothing
    (expert review 2026-07-23 #3).

  Metrics stay on `Telemetry.Metrics` because OpenTelemetry's BEAM metrics SDK is still
  experimental; traces use OpenTelemetry.
  """
  use Supervisor

  import Telemetry.Metrics

  @otel_handler "fathom-otel-checkout-span"
  # `get_application_tracer/1` auto-creates the tracer for this app; no registration needed.
  @tracer_id :fathom

  def start_link(arg), do: Supervisor.start_link(__MODULE__, arg, name: __MODULE__)

  @impl true
  def init(_arg) do
    if otel_spans?(), do: attach_otel_span_bridge()

    children =
      [
        {:telemetry_poller,
         measurements:
           Fathom.Telemetry.Poll.wrap([
             {__MODULE__, :measure_active_shards, []},
             {Fathom.Admin.Measurements, :connections, []},
             {Fathom.Admin.Measurements, :vm_limits, []},
             {Fathom.Admin.Measurements, :durability, []},
             {Fathom.Admin.Measurements, :disk, []},
             {Fathom.Admin.Measurements, :replication, []},
             {Fathom.Admin.Measurements, :flush_gate, []},
             {Fathom.Admin.Measurements, :schedulers, []},
             {Fathom.Admin.Measurements, :memory_breakdown, []},
             {Fathom.Admin.Measurements, :host, []},
             {Fathom.Admin.Measurements, :recorder, []},
             {Fathom.Admin.LeaseHealth, :measure, []},
             {Fathom.Shard.Replication.LagGauge, :measure, []}
           ]),
         period: 10_000,
         name: Fathom.ShardPoller}
      ] ++ oban_poller() ++ prometheus_children()

    Supervisor.init(children, strategy: :one_for_one)
  end

  # The Oban control-plane health gauges (expert review #18) are the ONE measurement that queries
  # Postgres, so they run on their own slower poller and only when the observability layer is on
  # (Fathom.Admin.enabled?, off in test) — the fast 10s shard poller stays Postgres-free, and no
  # poller touches the DB in test / when metrics are off. Every node polls the shared oban_jobs
  # table (redundant but robust): if cron leadership wedges, live nodes still surface the growing
  # queue depth + cron staleness.
  defp oban_poller do
    if Fathom.Admin.enabled?() do
      [
        {:telemetry_poller,
         measurements: Fathom.Telemetry.Poll.wrap([{Fathom.Admin.Measurements, :oban_health, []}]),
         period: 30_000,
         name: Fathom.ObanPoller}
      ]
    else
      []
    end
  end

  # In-process Prometheus reporter over metrics/0 — the metrics layer the admin dashboard reads
  # (in-process) and any external Prometheus/Grafana scrapes. Gated with the rest of the admin
  # observability layer (Fathom.Admin.enabled?, off in test). Named :fathom_metrics so the
  # collector and the /metrics endpoint target it via TelemetryMetricsPrometheus.Core.scrape/1.
  defp prometheus_children do
    if Fathom.Admin.enabled?(), do: reporter_children(), else: []
  end

  @doc """
  The Prometheus reporters over `metrics/0`: `TelemetryMetricsPrometheus.Core` for everything
  except the per-query distributions, which `Fathom.Telemetry.FastHistogram` records lock-free
  (Core's one-key-per-metric insert cost 28% of node query throughput; perf review 2026-10-01
  #14). Public so the scale harness runs exactly what production runs. Read both with `scrape/0`.
  """
  @spec reporter_children() :: [Supervisor.child_spec() | {module(), keyword()}]
  def reporter_children do
    all = metrics()
    fast_hist = Enum.filter(all, &Fathom.Telemetry.FastHistogram.handles?/1)
    fast_count = Enum.filter(all, &Fathom.Telemetry.FastCounter.handles?/1)
    core = all -- (fast_hist ++ fast_count)

    [
      {TelemetryMetricsPrometheus.Core, metrics: core, name: :fathom_metrics},
      {Fathom.Telemetry.FastHistogram, metrics: fast_hist},
      {Fathom.Telemetry.FastCounter, metrics: fast_count}
    ]
  end

  @doc """
  The full Prometheus exposition: Core's metrics plus the `FastHistogram` and `FastCounter` ones. Raises (like
  `TelemetryMetricsPrometheus.Core.scrape/1`) when the reporters are not running.
  """
  @spec scrape() :: String.t()
  def scrape do
    IO.iodata_to_binary([
      TelemetryMetricsPrometheus.Core.scrape(:fathom_metrics),
      Fathom.Telemetry.FastHistogram.render(),
      Fathom.Telemetry.FastCounter.render()
    ])
  end

  @doc """
  `Telemetry.Metrics` over the cluster events. Pass this to a reporter
  (`TelemetryMetricsPrometheus`, `TelemetryMetricsStatsd`, a `ConsoleReporter`, ...) to export.
  """
  def metrics do
    Enum.concat([
      shard_metrics(),
      rebalancer_metrics(),
      dashboard_metrics(),
      page_worthy_metrics(),
      unexported_sweep_metrics()
    ])
  end

  # Shard open/flush/storage/replication/lease/migration events: everything above the rebalancer section.
  defp shard_metrics do
    [
      distribution("fathom.shard.cold_open.duration",
        event_name: [:fathom, :shard, :cold_open],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:warm],
        reporter_options: [buckets: [1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000]],
        description: "Shard cold-open latency (tag warm: local file present vs pulled from S3)"
      ),
      # How soon an idle-dropped shard is opened again (expert review 2026-10-01 #10): the number
      # `:shard_idle_ms` should be set from. Mass in the low buckets means the idle timeout is
      # buying churn; mass near 1 h means it is doing its job.
      distribution("fathom.shard.reopen.gap_ms",
        event_name: [:fathom, :shard, :reopen],
        measurement: :gap_ms,
        reporter_options: [
          buckets: [1_000, 5_000, 15_000, 30_000, 60_000, 120_000, 300_000, 600_000, 1_800_000]
        ],
        description: "Time from an idle drop to the shard's next cold open, ms"
      ),
      # The pre-PUT intent write + fsync that gates every S3 flush PUT's first byte (expert review
      # 2026-10-20-2027 #21). Decides whether overlapping it with the body upload is worth building.
      distribution("fathom.shard.flush.pre_put.duration",
        event_name: [:fathom, :shard, :flush, :pre_put],
        measurement: :duration,
        unit: {:native, :millisecond},
        reporter_options: [buckets: [0.25, 0.5, 1, 2, 5, 10, 25, 50, 100]],
        description:
          "Time the pre-PUT intent (sidecar pwrite + fsync + ownership recheck) holds an S3 flush PUT, ms. p50 under 1 ms means overlapping it with the body is not worth building"
      ),
      # Local retention after a clean durable drop (expert review 2026-10-20-2027 #22). Untagged
      # beyond the bounded discard reason — never the shard id.
      counter("fathom.shard.retained.discarded.count",
        event_name: [:fathom, :shard, :retained, :discarded],
        tags: [:reason],
        description:
          "Retained clean copies deleted on reopen because the stored lineage moved on (another node wrote) — the copy is pulled instead. A high rate relative to warm opens means retention is mostly paying disk for shards that come back elsewhere"
      ),
      counter("fathom.shard.retained.evicted.count",
        event_name: [:fathom, :shard, :retained, :evicted],
        description:
          "Retained clean copies evicted (LRU by bytes) to stay under :shard_retain_local_bytes"
      ),
      sum("fathom.shard.retained.evicted.bytes",
        event_name: [:fathom, :shard, :retained, :evicted],
        measurement: :bytes,
        description: "Bytes of retained clean copies evicted under the node retention budget"
      ),
      # Pooled-handle reuse rate (expert review 2026-10-01 perf #19/#24). Tagged by result only
      # (:hit | :miss), never by shard.
      counter("fathom.shard.pool_take.count",
        event_name: [:fathom, :shard, :pool_take],
        tags: [:result],
        description: "Connection-pool takes on a stream open, by hit/miss"
      ),
      # A yielded lock wait retried from the BEAM (expert review 2026-10-20-2027 #13), one event
      # per wait episode. Tagged by kind (:step | :prepare) and result (:ok | :busy), never by
      # shard. `oversleep_us` is actual minus requested sleep summed over the episode's timed-out
      # waits: a large value means BEAM timers are late (see the timers-stall-during-dirty-NIF
      # note), not that the lock was held.
      counter("fathom.shard.busy_retry.count",
        event_name: [:fathom, :shard, :busy_retry],
        tags: [:kind, :result],
        description: "Lock waits retried from the BEAM after the busy handler yielded"
      ),
      sum("fathom.shard.busy_retry.attempts",
        event_name: [:fathom, :shard, :busy_retry],
        measurement: :attempts,
        tags: [:kind, :result],
        description: "Re-steps spent in yielded lock waits"
      ),
      distribution("fathom.shard.busy_retry.wait_us",
        event_name: [:fathom, :shard, :busy_retry],
        measurement: :wait_us,
        tags: [:kind, :result],
        reporter_options: [buckets: [100, 1_000, 5_000, 20_000, 100_000, 1_000_000, 5_000_000]],
        description: "Total time a statement spent waiting for a yielded lock, µs"
      ),
      sum("fathom.shard.busy_retry.oversleep_us",
        event_name: [:fathom, :shard, :busy_retry],
        measurement: :oversleep_us,
        tags: [:kind, :result],
        description: "Busy-retry sleep overrun (actual minus requested), µs"
      ),
      # Held-WAL-fd cache hit/miss on a follower append (expert review 2026-10-19 #16). Tagged by
      # result only (:hit | :miss), never by shard.
      counter("fathom.replication.held_fd.count",
        event_name: [:fathom, :replication, :held_fd],
        tags: [:result],
        description:
          "Follower WAL appends served from the held-fd cache (hit) vs needing an open (miss)"
      ),
      # Checkins closed instead of pooled because the node-wide idle budget was full (perf review
      # 2026-10-14 #16). Untagged: shard_id rides the metadata for logs only.
      counter("fathom.shard.pool_budget_full.count",
        event_name: [:fathom, :shard, :pool_budget_full],
        description: "Pooled checkins closed because the node idle-handle budget was full"
      ),
      counter("fathom.shard.lease.acquired.count",
        description: "Lease acquisitions (steal-on-lapse + first open)"
      ),
      counter("fathom.shard.lease.renewed.count",
        description: "Lease renewals — the per-node S3 lease RPS source (see F1)"
      ),
      counter("fathom.shard.lease.superseded.count",
        description: "Lease supersessions / self-fences — a split-brain / churn signal"
      ),
      counter("fathom.shard.lease.held.count",
        description: "Starts refused against a live foreign lease"
      ),
      # Lease/fence health (expert review 2026-10-15 #9). Verdicts are counted at the flush fence
      # CALL SITES in Fathom.Shard, never inside Heartbeat.valid_for_write?/1. Tags are bounded.
      counter("fathom.shard.fence.verdict.count",
        tags: [:verdict, :mode],
        description:
          "Flush-fence verdicts (ok | skip | superseded) by liveness mode; a rising skip rate = ownership unconfirmed"
      ),
      counter("fathom.shard.heartbeat.skew_lapse.count",
        description:
          "Heartbeat self-lapses because this node's clock lags the store; once per episode"
      ),
      counter("fathom.shard.heartbeat.skew_alarm.count",
        description:
          "This node's clock lags the store past the self-lapse bound but the steal watch protects it, so writes continue; once per episode"
      ),
      counter("fathom.shard.heartbeat.renew_failed.count",
        description: "Failed node-heartbeat renewals"
      ),
      last_value("fathom.shard.heartbeat.renewed.renew_ms",
        description: "Duration of the last successful heartbeat renewal PUT"
      ),
      last_value("fathom.node.write_fenced.shards",
        description: "Shards on this node currently write-fenced (provably stealable)"
      ),
      last_value("fathom.node.lease.ms_until_deadline",
        description: "Ms until the heartbeat renewal deadline (negative = past)"
      ),
      last_value("fathom.node.lease.lapsed",
        description: "1 when the node heartbeat is currently not valid for writes"
      ),
      last_value("fathom.node.lease.skew_ms",
        description: "Measured owner-behind-store clock skew in ms"
      ),
      # Rare and consequential: a cold open served a local replica INSTEAD of the stored object,
      # because the replica was provably ahead of what the object claimed. That is the A2 RPO win
      # actually happening, and it is also the moment a lineage was overwritten — so it wants to be
      # visible per shard in the log line and countable on the dashboard. Zero on a healthy fleet;
      # a rising rate means failovers, not a problem with this path.
      # A coordinator stopped while streams were still checked out, so the local copy was KEPT
      # rather than unlinked (expert review 2026-08-20 #9). Not an error: it is the shutdown path
      # declining to delete a file its own live streams are still writing through. Worth counting
      # because a RISING rate means coordinators are being stopped under load — a restart storm, a
      # rolling deploy whose Edge plane is not draining first, or force-stops from tenant deletes —
      # and because each one leaves a local file behind for the next warm open to adopt.
      #
      # NO shard_id tag: at a million tenants that label is cardinality death. It rides the event
      # metadata for the log line instead.
      counter("fathom.shard.drop_deferred.count",
        event_name: [:fathom, :shard, :drop_deferred],
        description:
          "Coordinator shutdowns that kept the local shard copy because connections were still " <>
            "checked out, instead of unlinking it under the streams still using it"
      ),
      # A warm open's fork-evidence HEAD timed out (fix-review R1-5). `attempt` is 1 | 2 (bounded);
      # attempt 2 means the retry also timed out and the open served warm on the provenance-etag
      # fence alone. A sustained rate means the store is slow on exactly the check that decides
      # whether a possibly-forked local copy may serve. No shard_id tag (cardinality).
      counter("fathom.shard.fork_evidence.timeout.count",
        event_name: [:fathom, :shard, :fork_evidence, :timeout],
        tags: [:attempt],
        description:
          "Warm-open fork-evidence HEADs that timed out (attempt 1 is retried once; attempt 2 " <>
            "serves the local copy warm, fenced only by the provenance etag)"
      ),
      counter("fathom.shard.replica_promoted.count",
        event_name: [:fathom, :shard, :replica_promoted],
        description:
          "Cold opens that promoted a newer local replica over the stored object (A2). Each one " <>
            "recovered writes the last flush did not have, and snapshotted what it replaced"
      ),
      # The off-process previous-incarnation recheck's outcome (expert review 2026-09-05 #25).
      # Tagged by `result` (a bounded set: :cleared | :live | :absent), never by owner. `:live` is
      # the one to alert on — a predecessor's heartbeat is being RENEWED while this node booted on
      # the same data dir (a persisted/remounted volume shared with a live node), the split-brain
      # risk the recheck refuses to clear.
      counter("fathom.shard.heartbeat.prev_incarnation_recheck.count",
        event_name: [:fathom, :shard, :heartbeat, :prev_incarnation_recheck],
        tags: [:result],
        description:
          "Outcome of the off-process recheck of a previous incarnation's heartbeat on a fast " <>
            "restart: :cleared (dead predecessor, lock freed), :live (a live node shares this " <>
            "data dir — split-brain risk, NOT cleared), or :absent (gone/unreadable)"
      ),
      # NO `source` TAG, though the event carries one. A node_key is bounded by fleet size today
      # and would be a legitimate label — but the number an operator acts on is "did any shard have
      # to reach across the fleet to recover", and splitting it by source only makes the alert
      # threshold depend on which node died. The source rides the event metadata and the log line.
      counter("fathom.replication.recovered_from_peer.count",
        event_name: [:fathom, :replication, :recovered_from_peer],
        description:
          "Cold opens that pulled a fresher replica from a PEER because this node held none (A2 " <>
            "survivor selection). Each one is a failover where the LB picked a node without a " <>
            "replica and the write tail was recovered anyway — the RPO claim doing its job"
      ),
      # The counterpart to the above, and the one that is otherwise invisible: a recovery that got
      # all the way through the transfer and was then abandoned because the stored object had moved.
      # `recovered_from_peer` fires on the PULL, which did happen, so a raced promotion looks like a
      # success there. Tagged by `reason` (a bounded set of atoms — `:object_moved`,
      # `:object_advanced`, `:object_head_unreadable`) and never by shard_id.
      #
      # A steady trickle is healthy contention. A sustained rate means whole databases are crossing
      # the network and being discarded, which is bandwidth spent to recover nothing.
      counter("fathom.replication.promotion_raced.count",
        event_name: [:fathom, :replication, :promotion_raced],
        tags: [:reason],
        description:
          "Replica promotions abandoned after the pull because the stored object changed while " <>
            "we were recovering — a whole-database transfer that recovered nothing"
      ),
      # The responder floor (expert review 2026-10-12 #5). Tagged by `outcome` only, a bounded set:
      # `:refused` counts each retryable 503 while too few peers answer; `:opened_best_effort` is
      # the one to alert on — a window elapsed and a shard opened on a partial view, so writes held
      # only by the silent peers may have been lost.
      counter("fathom.replication.recovery_underquorum.count",
        event_name: [:fathom, :replication, :recovery_underquorum],
        tags: [:outcome],
        description:
          "Failover opens whose peer query heard fewer than N-Q+1 definite answers: refused " <>
            "(retryable 503) or, after the window, opened best-effort (possible acked-write loss)"
      ),
      # Follower fsyncs outside the push path (expert review 2026-10-15 #21), only with
      # REPLICATION_FSYNC on. `what` is bounded: :seed | :lineage | :ordinal | :db_position (the
      # `.db`-only position an absorb records, expert review 2026-10-15 #4 follow-up).
      counter("fathom.replication.follower_state_sync.count",
        event_name: [:fathom, :replication, :follower_state_sync],
        tags: [:what],
        description:
          "Follower fsyncs of a seed install or a lineage/ordinal state file (REPLICATION_FSYNC on)"
      ),
      # One snapshot per seed BATCH (perf review 2026-10-14 #12(a)): a rate near the seed rate
      # means the shared pin is working; one per follower per seed means it regressed.
      counter("fathom.replication.seed_pin.open.count",
        event_name: [:fathom, :replication, :seed_pin, :open],
        description: "Seed snapshots opened (one per seed batch, shared by its followers)"
      ),
      # Pinned checkpoints of a replicated WAL run by its Session (expert review 2026-10-15 #1).
      # `forced` > 0 means a quorum kept failing past the WAL cap and followers will be re-seeded.
      counter("fathom.replication.checkpoint.count",
        event_name: [:fathom, :replication, :checkpoint],
        tags: [:verdict],
        description:
          "Session-run checkpoints of a replicated WAL, by verdict (covered | forced past the cap)"
      ),
      # Checkpoints a Q-covered WAL put off because a connected follower had not been sent everything
      # (expert review 2026-10-20 #8). `source` is :threshold (Session) | :flush (post-snapshot).
      # Paired with the seed rate: deferrals up and "short reset" seeds down is the intended trade.
      counter("fathom.replication.checkpoint_deferred.count",
        event_name: [:fathom, :replication, :checkpoint_deferred],
        tags: [:source],
        description:
          "Replicated-WAL checkpoints deferred one step for a connected laggard (threshold | flush)"
      ),
      # The durability flush's post-snapshot PASSIVE, by outcome (expert review 2026-10-20 #15):
      # result = ran | busy | skipped_not_covered | skipped_small | skipped_no_session | error;
      # replicated = true | false. `ran` on replicated shards is a WAL generation reset per flush.
      counter("fathom.shard.flush_checkpoint.count",
        event_name: [:fathom, :shard, :flush_checkpoint],
        tags: [:result, :replicated],
        description: "Post-snapshot checkpoints of the durability flush, by outcome"
      ),
      # The ordered close chain's depth at each new link (expert review 2026-10-20 #22): links spawned
      # and not finished. A growing depth is the backlog that defers the durability flush.
      distribution("fathom.shard.close_chain.depth",
        event_name: [:fathom, :shard, :close_chain],
        measurement: :depth,
        reporter_options: [buckets: [1, 2, 4, 8, 16, 32, 64, 128, 256]],
        description: "Close-chain links in flight when a new one is spawned"
      ),
      # The covered idle close (expert review 2026-10-20 #7): `ready` = the Session cleared the
      # drain; `exhausted` = it drained anyway after `:shard_idle_close_attempts` asks (a follower
      # the Session could not catch up — expect re-seeds for that shard).
      counter("fathom.shard.idle_close.count",
        event_name: [:fathom, :shard, :idle_close],
        tags: [:result],
        description: "Idle-drain closes gated on the replication Session (ready | exhausted)"
      ),
      # Durability flush ticks deferred behind a pending idle close (expert review 2026-10-20 #22):
      # a sustained rate on a busy shard is the close-chain backlog that holds back object RPO.
      counter("fathom.shard.flush_close_deferred.count",
        event_name: [:fathom, :shard, :flush_close_deferred],
        description: "Durability flush ticks deferred behind an unfinished idle close"
      ),
      counter("fathom.shards.at_capacity.count",
        event_name: [:fathom, :shards, :at_capacity],
        description:
          "New-shard opens refused by per-node admission control (:max_open_shards) — the hot-spot / rebalance signal"
      ),
      counter("fathom.shards.handoff_wait.count",
        event_name: [:fathom, :shards, :handoff_wait],
        description:
          "Checkouts that queued (held + retried) at a pinned handoff target during the source's drain window instead of erroring (#20) — a per-handoff burst is expected; a sustained rate means handoffs are draining slowly"
      ),
      counter("fathom.shards.crash_wait.count",
        event_name: [:fathom, :shards, :crash_wait],
        description:
          "Checkouts that queued (held + retried) at the TAIL of a crashed owner's lease-TTL window instead of erroring (#21) — a burst per hard node crash is expected. The RTO floor is :shard_lease_ttl_ms + steal_margin; this only converts the last :crash_failover_hold_ms of it to latency"
      ),
      # DISTRIBUTION, not summary: TelemetryMetricsPrometheus.Core has no summary type and DROPS
      # one at boot with only a warning, so as a summary this never reached /metrics or the
      # dashboard (admin walkthrough 2026-09-30). Same for clock_skew below.
      distribution("fathom.shards.held_retry.wait_ms",
        event_name: [:fathom, :shards, :held_retry],
        measurement: :wait_ms,
        unit: :millisecond,
        tags: [:aimed],
        reporter_options: [buckets: [10, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000]],
        description:
          "How long a held checkout slept before retrying, split by whether the wait was AIMED at a known steal instant (#23) or a blind backoff step. aimed=false dominating a crash failover means the backend stopped supplying the instant and the takeover is back to polling — ~8 retries and ~17 S3 requests per shard instead of one or two"
      ),
      # The cold-open `warm` TAG (warm restart = local file present) and the rebalancer affinity
      # hit-rate are unrelated to the retired warm cache and stay.
      distribution("fathom.shards.checkout.stop.duration",
        event_name: [:fathom, :shards, :checkout, :stop],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:outcome],
        reporter_options: [buckets: [0.5, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000]],
        description:
          "Shard checkout latency by outcome (ok / held / unavailable / at_capacity / novel_rate_limited / error). The full outcome set is `checkout_outcome/1` in shards.ex"
      ),
      # A poller measurement raised or exited (expert review 2026-11-07 #77): it is kept and retried,
      # and this counts the failures so a persistently broken gauge is visible rather than silently
      # absent. Tag `measurement` is the `Module.function` name: a fixed set of ~13.
      counter("fathom.poller.measurement_failed.count",
        event_name: [:fathom, :poller, :measurement_failed],
        tags: [:measurement],
        description:
          "Telemetry-poller measurements that raised or exited (kept and retried every tick)"
      ),
      last_value("fathom.shards.active",
        event_name: [:fathom, :shards],
        measurement: :active,
        description: "Active shard coordinators on this node"
      ),
      counter("fathom.audit.event.count",
        event_name: [:fathom, :audit, :event],
        tags: [:action, :outcome],
        description:
          "Control-plane / admin audit events by action + outcome (#9) — delete / restore / export / token ops"
      ),
      # Signed: negative means this node's clock is BEHIND the store's, so the buckets are too.
      distribution("fathom.shard.clock_skew.skew_ms",
        event_name: [:fathom, :shard, :clock_skew],
        measurement: :skew_ms,
        unit: :millisecond,
        reporter_options: [
          buckets: [-10_000, -5000, -1000, -250, -50, 0, 50, 250, 1000, 5000, 10_000]
        ],
        description:
          "Local clock minus S3's response Date at a steal-liveness check (#13) — watch for skew that would drive wrongful steals"
      )
    ]
  end

  # Rebalancer (Phase-2 B1): operability for the enable runbook.
  defp rebalancer_metrics do
    [
      # --- Rebalancer (Phase-2 B1) — operability for the enable runbook -------------------
      # Low-cardinality only: tag by node/outcome, never shard_id (the ShardLoad cardinality
      # rule). shard_id/from_node/to_node ride in event metadata for logs/traces.
      counter("fathom.rebalancer.move.proposed.count",
        event_name: [:fathom, :rebalancer, :move, :proposed],
        description: "Shard moves the policy proposed (handoffs enqueued) — rebalancer activity"
      ),
      counter("fathom.rebalancer.affinity.count",
        event_name: [:fathom, :rebalancer, :affinity],
        tags: [:outcome],
        description:
          "Move target affinity (hit = warm target chosen, miss = cold) — the #C warm-hit rate"
      ),
      counter("fathom.rebalancer.handoff.stop.count",
        event_name: [:fathom, :rebalancer, :handoff, :stop],
        tags: [:outcome],
        description: "Handoff terminal outcome (completed / reverted) — the core health signal"
      ),
      counter("fathom.rebalancer.handoff.retry.count",
        event_name: [:fathom, :rebalancer, :handoff, :retry],
        description:
          "Handoff attempts that retried (flip not live / slow drain) — thrash precursor"
      ),
      counter("fathom.rebalancer.command.stop.count",
        event_name: [:fathom, :rebalancer, :command, :stop],
        tags: [:command, :outcome],
        description:
          "Warm/drain command outcomes (done / failed / cancelled) — drain-failed = thrash"
      ),
      counter("fathom.rebalancer.command.orphaned.count",
        event_name: [:fathom, :rebalancer, :command, :orphaned],
        tags: [:reason],
        description:
          "In-flight command batches recovered after their task died to an exit signal without completing (#19) — the CommandPoller monitor freeing leaked ids; any occurrence means a TaskSupervisor blip mid-handoff"
      ),
      counter("fathom.rebalancer.lb_apply.count",
        event_name: [:fathom, :rebalancer, :lb_apply],
        tags: [:outcome],
        description:
          "LB-map apply outcome (applied / noop / reload_failed / config_test_failed / …) — routing-at-risk"
      ),
      counter("fathom.rebalancer.reconcile.unpinned.count",
        event_name: [:fathom, :rebalancer, :reconcile, :unpinned],
        description: "Pins unpinned because their node went dead (#1b) — dead-node reconcile rate"
      ),
      counter("fathom.rebalancer.reconcile.divergence.count",
        event_name: [:fathom, :rebalancer, :reconcile, :divergence],
        description:
          "A pinned node stopped BEATING but still HOLDS the shard's S3 lease — reporter/data-plane divergence; the pin was kept (fail-safe). Sustained > 0 ⇒ investigate a wedged/off Reporter"
      )
    ]
  end

  # Data-path metrics read by the admin dashboard.
  defp dashboard_metrics do
    [
      # --- Data-path metrics for the admin dashboard (all low-cardinality; per-shard data is the
      # ShardLoad read-API, never a metric tag) ------------------------------------------------
      distribution("fathom.shard.query.duration",
        event_name: [:fathom, :shard, :query],
        measurement: :duration,
        unit: {:native, :millisecond},
        # 150, 750 and 2500 ms split the 100-250, 500-1000 and 1000-5000 ranges, so a p99 that
        # lands in one of them interpolates within a narrower bucket (metrics_collector's p99).
        reporter_options: [
          buckets: [0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 150, 250, 500, 750, 1000, 2500, 5000]
        ],
        description: "Per-statement SQLite query latency (node-wide; deliberately un-tagged)"
      ),
      counter("fathom.s3.op.count",
        event_name: [:fathom, :s3, :op],
        tags: [:op, :status_class],
        description:
          "S3 operations by HTTP method (get/put/head/delete) — cost + rate-limit headroom"
      ),
      sum("fathom.s3.op.bytes",
        event_name: [:fathom, :s3, :op],
        measurement: :bytes,
        tags: [:op],
        unit: :byte,
        description: "Bytes transferred to/from S3 by method"
      ),
      last_value("fathom.node.connections.live",
        event_name: [:fathom, :node, :connections],
        measurement: :live,
        description: "Live SQLite connections (opened via Connection.open, not yet closed)"
      ),
      last_value("fathom.node.memory.total",
        event_name: [:fathom, :node, :memory],
        measurement: :total,
        unit: :byte,
        description: "BEAM total memory on this node"
      ),
      # Approach-to-limit, not just current usage: both tables are hard cliffs (+P exhaustion makes
      # spawn throw system_limit ⇒ refused checkouts; +Q exhaustion makes accept return
      # system_limit ⇒ the listener stops accepting), and production materializes 3–4 processes and
      # 1 port per served shard. Alert on the ratios (expert review 2026-07-24 #2).
      last_value("fathom.node.processes",
        event_name: [:fathom, :node, :vm_limits],
        measurement: :processes,
        description: "Live BEAM processes on this node"
      ),
      last_value("fathom.node.process_used_ratio",
        event_name: [:fathom, :node, :vm_limits],
        measurement: :process_used_ratio,
        description: "Live processes as a fraction of +P (1.0 ⇒ spawn fails with system_limit)"
      ),
      last_value("fathom.node.ports",
        event_name: [:fathom, :node, :vm_limits],
        measurement: :ports,
        description: "Open BEAM ports (sockets/fds) on this node"
      ),
      last_value("fathom.node.port_used_ratio",
        event_name: [:fathom, :node, :vm_limits],
        measurement: :port_used_ratio,
        description: "Open ports as a fraction of +Q (1.0 ⇒ the listener stops accepting)"
      ),
      # The flush gate had no observability at all (expert review 2026-08-20 #15). A leaked slot is
      # permanent without the sweep, the cap is single digits, and a node whose gate is full simply
      # stops flushing — quietly, because the failure counter only moves for flushes that RAN.
      # `in_flight` at or above `cap` sustained is the alertable condition.
      last_value("fathom.shard.flush_gate.in_flight",
        event_name: [:fathom, :shard, :flush_gate],
        measurement: :in_flight,
        description: "Durability flushes currently in flight on this node"
      ),
      last_value("fathom.shard.flush_gate.cap",
        event_name: [:fathom, :shard, :flush_gate],
        measurement: :cap,
        description: "Node-wide concurrent-flush cap; in_flight pinned here means nothing flushes"
      ),
      last_value("fathom.shard.flush_gate.refusals",
        event_name: [:fathom, :shard, :flush_gate],
        measurement: :refusals,
        description:
          "Monotonic count of shards turned away by the flush gate (#16). in_flight at cap says the gate is BUSY; this says shards were REFUSED and how often. A rising rate against a flat in_flight is the node-wide flush backlog — every refused shard stays dirty and re-probes, so this is also the RPO-at-risk signal that fathom.shard.flush.failed cannot give (that one only fires for a flush that actually ran)"
      ),
      # A follower refused to seed a shard because its replica volume is below the free-space
      # floor (expert review 2026-08-20 #23). Not an error: that shard's RPO stays at its stored
      # object, which is the pre-A2 behaviour. But a RISING rate means the replica store — which
      # grows from other nodes' traffic and has no retention — is squeezing the disk this node's
      # own durability flushes depend on, and that ends in acked writes that can never be made
      # durable. (Was the counterpart of the warm-cache disk-pressure metric, removed 2026-09-14.)
      # An UNDECODABLE lock met at acquire (expert review 2026-10-15 #23, D14; supersedes the
      # 2026-08-20 #31 auto-repair). The shard stays closed on both backends until an operator runs
      # `mix fathom.lock.repair <shard>`; the shard id is in the log line beside the event. ANY
      # occurrence is page-worthy (a full or failing disk is the usual cause).
      counter("fathom.storage.lock_corrupt.count",
        event_name: [:fathom, :storage, :lock_corrupt],
        description:
          "Acquires refused by an undecodable lock (shard stays closed until mix fathom.lock.repair)"
      ),
      counter("fathom.storage.lock_repaired.count",
        event_name: [:fathom, :storage, :lock_repaired],
        description: "Undecodable locks repaired by the operator task mix fathom.lock.repair"
      ),
      counter("fathom.replication.disk_pressure.count",
        event_name: [:fathom, :replication, :disk_pressure],
        description:
          "Replica seeds refused because the replication volume is below its free-space floor"
      ),
      # Expert review 2026-10-17 #5. Wall time of the follower's WAL-reset absorb (two
      # synchronous=FULL checkpoints); runs in a per-shard task, off the worker's other shards.
      distribution("fathom.replication.follower_absorb.duration",
        event_name: [:fathom, :replication, :follower_absorb],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:result],
        reporter_options: [buckets: [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]],
        description: "Follower WAL-reset absorb (checkpoint into the .db) duration, by result"
      ),
      # Tuning audit 2026-11-11 #20. Replicas absorbed because no push touched them for the quiet
      # window (`Follower.quiet_absorb_pass/1`), and the `-wal` bytes that took off the disk.
      counter("fathom.replication.follower_quiet_absorb.count",
        event_name: [:fathom, :replication, :follower_quiet_absorb],
        description: "Quiet replicas whose last WAL generation a follower absorbed into the .db"
      ),
      sum("fathom.replication.follower_quiet_absorb.wal_bytes",
        event_name: [:fathom, :replication, :follower_quiet_absorb],
        measurement: :wal_bytes,
        unit: :byte,
        description: "Bytes of replica -wal a follower's quiet absorb folded into the .db"
      ),
      # Expert review 2026-10-08 #5. A push refused because another connection held the shard's
      # replica lock past the wait. Expected around a primary's reconnect or a promotion; a
      # sustained rate means a lock holder is stuck (e.g. a seed on a half-open connection).
      counter("fathom.replication.shard_lock_busy.count",
        event_name: [:fathom, :replication, :shard_lock_busy],
        description:
          "Replica pushes refused because another connection held the shard's replica lock"
      ),
      # Expert review 2026-10-10 #1. A push or seed refused because this node's own coordinator
      # holds the shard's lease — the sender is a deposed owner. Any sustained rate means a
      # zombie primary is still shipping.
      counter("fathom.replication.refused_coordinated.count",
        event_name: [:fathom, :replication, :refused_coordinated],
        description:
          "Replica frames refused because this node's coordinator holds the shard's lease (the sender was deposed)"
      ),
      counter("fathom.shard.flush_gate.reclaimed.count",
        event_name: [:fathom, :shard, :flush_gate, :reclaimed],
        description:
          "Flush-gate slots reclaimed from dead holders. Non-zero means coordinators are being " <>
            "killed mid-flush; left unreclaimed these accumulate until no shard can flush"
      ),
      last_value("fathom.node.disk.free_bytes",
        event_name: [:fathom, :node, :disk],
        measurement: :free_bytes,
        tags: [:dir],
        description:
          "Free bytes on the volume holding this directory (dir=data|replica). A full volume fails " <>
            "every cold-open pull AND every VACUUM INTO, so writes stay acked and never durable"
      ),
      last_value("fathom.node.disk.used_ratio",
        event_name: [:fathom, :node, :disk],
        measurement: :used_ratio,
        tags: [:dir],
        description: "Used fraction of the volume holding this directory (1.0 = full)"
      ),
      last_value("fathom.node.disk.free_inodes",
        event_name: [:fathom, :node, :disk],
        measurement: :free_inodes,
        tags: [:dir],
        description:
          "Free inodes on the volume holding this directory (dir=data|replica). An A2 replica is " <>
            "5 files, so small tenants exhaust inodes before bytes; absent where df reports none"
      ),
      last_value("fathom.node.disk.inodes_used_ratio",
        event_name: [:fathom, :node, :disk],
        measurement: :inodes_used_ratio,
        tags: [:dir],
        description:
          "Used fraction of the inodes of the volume holding this directory (1.0 = full)"
      ),
      last_value("fathom.replication.followers.connected",
        event_name: [:fathom, :replication, :followers],
        measurement: :connected,
        description: "Followers whose replication socket is up right now (A2)"
      ),
      last_value("fathom.replication.followers.configured",
        event_name: [:fathom, :replication, :followers],
        measurement: :configured,
        description: "Followers in :replication_followers (A2)"
      ),
      # The one to alert on. A commit needs `quorum` acks, so slack=0 means every write still
      # succeeds and the next follower loss fails all of them — a state with no other symptom:
      # latency is normal, no error rate moves, and the shard reports healthy until it doesn't.
      last_value("fathom.replication.followers.slack",
        event_name: [:fathom, :replication, :followers],
        measurement: :slack,
        description:
          "Connected followers minus the write quorum. 0 = every write succeeds and one more " <>
            "follower loss fails all of them; negative = writes are already failing FILO_NO_QUORUM"
      ),
      # Membership swaps (A2 Layer 3). Tagged by `source` and `reason`, both bounded sets — never
      # by node_key, which grows with the fleet.
      counter("fathom.replication.membership_changed.count",
        event_name: [:fathom, :replication, :membership_changed],
        measurement: :size,
        tags: [:source],
        description: "Follower-set swaps applied (A2 membership)"
      ),
      last_value("fathom.replication.membership_changed.size",
        event_name: [:fathom, :replication, :membership_changed],
        measurement: :size,
        tags: [:source],
        description: "Followers in the set after the most recent swap (A2 membership)"
      ),
      # SATURATION, leading then lagging. Replication does not degrade gracefully as tenant count
      # rises — 512 -> 1024 -> 2048 measured 3,340 -> 2,776 -> 258 txn/s, a 10.8x collapse for the
      # last doubling — and throughput looks healthy right up to the cliff, so it cannot be the
      # headroom signal (`docs/reviews/a2-flush-interval-2026-08-18.md`).
      #
      # `used_ratio` is the LEADING one: how full the per-node byte budget is now, which climbs
      # before anything is refused. `reject.count` by reason is the LAGGING confirmation — by the
      # time `:overloaded` appears the node is already refusing tenant writes. Alert on the ratio,
      # diagnose with the reasons.
      last_value("fathom.replication.budget.used_ratio",
        event_name: [:fathom, :replication, :budget],
        measurement: :used_ratio,
        description:
          "Per-node replication byte budget in use, 0.0-1.0 (A2). THE headroom signal: " <>
            "throughput gives no warning before the saturation cliff, this does."
      ),
      last_value("fathom.replication.budget.used_bytes",
        event_name: [:fathom, :replication, :budget],
        measurement: :used_bytes,
        unit: :byte,
        description: "Replication payload bytes queued across this node's shippers (A2)"
      ),
      last_value("fathom.replication.budget.max_bytes",
        event_name: [:fathom, :replication, :budget],
        measurement: :max_bytes,
        unit: :byte,
        description: "The per-node replication byte budget, 0 when the bound is disabled (A2)"
      ),
      # Tagged by REASON only, never by shard — a per-shard tag at fathom's scale is cardinality
      # death, the same reason `Fathom.ShardLoad` is a read API rather than a metric.
      counter("fathom.replication.reject.count",
        event_name: [:fathom, :replication, :reject],
        tags: [:reason],
        description:
          "Pushes this node's own shipper refused, by reason (A2). `overloaded` = the byte " <>
            "budget; `already_in_flight` = a straggler still holds that shard's waiter, which is " <>
            "routine and absorbed by the quorum."
      ),
      # A2 SEEDS (expert review 2026-09-29 #1). Since a follower asks for a seed on every ownership
      # change, the seed rate tracks the shard reopen/takeover rate, and each one ships a whole
      # database — so rate AND bytes are the two numbers that say whether the rule still fits the
      # link. Tagged by outcome only; the shard rides the metadata for the log line.
      counter("fathom.replication.seed.count",
        event_name: [:fathom, :replication, :seed],
        tags: [:result],
        description:
          "A2 seeds this node sent, by result. Tracks the reopen/takeover rate: a follower " <>
            "asks for a fresh seed on every ownership change."
      ),
      sum("fathom.replication.seed.bytes",
        event_name: [:fathom, :replication, :seed],
        measurement: :bytes,
        tags: [:result],
        description: "Bytes declared by A2 seeds this node sent (db + wal), by result."
      ),
      # THE ONE TO ALERT ON, and it is quiet by construction. A refusal means a computed set was
      # below quorum+1 and the PREVIOUS set is still live — so writes keep succeeding and nothing
      # else moves, while the node is pinned to a membership the fleet has moved on from. Left
      # alone it ends as a set of followers that no longer exist.
      counter("fathom.replication.membership_refused.count",
        event_name: [:fathom, :replication, :membership_refused],
        measurement: :kept,
        tags: [:source, :reason],
        description:
          "Follower-set swaps REFUSED for being below quorum+1. Sustained non-zero means " <>
            "membership is stuck on a stale set while writes still look healthy"
      ),
      last_value("fathom.durability.dirty_shards",
        event_name: [:fathom, :durability, :rpo],
        measurement: :dirty_shards,
        description: "Open shards holding un-flushed writes (live RPO exposure)"
      ),
      # #17: `watermark_rows` under `open_shards` means the RPO answer above is UNDER-reporting
      # (the watermark table lost rows), rather than the fleet being clean. Without these two an
      # emptied table looked exactly like a fully-flushed fleet.
      last_value("fathom.durability.watermark_rows",
        event_name: [:fathom, :durability, :rpo],
        measurement: :watermark_rows,
        description: "Watermark rows the RPO gauge could see (compare to open_shards)"
      ),
      last_value("fathom.durability.open_shards",
        event_name: [:fathom, :durability, :rpo],
        measurement: :open_shards,
        description: "Open coordinators on this node, for the watermark completeness check"
      ),
      last_value("fathom.durability.oldest_age_ms",
        event_name: [:fathom, :durability, :rpo],
        measurement: :oldest_age_ms,
        unit: :millisecond,
        description: "Age of the oldest un-flushed write on this node (live RPO estimate)"
      ),
      last_value("fathom.storage.objects",
        event_name: [:fathom, :storage, :usage],
        measurement: :objects,
        description: "Live shard objects stored (from the storage backend's stored_usage)"
      ),
      last_value("fathom.storage.bytes",
        event_name: [:fathom, :storage, :usage],
        measurement: :bytes,
        unit: :byte,
        description: "Total bytes stored across shard objects"
      )
    ]
  end

  # Page-worthy signals referenced by deploy/observability/alert-rules.yml.
  defp page_worthy_metrics do
    [
      # --- Page-worthy signals that already emit telemetry but weren't exported (review #30) ----
      # Each is referenced by a rule in deploy/observability/alert-rules.yml. Low-cardinality
      # (no shard_id tag — that's the ShardLoad read-API; shard_id rides event metadata for logs).

      # Durability / data-loss precursors.
      counter("fathom.shard.flush.failed.count",
        event_name: [:fathom, :shard, :flush, :failed],
        description:
          "Durability-flush failures (#27) — a persistent rate means flushes aren't landing and the RPO is growing silently (S3 auth / bucket-policy / reachability). The direct flush-failure signal behind the rising oldest-unflushed-age gauge"
      ),
      # A lease release that outlived its retry ladder (expert review 2026-11-07 #13): the lock still
      # names this node, so its live heartbeat keeps every peer, handoff and migration out of the shard.
      # `kind` is a bounded atom set (the release form); the reason term rides event metadata for the log.
      counter("fathom.shard.release.failed.count",
        event_name: [:fathom, :shard, :release, :failed],
        tags: [:kind],
        description:
          "Lease releases that failed even after their retry ladder (expert review 2026-11-07 #13), by release form (plain / clean / keeping_claim / fenced_marker / abandoned_open / open_failed). Each one leaves the shard's lock naming this node behind a live heartbeat — unstealable, so a rebalancer handoff target is refused and the migrator snoozes until this node reopens the shard or restarts. A PERMANENT cause (an IAM policy withholding DeleteObject) fails every release, so any sustained rate is worth a ticket"
      ),
      counter("fathom.shards.checkout.retry.count",
        event_name: [:fathom, :shards, :checkout, :retry],
        tags: [:reason],
        description:
          "Checkouts that lost a race with the coordinator lifecycle and re-resolved (expert review 2026-11-04 #10), by reason: normal = landed while the coordinator was stopping (waited out its drop flush, then cold-reopened), unavailable = dead pid lingering in the Registry. Watch-only; decides whether an idle-stop collision fix is worth building"
      ),
      counter("fathom.shard.flush.deadline.count",
        event_name: [:fathom, :shard, :flush, :deadline],
        description:
          "Durability flushes killed for outliving :shard_flush_deadline_ms (expert review 2026-11-04 #3) — a stalled S3 PUT that would otherwise hold a FlushGate slot; any sustained rate means the store is hanging requests rather than failing them"
      ),
      # #5: the drain window each coordinator was given by drain_all/1. A distribution whose
      # minimum is 0 means shards behind a busy one were handed no window at all — hard-cutting
      # their streams instead of letting them finish, which is what the node drain exists to avoid.
      last_value("fathom.shards.drain_all.slice.window_ms",
        event_name: [:fathom, :shards, :drain_all, :slice],
        measurement: :window_ms,
        description:
          "Drain window (ms) handed to one coordinator by drain_all/1 (#5) — a value of 0 means the budget was already spent by shards ahead of it, so its streams are hard-cut rather than drained"
      ),
      # #3: which route a drop-flush took. `:checkpoint` uploads the LIVE database and is only
      # safe with nothing checked out; `:snapshot` goes through VACUUM INTO, which is quiescent by
      # construction. A rising `:checkpoint` rate with busy shards would mean the routing guard
      # regressed. Tagged by route only — a bounded two-value set; shard_id rides metadata.
      counter("fathom.shard.drop_flush.route.count",
        event_name: [:fathom, :shard, :drop_flush, :route],
        tags: [:route],
        description:
          "Drop-flush route taken (#3) — :snapshot when connections are still checked out (VACUUM INTO, quiescent), :checkpoint when the shard is idle (uploads the live file in place). The live-file path is unsafe with live writers because the change guard between the Content-MD5 read and the body read compares second-resolution mtime"
      ),
      # Expert review 2026-10-20 #28: which scan route a periodic flush took. Bounded two-value tag.
      counter("fathom.shard.flush.route.count",
        event_name: [:fathom, :shard, :flush, :route],
        tags: [:route],
        description:
          "Periodic-flush route (2026-10-20 #28) — :pinned_live uploads the live .db under a read pin when the WAL is folded (no VACUUM INTO), :vacuum is the snapshot route. A busy fleet that never takes :pinned_live is expected; an idle-dirty one that never does means the folded-WAL check is not firing"
      ),
      # Expert review 2026-10-22 r8 #9: which primitive produced a :vacuum-route snapshot. Bounded
      # two-value tag (:serialize | :vacuum).
      counter("fathom.shard.flush.snapshot.count",
        event_name: [:fathom, :shard, :flush, :snapshot],
        tags: [:mode],
        description:
          "VACUUM-route snapshot primitive (r8 #9) — :serialize is the in-transaction page copy (images up to FLUSH_SERIALIZE_MAX_BYTES), :vacuum is VACUUM INTO (above the cap, mostly-free files, or the integrity gate off)"
      ),
      # Expert review 2026-10-22 r8 #15: which check the idle-drop :checkpoint route ran. Bounded
      # two-value tag (:main_file | :checkpoint).
      counter("fathom.shard.drop_flush.verify.count",
        event_name: [:fathom, :shard, :drop_flush, :verify],
        tags: [:mode],
        description:
          "Drop-flush check (r8 #15) — :main_file is an immutable quick_check of the .db when the WAL is already empty (no connection open), :checkpoint is the full open + TRUNCATE + quick_check"
      ),
      counter("fathom.shard.flush.too_large.count",
        event_name: [:fathom, :shard, :flush, :too_large],
        description:
          "Flushes refused because the shard object exceeds the 5 GiB single-PUT ceiling (#37) — UNLIKE every other flush failure this is PERMANENT: retries fail identically forever while the shard keeps acking writes it can never make durable, and snapshot/fork/retain are disabled for it. Any occurrence is page-worthy and needs shard reduction, not waiting. :shard_max_page_count is the write-time brake that prevents it"
      ),
      counter("fathom.shard.flush.no_space.count",
        event_name: [:fathom, :shard, :flush, :no_space],
        description:
          "Flushes refused up front because the data volume's free space (the poller's last reading) is below the shard's size plus a margin (expert review 2026-10-12 #26). The flush's VACUUM INTO temp needs about the shard's size, so this flush would fail late with SQLITE_FULL after a full quick_check. Writes keep being acked and cannot be made durable until space is freed, so the first occurrence is page-worthy"
      ),
      counter("fathom.shard.flush.object_absent.count",
        event_name: [:fathom, :shard, :flush, :object_absent],
        description:
          "Flushes that found the stored object GONE while this node holds the lease (expert review 2026-10-12 #4) — an operator delete, lifecycle rule or bucket restore. Acked writes are not durable until the next (create-only) flush re-creates it; a tombstoned (being-purged) id self-fences instead. Any occurrence is page-worthy"
      ),
      counter("fathom.shard.corrupt_flush.count",
        event_name: [:fathom, :shard, :corrupt_flush],
        description:
          "Pre-flush PRAGMA quick_check failures — a corrupt local was quarantined, NOT flushed over the good S3 copy (#4). Any occurrence is page-worthy"
      ),
      counter("fathom.shard.fenced_quarantine.count",
        event_name: [:fathom, :shard, :fenced_quarantine],
        description:
          "Self-fences that quarantined un-flushed writes to a .fenced.<ts> file (#5) — acked-but-unflushed data preserved for recovery; sustained > 0 ⇒ ownership churn losing writes"
      ),
      counter("fathom.shard.fenced_quarantine_failed.count",
        event_name: [:fathom, :shard, :fenced_quarantine_failed],
        description:
          "Self-fence quarantines whose rename FAILED (ENOSPC/EIO/EACCES) (expert review 2026-12-01 #3): the local copy was KEPT in place instead of deleted, with its acked-but-unflushed writes, and the next open arbitrates it against the stored object. Any occurrence is page-worthy: the volume that refused a rename will refuse the next open's quarantine too"
      ),
      last_value("fathom.shard.quarantines",
        event_name: [:fathom, :shard, :quarantines],
        measurement: :count,
        description:
          "Standing count of quarantine files (.db.fenced/.forked/.corrupt) on this node's data dir (#23), polled by the TempReaper — a growing backlog means preserved acked-but-unflushed writes are piling up unrecovered; enumerate with `mix fathom.shard quarantines`"
      ),
      counter("fathom.restore_drill.result.count",
        event_name: [:fathom, :restore_drill, :result],
        tags: [:status],
        description:
          "Automated restore-drill outcomes by status (#24): ok / corrupt / schema_mismatch / sentinel / absent / error. A durable object is fathom's only copy of a cold-tail tenant — corrupt/schema_mismatch/error means it's bad or unreachable and would surface only when the tenant returns; alert on those"
      ),
      counter("fathom.restore_drill.absent_active.count",
        event_name: [:fathom, :restore_drill, :absent_active],
        description:
          "Shards the drill found with NO stored object and NO `last_flushed_at`, but that stayed active for longer than a flush interval after they were created (expert review 2026-11-07 #67). Such a row reads as the benign `absent` (a brand-new tenant) by design, because a dropped flush stamp must not raise a false `lost`; but a tenant that was active that long HAS flushed, so this is the candidate for a lost object whose stamp was lost with it. A metric, not a failure — investigate any sustained non-zero rate"
      ),

      # Birth failure — the tenant that exists but has NO SCHEMA.
      #
      # `Fathom.Shards.fork_novel/1` births a novel tenant by forking `template@HEAD`, and falls
      # back to born-empty on ANY fork failure because a checkout must never fail over an object-
      # store blip. A tenant that takes that fallback is BROKEN and cannot self-heal: its first ORM
      # query fails, and the rollout can't rescue it either — `django_migrations` is created by
      # Django's recorder in autocommit, so it belongs to no captured version and replaying v1 onto
      # an empty file dies on `no such table: django_migrations`. That is a deliberate constraint,
      # not a bug (a born-empty tenant is a FAILED BIRTH, and teaching replay to paper over it would
      # make an already-broken tenant look recoverable) — which is exactly why the state has to be
      # visible instead of healed. Only remedy is an operator deleting and re-minting it.
      #
      # 2026-07-31 made the fallback log loudly and emit this event; nothing ever consumed it, so
      # "alertable" stopped one step short of an actual alert. `:reason` is a deliberately BOUNDED
      # atom set (`Shards.fork_failure_reason/1`) — the shard_id rides event metadata for the log
      # line and must never become a tag.
      # Two opens of the same NOVEL id raced and one deferred to the other (expert review
      # 2026-08-20 #35). Deliberately NOT `fork_fallback`, which pages on any occurrence because a
      # born-empty tenant is a silent hard outage — here the winner's fork SUCCEEDED and the tenant
      # has its schema, so routing an ordinary signup race there told an operator to delete a
      # healthy tenant. Worth counting anyway: the loser has already spent a `NovelLimiter` token,
      # so a rising rate means one novel id is repeatedly consuming two.
      counter("fathom.migrator.fork_retry.count",
        event_name: [:fathom, :migrator, :fork_retry],
        description: "Novel-shard opens that deferred their fork to a concurrent forker"
      ),
      counter("fathom.migrator.fork_fallback.count",
        event_name: [:fathom, :migrator, :fork_fallback],
        tags: [:reason],
        description:
          "Novel tenants born EMPTY because fork-from-template failed while :fork_from_template was ON — the tenant is serving with NO schema, every ORM query fails, and the rollout CANNOT heal it. Any occurrence needs an operator to delete and re-mint that tenant; :no_template_snapshot means the `mix fathom.snapshot template-head` prerequisite never ran"
      ),

      # The RELEASE-TIME half of the same hazard (expert review 2026-08-31 #11): a release advanced
      # HEAD while :fork_from_template is ON, but the template@HEAD fork source has not been
      # refreshed (`mix fathom.snapshot template-head` has no automatic caller after a release).
      # Until it runs, EVERY novel tenant is born empty then quarantined — so this is the early
      # warning that precedes a burst of fork_fallback. No version tag (the released version rides
      # event metadata for the log line; a monotonically growing integer is not a bounded tag set).
      counter("fathom.migrator.template_snapshot_stale.count",
        event_name: [:fathom, :migrator, :template_snapshot_stale],
        description:
          "Releases that advanced HEAD with :fork_from_template ON but no refreshed template@HEAD snapshot — run `mix fathom.snapshot template-head` or novel tenants are born EMPTY and quarantined"
      ),

      # A capture buffer still holding DDL was dropped by a new BEGIN before its django_migrations
      # bookkeeping row arrived (expert review 2026-08-31 #18). With today's Django (which autocommits
      # the recorder INSERT) this never fires; a persistent occurrence means the recorder write moved
      # inside a transaction and captured versions are silently NOT being recorded — template schema
      # forking from fleet schema. Page-worthy.
      counter("fathom.migrator.capture_awaiting_dropped.count",
        event_name: [:fathom, :migrator, :capture_awaiting_dropped],
        description:
          "Capture DDL buffers dropped by a new BEGIN while still awaiting their django_migrations bookkeeping row — a version was NOT recorded (template schema forking from fleet)"
      ),

      # Django `post_migrate` rows (content types / permissions) landed on the template but could not
      # be attached to the version they follow (expert review 2026-11-07 #53): a tenant had already
      # crossed that version, or the registry holds nothing at the template's count. Those tenants
      # lack the new model's content type and permissions until `manage.py migrate` is run against
      # them. Untagged on purpose: the refusal reason is an arbitrary term (the log line has it).
      counter("fathom.migrator.post_migrate_unattached.count",
        event_name: [:fathom, :migrator, :post_migrate_unattached],
        description:
          "Django post_migrate transactions that could not be attached to their version — tenants that already crossed it lack the new model's content type/permissions"
      )
    ]
  end

  # The emitted-but-unexported sweep (2026-08-06): events that had no metric.
  defp unexported_sweep_metrics do
    [
      # --- The rest of the emitted-but-unexported sweep (2026-08-06) --------------------------
      # `fork_fallback` above was not a one-off. A diff of every `:telemetry.execute` in lib/
      # against this list found 13 events that emitted into the void — no metric, no Prometheus
      # series, no alert, nothing on the dashboard. Several were written with an explicit
      # intention of being alerted on (`check_template_drift/0`'s own docstring says "so a
      # post-revert wedge is alertable"), which is the failure mode: emitting is the cheap half,
      # and nothing fails when the other half is missing.
      #
      # Same cardinality rule throughout: tag by bounded sets (outcome/kind/dry_run) and NEVER by
      # shard_id — it rides event metadata for the log line. That is also why several of these
      # carry no tags at all despite metadata being available.

      # Data divergence — acked writes that are no longer on the lineage. Both need a human.
      counter("fathom.shard.forked.count",
        event_name: [:fathom, :shard, :forked],
        description:
          "Local shard copies found FORKED from the stored lineage and quarantined to a .forked.<ts> file (#2) — a peer advanced the object while this node held divergent writes. The forked writes survive in that file but are NOT in the tenant's database; recovery is manual. Any occurrence is page-worthy"
      ),
      # Expert review 2026-10-10 #6. The stored object matched our own pre-PUT md5 intent, so a
      # sidecar that lagged our landed PUT was re-stamped instead of quarantining the copy.
      # Benign by itself; a rate means flushes are being interrupted between PUT and stamp.
      counter("fathom.shard.intent_adopted.count",
        event_name: [:fathom, :shard, :intent_adopted],
        description:
          "Opens that adopted our own landed PUT (sidecar lagged it) instead of quarantining the local copy"
      ),
      counter("fathom.shard.write_fenced.count",
        event_name: [:fathom, :shard, :write_fenced],
        description:
          "Shards whose WRITES were refused because the node's heartbeat went stale past the steal margin (:fence_writes_when_stealable, ON in prod). Deliberate — it collapses the loss window from the whole partition to ~ttl+margin — but it is a tenant-visible WRITE OUTAGE while it lasts, and reads keep succeeding so nothing else looks wrong"
      ),
      counter("fathom.shard.write_unfenced.count",
        event_name: [:fathom, :shard, :write_unfenced],
        description:
          "Write fences LIFTED — a coordinator reconfirmed ownership after being provably stealable (#13a). The closing half of write_fenced: a sustained gap between the two counts is a partition that opened breakers and has not healed"
      ),

      # Migration wedge — the template diverged from the fleet and no rollout can proceed.
      counter("fathom.migrator.template_drift.count",
        event_name: [:fathom, :migrator, :template_drift],
        description:
          "Template/fleet migration drift detected at a revert — the template still carries a version the fleet pointer-flipped away from, so the next `makemigrations` builds on DDL the fleet does not have. Untagged on purpose: the metadata carries version NUMBERS, which are unbounded as labels"
      ),
      counter("fathom.shard.query.error.count",
        event_name: [:fathom, :shard, :query, :error],
        tags: [:class],
        description:
          "Failed statements by bounded class (timeout|too_large|busy|sql_error|no_quorum|other)"
      ),
      counter("fathom.replication.no_quorum.count",
        event_name: [:fathom, :replication, :no_quorum],
        tags: [:reason],
        description: "Writes refused for want of a follower quorum, by reason"
      ),
      counter("fathom.hrana.auth.rejected.count",
        event_name: [:fathom, :hrana, :auth, :rejected],
        tags: [:reason],
        description:
          "Hrana auth rejections by classified reason (expired|invalid|wrong_shard|revoked|missing|other); the client sees one opaque 401"
      ),

      # Token revocation — degrades to a STALE floor, so a revoked token may still be accepted.
      counter("fathom.hrana.revocation.floor_error.count",
        event_name: [:fathom, :hrana, :revocation, :floor_error],
        description:
          "Revocation-floor reads that failed and fell back to the last-known-good (STALE) floor — a revoke issued after that value was cached is not being enforced on this node — or, on a cold shard whose durable storage floor could not be read within `:hrana_storage_floor_budget_ms`, to the directory floor alone (or :unavailable under fail_closed). Serving stale beats failing closed on every request, but sustained > 0 means the revocation contract is degraded"
      ),
      counter("fathom.hrana.revocation.bulk.count",
        event_name: [:fathom, :hrana, :revocation, :bulk],
        measurement: :revoked,
        tags: [:outcome],
        description:
          "Fleet-wide revocation refreshes by outcome (#37). `degraded` means the refresh raised and the node is running on whatever floors it already had — pair with floor_error"
      ),
      sum("fathom.hrana.revocation.bulk.revoked",
        event_name: [:fathom, :hrana, :revocation, :bulk],
        measurement: :revoked,
        tags: [:outcome],
        description: "Token floors moved by bulk revocation refreshes (#37)"
      ),

      # Snapshots — the job that DELETES backups. `dropped` is the destructive number.
      sum("fathom.snapshots.retention.dropped",
        event_name: [:fathom, :snapshots, :retention],
        measurement: :dropped,
        tags: [:dry_run],
        description:
          "Snapshots DELETED by the GFS retention sweep (#18), tagged by dry_run so a rehearsal is never mistaken for a real sweep. This is the one automatic path that destroys a backup — it only ever touches `auto`-labelled snapshots, and an unexplained jump means the policy or the clock moved"
      ),
      sum("fathom.snapshots.retention.errors",
        event_name: [:fathom, :snapshots, :retention],
        measurement: :errors,
        tags: [:dry_run],
        description:
          "Per-shard failures during the retention sweep (#18) — the sweep continues past them, so without this the only signal is a Logger.warning"
      ),
      sum("fathom.snapshots.retention.kept",
        event_name: [:fathom, :snapshots, :retention],
        measurement: :kept,
        tags: [:dry_run],
        description: "Snapshots retained by the GFS policy (#18) — the denominator for `dropped`"
      ),

      # Control plane / directory — buffered writes that did not land.
      sum("fathom.directory.flush_retry.count",
        event_name: [:fathom, :directory, :flush_retry],
        description:
          "Directory rows RE-BUFFERED after a failed batch flush — the recorder is deliberately off the hot path and never fails a checkout, so a Postgres problem shows up only here. Summed rather than counted: one event carries a whole batch"
      ),
      # Recorder throughput (expert review 2026-10-17 #21): rows written per flush batch, by kind.
      # Untagged — the shard id stays on the event metadata, never a label.
      sum("fathom.directory.flush.count", event_name: [:fathom, :directory, :flush]),
      sum("fathom.directory.flush_recorded.count",
        event_name: [:fathom, :directory, :flush_recorded]
      ),

      # Security — the control-plane refusals that aren't auth failures.
      counter("fathom.api.csrf_blocked.count",
        event_name: [:fathom, :api, :csrf_blocked],
        description:
          "Control-plane (/api) requests refused as cross-site (#27) — browsers re-send cached admin BasicAuth on cross-site submissions, so this is the signal an operator with /admin open visited a hostile page"
      ),

      # Tenant lifecycle — irreversible, and cross-node erase relies on a self-fence.
      counter("fathom.tenants.deleted.count",
        event_name: [:fathom, :tenants, :deleted],
        description:
          "Tenant deletions completed (#15) — irreversible erase of every stored object. Also audited to Postgres; this is the RATE view, where a runaway script shows up as a spike"
      ),
      counter("fathom.tenants.delete_discarded.count",
        event_name: [:fathom, :tenants, :delete_discarded],
        description:
          "DeleteJobs that exhausted every attempt (expert review 2026-10-12 #10) — a tombstoned tenant's data is STILL in storage; the hourly reconcile re-drives it, but a non-zero count means a long storage outage and an erasure that is overdue"
      ),
      counter("fathom.tenants.local_erased.count",
        event_name: [:fathom, :tenants, :local_erased],
        description:
          "Per-node local erases of a tombstoned tenant's coordinator and <id>.db* files (expert review 2026-10-15 #3). One per node per delete, plus the boot sweep's finds; a node that never reports one for a delete still holds the tenant's data"
      ),
      counter("fathom.tenants.local_erase_failed.count",
        event_name: [:fathom, :tenants, :local_erase_failed],
        description:
          "Local erases that did NOT happen because the data dir could not be listed (rv8 F7) — the tombstoned tenant's <id>.db* files may still be on this node. The boot sweep re-runs every tombstoned id and DeleteJob retries; a non-zero count is a node whose data dir is unreadable"
      ),
      counter("fathom.tenants.purge_while_held.count",
        event_name: [:fathom, :tenants, :purge_while_held],
        description:
          "Purges that deleted a live object while a REMOTE node still held the lease — correct by design (that node self-fences on its next fenced flush rather than resurrecting the object), but it makes a cross-node erase observable instead of silent. Untagged: the owner is another node's key, and the shard_id stays in the log"
      ),

      # Rebalancer — a fail-safe deferral, so silence here can mean 'working' or 'wedged'.
      counter("fathom.rebalancer.reconcile.skipped.count",
        event_name: [:fathom, :rebalancer, :reconcile, :skipped],
        description:
          "Stale pins the reconcile sweep declined to unpin because a handoff is still in its grace window — fail-safe and expected during a move, but a sustained rate means pins are never being reclaimed. Logged at :info only, so this was the sole way to see it"
      ),

      # Rollout / migration engine — progress, and the three ways it wedges.
      counter("fathom.migrator.shard_migrated.count",
        event_name: [:fathom, :migrator, :shard_migrated],
        description:
          "Shards that MOVED to a new version (once per shard that migrated, not once per attempt — the contract `chaos.sh rollout` asserts). Integrated, this is the rollout burndown; differentiated, it is the shards/s the deploy gate's ETA is computed from"
      ),
      counter("fathom.migrator.migration_stalled.count",
        event_name: [:fathom, :migrator, :migration_stalled],
        measurement: :attempt,
        description:
          "Per-shard migrations still snoozing past :migration_stall_after_ms. Retrying forever is correct (busy and lease-held both clear on their own), so this is the visibility half of the 2026-08-04 fix for a job that sat in `scheduled` at attempt 122/127 with an EMPTY errors array, failed: 0, no quarantine, and nothing above [info]. Untagged: the metadata `reason` is a passed-through error term, not a bounded set"
      ),
      counter("fathom.migrator.unbuildable_chain.count",
        event_name: [:fathom, :migrator, :unbuildable_chain],
        description:
          "Shards whose migration was CANCELLED because a version the chain needs is unknown or yanked. Cancelling is correct — the version will never exist again, and quarantining a healthy untouched shard would hide it from `laggards/2`, `shards_at_version/1` and a later fleet revert — but the shard is then permanently non-converging with nothing above [info] saying so, which is what this exists to surface. Non-zero after a `Migrator.yank/1` of a MIDDLE version means the release graph has a hole every shard below it must walk through, and the fix is a new release bridging it, not a retry. Two producers: a job cancelling (per shard), and the rollout sweep (`source: :rollout`, once per unbuildable stale version per reconcile run, since the sweep now leaves those shards out of its selection and the job never runs, audit 2026-11-28 #18). Untagged: `target`, `missing` and `version` are version numbers, unbounded as labels"
      ),
      counter("fathom.migrator.no_live_object.count",
        event_name: [:fathom, :migrator, :no_live_object],
        description:
          "Migration jobs CANCELLED because the shard has no stored object yet — it has never flushed (expert review 2026-09-29 #31). Routine: any Host-minted id registers an active v0 directory row, so a sweep enqueues it as a laggard with nothing to copy. It used to burn five attempts and then quarantine a healthy shard; now it cancels unmarked and the next sweep picks it up once it flushes. A steady high rate means sweeps are enqueuing ids that never get written. Untagged: `target` is a version number, unbounded as a label"
      ),
      counter("fathom.migrator.ledger.count",
        event_name: [:fathom, :migrator, :ledger],
        tags: [:result],
        description:
          "Migrations where Django's ledger disagreed with the version label (Fathom.Migrator.Ledger). result=repaired: the label was provably ahead and the chain replayed from the real version. refused: unreconcilable, shard quarantined with last_verify_status=ledger_mismatch. warned: MIGRATION_LEDGER_CHECK=warn let it through. Any refused needs a human; a burst of repaired means labels drifted fleet-wide and is worth explaining"
      ),
      counter("fathom.migrator.revert_no_retained_version.count",
        event_name: [:fathom, :migrator, :revert_no_retained_version],
        description:
          "Shards a fleet revert could not reach at all. The chain-jump case that used to dominate this is now HANDLED (2026-08-26): `shards.retained_version` records what the retain actually wrote, and a value below the target is restored and then migrated forward — see fathom.migrator.revert_climb_back. So non-zero here now means the column is NULL (a pre-column row, or RetirementJob dropped the copy past its retention window) or it named a version storage does not have. Still a PARTIAL revert: these shards are on the bad schema while `revert_status/1` reports remaining: 0, because it counts only active rows. Recovery is manual — restore from a snapshot, or roll forward with a fixed release. Untagged: to_version is a version number, unbounded as a label"
      ),
      counter("fathom.migrator.revert_climb_back.count",
        event_name: [:fathom, :migrator, :revert_climb_back],
        description:
          "Shards a fleet revert had to land BELOW its target and then migrate forward to reach it (2026-08-26). A cold-tail shard chain-migrates several versions in one job and retains only the version it came FROM, so a fleet-wide revert target it skipped has no retained copy; rather than leaving it on the bad schema, the revert restores what it does have and enqueues the climb back. Expected to be non-zero during any revert of a release that sat long enough for cold tenants to skip versions. WATCH IT ALONGSIDE `laggards`: each of these shards is briefly BELOW the fleet version, which the app's documented vN-1/vN tolerance does not cover, so a count that stays non-zero after the migration queue drains means the climb is not completing and those tenants are on a schema the app does not expect. Untagged: landed_at and target are version numbers, unbounded as labels"
      ),
      counter("fathom.migrator.inline_migrate_failed.count",
        event_name: [:fathom, :migrator, :inline_migrate_failed],
        description:
          "Inline migrate-on-touch failures — the shard is served at its OLD version and handed to the async rollout rather than failing the checkout. Sustained ⇒ the shard's schema is ahead of its fathom stamp (a direct `manage.py migrate` against a tenant does that) and the rollout will never converge it"
      ),
      counter("fathom.migrator.revert.count",
        event_name: [:fathom, :migrator, :revert],
        description:
          "Per-shard reverts to a previous version — a fleet pointer-flip backwards. Expected in a burst during a deliberate revert; unexpected at any other time. Untagged: from/to are version NUMBERS"
      ),

      # Capture — the template/fleet contract, and the two ways it silently diverges.
      counter("fathom.migrator.migration_gap.count",
        event_name: [:fathom, :migrator, :migration_gap],
        description:
          "Captures whose template `django_migrations` count jumped — migrations ran OUTSIDE capture (the `atomic = False` idiom runs autocommit and is invisible to it), so the fleet is missing DDL that this version and everything above it assume. `mix fathom.check_migrations` is the pre-flight gate; this is the late backstop firing"
      ),
      sum("fathom.migrator.migration_gap.gap",
        event_name: [:fathom, :migrator, :migration_gap],
        measurement: :gap,
        description: "How many template migrations capture never saw — the size of the divergence"
      ),
      counter("fathom.migrator.backwards_migrate.count",
        event_name: [:fathom, :migrator, :backwards_migrate],
        measurement: :count,
        description:
          "Backwards `manage.py migrate` runs detected on the capture template (#6) — the template moved DOWN while the fleet stayed up. Fleet undo is a fathom revert, never a Django backwards migrate; any occurrence means the two are diverging"
      ),
      sum("fathom.migrator.data_migration_captured.count",
        event_name: [:fathom, :migrator, :data_migration_captured],
        description:
          "Template-literal DML statements captured into a version (#26) — the shape that caps HEAD and freezes the rollout until an operator attaches a transform or approves it. Untagged: metadata carries the version NUMBER. Pairs with the review-block panel on /admin/migrations"
      ),
      sum("fathom.migrator.capture_pending_on_shutdown.count",
        event_name: [:fathom, :migrator, :capture_pending_on_shutdown],
        description:
          "Captured-but-unrecorded migrations still buffered when capture shut down — the template has advanced and the fleet has no version for it, which is the same divergence `migration_gap` catches later and more expensively"
      ),

      # Durability — flush LATENCY (the failure counter above only sees flushes that error).
      distribution("fathom.shard.flush.duration",
        event_name: [:fathom, :shard, :flush],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:outcome, :route],
        reporter_options: [buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000]],
        description:
          "Periodic durability-flush latency by outcome (uploaded / reconciled / skipped / error) and scan route (pinned_live / vacuum / none when the flush ended before choosing one; expert review 2026-10-21 r7 #2: the two routes cost differently, so an untagged series moves when the route mix does). Flushes that SUCCEED but crawl grow the RPO exactly like flushes that fail, and nothing measured that — `flush.failed` only counts the ones that error out"
      ),
      # Expert review 2026-10-21 r7 #2: the idle drop is prod's main durability producer
      # (SHARD_IDLE_MS < SHARD_FLUSH_INTERVAL_MS) and had no duration at all. Bounded tags.
      distribution("fathom.shard.drop_flush.duration",
        event_name: [:fathom, :shard, :drop_flush],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:outcome, :route],
        reporter_options: [buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000]],
        description:
          "Drop-flush (idle drop / drain / rebalance handoff) upload latency by outcome and drop route (checkpoint / snapshot / snapshot_compact; unknown when the bounded upload timed out). Excludes the fence check and the local drop"
      ),
      # A2 commit -> quorum-ack latency, the number the tenant's write actually waits on.
      distribution("fathom.replication.commit.duration",
        event_name: [:fathom, :replication, :commit],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:outcome, :mode],
        reporter_options: [buckets: [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]],
        description:
          "Replicated-commit latency from commit start to quorum decision, by outcome (ok / no_quorum / timeout / other) and mode (tenant / catch_up / idle_close: only mode=tenant is a cycle a tenant waited on). Tail growth here is the tenant-visible cost of a slow follower"
      ),
      # Caller-side total (includes Session mailbox wait + ensure_started) and the two stages
      # (expert review 2026-10-17 #10). total - commit.duration = the queue wait.
      distribution("fathom.replication.commit_total.duration",
        event_name: [:fathom, :replication, :commit_total],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:outcome],
        reporter_options: [buckets: [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]],
        description:
          "Replicated-commit latency as the CALLER sees it (Session mailbox wait + ensure_started + commit), by outcome. Compare with replication.commit.duration: the gap is queue wait"
      ),
      # Commit calls the Session dropped because their caller had already timed out (expert review
      # 2026-10-20 #5(a)). Nonzero means the Session was stalled long enough to queue past callers.
      counter("fathom.replication.commit_dropped.count",
        event_name: [:fathom, :replication, :commit_dropped],
        description:
          "Replicated-commit calls dropped unexecuted because the caller's timeout had already passed when the Session reached them (a stalled Session's queue)"
      ),
      # Deferred WAL sync (expert review 2026-10-21 #7, off by default): the per-round fdatasync's
      # own latency, and writes refused because it failed. Any nonzero failure count is an incident.
      distribution("fathom.replication.wal_sync.duration",
        event_name: [:fathom, :replication, :wal_sync],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:outcome],
        reporter_options: [buckets: [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]],
        description:
          "Deferred WAL fdatasync per Session commit round (REPLICATION_DEFERRED_WAL_SYNC), by outcome (ok / open_error / error)"
      ),
      counter("fathom.replication.wal_sync_failed.count",
        event_name: [:fathom, :replication, :wal_sync_failed],
        description:
          "Tenant writes refused (FILO_WAL_SYNC_FAILED) because the deferred WAL fdatasync failed or the shard's Session is poisoned"
      ),
      distribution("fathom.replication.commit_stage.duration",
        event_name: [:fathom, :replication, :commit_stage],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:stage, :reset, :skipped, :mode],
        reporter_options: [buckets: [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]],
        description:
          "Per-round commit stage latency: build (WAL read + stability recheck + compress) vs collect (quorum wait). reset=true is the first commit after a checkpoint (waits on the follower absorb); skipped=true is a round that skipped a follower with a push or seed in flight; mode as on replication.commit"
      ),
      distribution("fathom.replication.catchup.fails",
        event_name: [:fathom, :replication, :catchup],
        measurement: :fails,
        reporter_options: [buckets: [0, 1, 2, 3, 5, 8, 13]],
        description:
          "Backoff depth (consecutive refused catch-up rounds) each time a deferred catch-up is armed; sustained high values mean a follower that is not coming back"
      ),
      last_value("fathom.replication.lag.catching_up_shards",
        event_name: [:fathom, :replication, :lag],
        measurement: :catching_up_shards,
        description: "Shards whose replication Session has a catch-up retry armed (10 s poll)"
      ),
      counter("fathom.shard.open.failed.count",
        event_name: [:fathom, :shard, :open, :failed],
        description:
          "Coordinator opens that failed (lease lost, pull failed, corrupt object) — the coordinator stops with {:shutdown, _} and the checkout maps it to an error, so this is a tenant-visible open failure. Untagged: the metadata `reason` is a passed-through storage error"
      ),

      # Single-writer plumbing — the two events that prove the fence is working, not just failing.
      counter("fathom.shard.heartbeat.renewed.count",
        event_name: [:fathom, :shard, :heartbeat, :renewed],
        description:
          "Node-heartbeat renewals — liveness is O(nodes), so this is a flat, predictable rate and its ABSENCE is the signal. `heartbeat.lapsed` catches the lapse; this is the denominator that shows renewals stopped rather than the node going quiet"
      ),
      counter("fathom.shard.lease.release_retried.count",
        event_name: [:fathom, :shard, :lease, :release_retried],
        description:
          "Lease releases that hit a 412 and re-read to find the lock STILL OURS at a rotated etag, then finished the delete (the 2026-08-04 stuck-lease fix). Every one of these would previously have leaked a lock that no live node could ever steal — a tenant that serves normally but can NEVER migrate, snoozing forever with failed: 0"
      ),

      # Snapshots — the scheduler half (the retention/deletion half is above).
      sum("fathom.snapshots.scheduled.ok",
        event_name: [:fathom, :snapshots, :scheduled],
        measurement: :ok,
        description:
          "Snapshots taken by the hourly scheduler (#18) — the RPO for LOGICAL corruption is this cadence, not the 5s flush interval, so a stalled scheduler silently lengthens the only window that answers 'restore tenant acme to 09:00'"
      ),
      sum("fathom.snapshots.scheduled.error",
        event_name: [:fathom, :snapshots, :scheduled],
        measurement: :error,
        description:
          "Per-shard snapshot failures in the scheduled sweep (#18). `last_snapshot_at` is stamped only on SUCCESS, so a failing shard stays at the head of the rotation rather than being marked done — this is what says it is retrying, not converging"
      ),

      # Restore drill — the other two result streams (#48); `restore_drill.result` is above.
      counter("fathom.restore_drill.full_result.count",
        event_name: [:fathom, :restore_drill, :full_result],
        tags: [:status],
        description:
          "Full restore-drill outcomes (#48) — this one exercises the recovery PROCEDURE (fork → row-count compare → drop), not just whether the stored bytes read back. `fork_failed` means the recovery path itself is broken; `restored_mismatch` means it produced a database that is not the source"
      ),
      counter("fathom.restore_drill.snapshot_result.count",
        event_name: [:fathom, :restore_drill, :snapshot_result],
        tags: [:status],
        description:
          "Snapshot verification outcomes (#48). Snapshots are storage objects with no directory row, so the shard sampler never saw them — the one class of data a point-in-time recovery reaches for was the one class nothing checked"
      ),
      last_value("fathom.restore_drill.snapshot_coverage.coverage_runs",
        event_name: [:fathom, :restore_drill, :snapshot_coverage],
        measurement: :coverage_runs,
        description:
          "How many drill runs it takes to verify EVERY snapshot of a shard (#24). The drill rotates -- newest snapshot every run plus one older -- instead of re-downloading all ~35 of them every run. This publishes the period so the guarantee is checkable: if it climbs, retention widened and point-in-time coverage got slower without anyone deciding that"
      ),
      last_value("fathom.restore_drill.snapshot_coverage.held",
        event_name: [:fathom, :restore_drill, :snapshot_coverage],
        measurement: :held,
        description:
          "Snapshots a drilled shard holds. Against snapshot_coverage.verified this is the amplification factor the pre-#24 drill paid every run"
      ),
      last_value("fathom.restore_drill.snapshot_coverage.verified",
        event_name: [:fathom, :restore_drill, :snapshot_coverage],
        measurement: :verified,
        description:
          "Snapshots actually verified for a shard this run (1 or 2 after #24; it was `held` before)"
      ),

      # Lifecycle deny-set — the recovery half of the degraded counter above (#33).
      counter("fathom.tenants.denylist.recovered.count",
        event_name: [:fathom, :tenants, :denylist, :recovered],
        tags: [:kind],
        description:
          "A lifecycle deny set (tombstones/suspensions) finished loading after a degraded start (#33) — pairs with denylist.degraded so an alert can clear rather than needing a human to confirm recovery"
      ),

      # Capacity / admission — the tenant-visible refusals.
      counter("fathom.shards.novel_rate_limited.count",
        event_name: [:fathom, :shards, :novel_rate_limited],
        description:
          "Novel-shard opens refused by the NovelLimiter (429) — new-tenant minting hit the :novel_shard_rate budget"
      ),
      counter("fathom.shards.evicted.count",
        event_name: [:fathom, :shards, :evicted],
        description:
          "Idle shards LRU-evicted at the soft cap to admit a new open (#14) — node running at :max_open_shards; sustained ⇒ under-provisioned"
      ),
      counter("fathom.shards.pre_evicted.count",
        event_name: [:fathom, :shards, :pre_evicted],
        description:
          "Idle shards LRU-evicted in the background within :pre_evict_headroom of :max_open_shards (perf review 2026-10-21 #14), so admissions skip the inline drop — rising alongside shards.evicted ⇒ admissions outrun the evictor"
      ),

      # Liveness — the mass-self-fence precursor.
      counter("fathom.shard.heartbeat.lapsed.count",
        event_name: [:fathom, :shard, :heartbeat, :lapsed],
        description:
          "A node heartbeat lapsed (renewal didn't land within the TTL margin) — its shards become stealable; sustained ⇒ S3 reachability / mass self-fence risk"
      ),
      counter("fathom.shard.heartbeat.lapse_broadcast.count",
        event_name: [:fathom, :shard, :heartbeat, :lapse_broadcast],
        tags: [:inline],
        description:
          "Lapse notifications actually fanned out to coordinators, tagged by whether the dispatch ran INLINE in the heartbeat process (#18). Before this the path had no observable at all -- broadcast_lapse/1 swallows every failure, so a lapse that notified nobody looked like one that notified everybody. inline=true sustained means the task supervisor is unavailable and the heartbeat is paying a dispatch measured at p50 35ms against 30k subscribers, inside the critical path that ends the lapse"
      ),

      # Control-plane abuse throttles (#34): the admin BasicAuth brute-force lockout + the /api
      # request-rate limit. High-frequency security signals live here (not the Postgres audit log,
      # which would amplify a flood) — a rising floor ⇒ a brute-force / hammering attempt in progress.
      counter("fathom.admin_auth.failed.count",
        event_name: [:fathom, :admin_auth, :failed],
        description:
          "Failed admin-password (BasicAuth) attempts — the brute-force signal for the one shared admin credential (#8/#34)"
      ),
      counter("fathom.admin_auth.blocked.count",
        event_name: [:fathom, :admin_auth, :blocked],
        description:
          "Admin-auth requests refused with 429 because the source IP is locked out (too many failures in the window) (#34)"
      ),
      # Expert review 2026-10-10 panel2 W8: the same signals for /api Bearer keys, counted apart
      # so a key-guessing flood is distinguishable from a password one.
      counter("fathom.api_key_auth.failed.count",
        event_name: [:fathom, :api_key_auth, :failed],
        description: "Failed /api Bearer-key attempts — the brute-force signal for API keys"
      ),
      counter("fathom.api_key_auth.blocked.count",
        event_name: [:fathom, :api_key_auth, :blocked],
        description:
          "/api Bearer requests refused with 429 because the source is locked out after too many bad keys"
      ),
      counter("fathom.api.rate_limited.count",
        event_name: [:fathom, :api, :rate_limited],
        description:
          "Control-plane (/api) requests refused with 429 for exceeding the per-IP rate limit (#34)"
      ),

      # Lifecycle deny-set boot-load health (#33): the tombstone (410) / suspend (403) admission
      # gates load from the directory at boot and fast-retry a failed load (1s→30s) instead of
      # silently waiting the 5-min refresh. This counter fires on every retry the set is still
      # unloaded — a rising floor ⇒ a node's delete/suspend guarantees don't hold (Postgres
      # unreachable from that node). Low cardinality: one series per kind.
      counter("fathom.tenants.denylist.degraded.count",
        event_name: [:fathom, :tenants, :denylist, :degraded],
        tags: [:kind],
        description:
          "A lifecycle admission deny set (tombstones/suspensions) has an unloaded boot state and is retrying — the delete/suspend contract is not enforced on this node until it recovers (#33)"
      ),

      # Control plane — a stalled Oban is a silent migration/reconcile/rebalancer/retirement outage.
      counter("fathom.oban.job.exception.count",
        event_name: [:oban, :job, :exception],
        tags: [:queue],
        description:
          "Oban job failures by queue — migrations/reconcile/rebalancer/retirement/tenant-lifecycle progress; sustained ⇒ control-plane stall (often a Postgres incident, see operations.md)"
      ),

      # Control plane — the OTHER half (#18): the exception counter catches jobs that FAIL; these
      # catch jobs that DON'T RUN (a backlogged/paused queue, a wedged fleet-singleton cron leader).
      # Low cardinality: one series per configured queue / per cron worker.
      last_value("fathom.oban.queue.available",
        event_name: [:fathom, :oban, :queue],
        measurement: :available,
        tags: [:queue],
        description:
          "Available (runnable, not yet picked up) jobs per queue — a rising floor ⇒ the queue isn't draining (paused, or depth outpacing the concurrency limit)"
      ),
      last_value("fathom.oban.queue.retryable",
        event_name: [:fathom, :oban, :queue],
        measurement: :retryable,
        tags: [:queue],
        description:
          "Retryable (failed, awaiting backoff) jobs per queue — a rising floor ⇒ jobs are failing faster than they succeed"
      ),
      last_value("fathom.oban.queue.oldest_age_ms",
        event_name: [:fathom, :oban, :queue],
        measurement: :oldest_age_ms,
        tags: [:queue],
        unit: :millisecond,
        description:
          "Age of the oldest runnable (available) job per queue — high ⇒ the queue is backlogged/stalled and work is not being picked up (#18)"
      ),
      last_value("fathom.oban.cron.age_ms",
        event_name: [:fathom, :oban, :cron],
        measurement: :age_ms,
        tags: [:worker],
        unit: :millisecond,
        description:
          "Seconds since a fleet-singleton cron (reconcile/rebalance) last inserted a job — > 2× its period ⇒ leadership wedged and the cron silently stopped, zero exceptions (#18)"
      ),

      # Admin observability (expert review 2026-10-15 #10/#15/#17/#23): VM saturation, memory
      # breakdown, Directory.Recorder depth, and the collector's own cost.
      last_value("fathom.node.run_queue.normal",
        event_name: [:fathom, :node, :run_queue],
        measurement: :normal,
        description:
          "Run-queue length (normal); sustained > 0 on dirty_io means the NIF pool is saturated"
      ),
      last_value("fathom.node.run_queue.dirty_cpu",
        event_name: [:fathom, :node, :run_queue],
        measurement: :dirty_cpu,
        description:
          "Run-queue length (dirty_cpu); sustained > 0 on dirty_io means the NIF pool is saturated"
      ),
      last_value("fathom.node.run_queue.dirty_io",
        event_name: [:fathom, :node, :run_queue],
        measurement: :dirty_io,
        description:
          "Run-queue length (dirty_io); sustained > 0 on dirty_io means the NIF pool is saturated"
      ),
      last_value("fathom.node.scheduler_util.normal",
        event_name: [:fathom, :node, :scheduler_util],
        measurement: :normal,
        description:
          "Scheduler utilisation (normal), 0..1, averaged over the schedulers of that kind between polls"
      ),
      last_value("fathom.node.scheduler_util.dirty_cpu",
        event_name: [:fathom, :node, :scheduler_util],
        measurement: :dirty_cpu,
        description:
          "Scheduler utilisation (dirty_cpu), 0..1, averaged over the schedulers of that kind between polls"
      ),
      last_value("fathom.node.scheduler_util.dirty_io",
        event_name: [:fathom, :node, :scheduler_util],
        measurement: :dirty_io,
        description:
          "Scheduler utilisation (dirty_io), 0..1, averaged over the schedulers of that kind between polls"
      ),
      last_value("fathom.node.memory_breakdown.processes",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :processes,
        unit: :byte,
        description: ":erlang.memory/0 processes bytes"
      ),
      last_value("fathom.node.memory_breakdown.binary",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :binary,
        unit: :byte,
        description: ":erlang.memory/0 binary bytes"
      ),
      last_value("fathom.node.memory_breakdown.ets",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :ets,
        unit: :byte,
        description: ":erlang.memory/0 ets bytes"
      ),
      last_value("fathom.node.memory_breakdown.code",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :code,
        unit: :byte,
        description: ":erlang.memory/0 code bytes"
      ),
      last_value("fathom.node.memory_breakdown.atom",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :atom,
        unit: :byte,
        description: ":erlang.memory/0 atom bytes"
      ),
      last_value("fathom.node.memory_breakdown.system",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :system,
        unit: :byte,
        description: ":erlang.memory/0 system bytes"
      ),
      last_value("fathom.node.memory_breakdown.allocated_carriers",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :allocated_carriers,
        unit: :byte,
        description:
          "Bytes ERTS holds from the OS across all alloc_util carriers; compare with :erlang.memory (blocks) and rss"
      ),
      last_value("fathom.node.memory_breakdown.allocated_blocks",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :allocated_blocks,
        unit: :byte,
        description: "Live allocated block bytes across all alloc_util allocators"
      ),
      last_value("fathom.node.memory_breakdown.driver_carriers",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :driver_carriers,
        unit: :byte,
        description:
          "driver_alloc carrier bytes (all SQLite allocations); freed only when a carrier is completely empty"
      ),
      last_value("fathom.node.memory_breakdown.driver_blocks",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :driver_blocks,
        unit: :byte,
        description: "driver_alloc live block bytes (SQLite page caches, statements, schema)"
      ),
      last_value("fathom.node.memory_breakdown.driver_fragmentation",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :driver_fragmentation,
        description:
          "driver_carriers / driver_blocks; well above 1 after connection churn means freed SQLite memory is held, not returned to the OS"
      ),
      last_value("fathom.node.memory_breakdown.rss",
        event_name: [:fathom, :node, :memory_breakdown],
        measurement: :rss,
        unit: :byte,
        description: "Process resident set size from /proc/self/status (Linux only)"
      ),
      # Host-level tail attribution (expert review 2026-10-29 #1 / #17). Linux only: absent off Linux.
      last_value("fathom.node.vm_dirty_background_bytes",
        event_name: [:fathom, :node, :vm_dirty],
        measurement: :background_bytes,
        unit: :byte,
        description:
          "Effective vm.dirty_background_{bytes,ratio} threshold (dirty_background_bytes if set, else ratio x MemAvailable). Far above ~1 GB on a replicating node means writeback is batched into bursts every synchronous=FULL commit fsync waits behind; measure, do not assume lower is better (64 MB and 256 MB were worse than 1 GB on the rig)"
      ),
      last_value("fathom.node.host_memory.dirty",
        event_name: [:fathom, :node, :host_memory],
        measurement: :dirty,
        unit: :byte,
        description:
          "/proc/meminfo Dirty: page cache not yet written back. A sawtooth that climbs for ~30 s then collapses is a writeback burst"
      ),
      last_value("fathom.node.host_memory.writeback",
        event_name: [:fathom, :node, :host_memory],
        measurement: :writeback,
        unit: :byte,
        description: "/proc/meminfo Writeback: pages being written to disk right now"
      ),
      last_value("fathom.node.io_pressure.some_avg10",
        event_name: [:fathom, :node, :io_pressure],
        measurement: :some_avg10,
        description:
          "/proc/pressure/io some avg10: percent of the last 10 s in which at least one task stalled on I/O"
      ),
      last_value("fathom.node.io_pressure.full_avg10",
        event_name: [:fathom, :node, :io_pressure],
        measurement: :full_avg10,
        description:
          "/proc/pressure/io full avg10: percent of the last 10 s in which every non-idle task stalled on I/O"
      ),
      counter("fathom.node.long_schedule.count",
        event_name: [:fathom, :node, :long_schedule],
        tags: [:kind],
        description:
          "A process or port held a normal scheduler over 20 ms without yielding (:erlang.system_monitor long_schedule). Does not see dirty NIFs"
      ),
      sum("fathom.node.long_schedule.duration_ms",
        event_name: [:fathom, :node, :long_schedule],
        measurement: :duration_ms,
        tags: [:kind],
        description: "Total reported duration of long_schedule events, ms"
      ),
      counter("fathom.node.long_gc.count",
        event_name: [:fathom, :node, :long_gc],
        description: "A garbage collection took over 50 ms (:erlang.system_monitor long_gc)"
      ),
      sum("fathom.node.long_gc.duration_ms",
        event_name: [:fathom, :node, :long_gc],
        measurement: :duration_ms,
        description: "Total reported duration of long_gc events, ms"
      ),
      distribution("fathom.node.fsync_probe.duration_us",
        event_name: [:fathom, :node, :fsync_probe],
        measurement: :duration,
        reporter_options: [
          buckets: [
            250,
            500,
            1_000,
            2_000,
            5_000,
            10_000,
            25_000,
            50_000,
            100_000,
            250_000,
            500_000,
            1_000_000,
            2_500_000
          ]
        ],
        description:
          "FSYNC_PROBE only: 4 KiB write + fdatasync to <shard_data_dir>/.fsync_probe once a second, microseconds. The wait a synchronous=FULL commit sees behind writeback"
      ),
      counter("fathom.node.fsync_probe_error.count",
        event_name: [:fathom, :node, :fsync_probe_error],
        description: "FSYNC_PROBE only: probe rounds whose write or fdatasync failed"
      ),
      last_value("fathom.directory.recorder.buffered",
        event_name: [:fathom, :directory, :recorder],
        measurement: :buffered,
        description:
          "Shard-access rows buffered in the Directory Recorder awaiting upsert; growing with last_flush_age_ms means Postgres is unreachable"
      ),
      last_value("fathom.directory.recorder.flush_buffered",
        event_name: [:fathom, :directory, :recorder],
        measurement: :flush_buffered,
        description: "Durable-flush-time rows buffered in the Directory Recorder awaiting upsert"
      ),
      last_value("fathom.directory.recorder.last_flush_age_ms",
        event_name: [:fathom, :directory, :recorder],
        measurement: :last_flush_age_ms,
        unit: :millisecond,
        description: "Time since the Directory Recorder last completed a flush cycle"
      ),
      last_value("fathom.admin.collector.tick_ms",
        event_name: [:fathom, :admin, :collector],
        measurement: :tick_ms,
        unit: :millisecond,
        description: "Wall time of one admin MetricsCollector tick (scrape + parse + derive)"
      )
    ]
  end

  @doc """
  Freeze the `:telemetry` handler table into `persistent_term` once boot-time attaches are done
  (expert review 2026-10-20 #34). Without it every hot `:telemetry.execute` copies the matching
  handler records out of ETS (measured `[:fathom,:shard,:query]` 374 -> 99 ns, `checkout.stop`
  303 -> 53 ns). Later `attach`/`detach` still work but each becomes a `persistent_term` update
  (a global GC scan), so they should stay rare: reporter restarts, `Rpo`, the bench harness.
  Needs telemetry >= 1.3 (`persist/0`; the lock is on 1.4.2). Gated by `:telemetry_persist`
  (default true; off in test, where the suite attaches and detaches handlers constantly).
  """
  @spec persist_handlers() :: :ok
  def persist_handlers do
    if Application.get_env(:fathom, :telemetry_persist, true), do: :telemetry.persist(), else: :ok
  end

  @doc false
  def measure_active_shards do
    :telemetry.execute([:fathom, :shards], %{active: Fathom.Shards.open_count()}, %{})
  end

  # --- OpenTelemetry span bridge: the checkout :telemetry.span -> an OTel trace span ---

  # Default FALSE: the bridge's handlers run inline in the checkout caller (span ctx alloc,
  # active-span ETS insert/delete) and the default `always_on` sampler makes them full
  # recording spans — pure per-checkout cost when no collector consumes them. runtime.exs
  # flips this true alongside the exporter when OTEL_EXPORTER_OTLP_ENDPOINT is set, so the
  # documented "traces are env-gated on the endpoint" posture is now literally true
  # (expert review 2026-07-23 #3). Public (@doc false) so the default is pinned by test.
  @doc false
  def otel_spans?, do: Application.get_env(:fathom, :otel_spans, false)

  defp attach_otel_span_bridge do
    # Detach first so a supervisor restart re-attaches cleanly.
    :telemetry.detach(@otel_handler)

    :telemetry.attach_many(
      @otel_handler,
      [
        [:fathom, :shards, :checkout, :start],
        [:fathom, :shards, :checkout, :stop],
        [:fathom, :shards, :checkout, :exception]
      ],
      &__MODULE__.handle_otel_event/4,
      %{}
    )
  end

  @doc false
  def handle_otel_event([:fathom, :shards, :checkout, :start], _measurements, meta, _config) do
    OpentelemetryTelemetry.start_telemetry_span(@tracer_id, "shards.checkout", meta, %{
      kind: :internal
    })
  end

  def handle_otel_event([:fathom, :shards, :checkout, :stop], _measurements, meta, _config) do
    ctx = OpentelemetryTelemetry.set_current_telemetry_span(@tracer_id, meta)

    OpenTelemetry.Span.set_attributes(ctx, %{
      "fathom.shard_id" => meta.shard_id,
      "fathom.checkout.outcome" => to_string(meta.outcome)
    })

    OpentelemetryTelemetry.end_telemetry_span(@tracer_id, meta)
  end

  def handle_otel_event([:fathom, :shards, :checkout, :exception], _measurements, meta, _config) do
    ctx = OpentelemetryTelemetry.set_current_telemetry_span(@tracer_id, meta)
    OpenTelemetry.Span.set_attributes(ctx, %{"fathom.checkout.error" => true})
    OpentelemetryTelemetry.end_telemetry_span(@tracer_id, meta)
  end
end
