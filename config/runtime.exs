import Config

# The ONE strict integer parser for env values (expert review 2026-11-06 #8): the whole string
# must be an integer (`{n, ""}`, surrounding whitespace trimmed), otherwise the boot fails NAMING
# the variable. A bare `String.to_integer/1` raised an unnamed ArgumentError, and a lenient
# `Integer.parse` `{n, _}` silently truncated "12abc" to 12. It takes the variable name and the
# raw value, and does not read the environment itself, so `Fathom.ConfigurationDocTest`'s scan
# sees the knob on the line that reads it.
parse_int! = fn name, raw ->
  case Integer.parse(String.trim(raw)) do
    {n, ""} -> n
    _ -> raise "#{name} must be an integer, got: #{inspect(raw)}"
  end
end

# config/runtime.exs is executed for all environments, including
# during releases. It is executed after compilation and before the
# system starts, so it is typically used to load production configuration
# and secrets from environment variables or elsewhere. Do not define
# any compile-time configuration in here, as it won't be applied.
# The block below contains prod specific runtime configuration.

# ## Using releases
#
# If you use `mix release`, you need to explicitly enable the server
# by passing the PHX_SERVER=true when you start it:
#
#     PHX_SERVER=true bin/fathom start
#
# Alternatively, you can use `mix phx.gen.release` to generate a `bin/server`
# script that automatically sets the env var above.
if System.get_env("PHX_SERVER") do
  config :fathom, FathomWeb.Endpoint, server: true
end

config :fathom, FathomWeb.Endpoint,
  http: [port: parse_int!.("PORT", System.get_env("PORT", "4000"))]

# Optional web-endpoint bind IP (any env) — WEB_BIND_IP=0.0.0.0 to reach the dashboard from the LAN.
# Unset ⇒ the per-env default (dev binds loopback). NB: on 0.0.0.0 the /admin dashboard is reachable
# on every interface with the configured BasicAuth creds (dev default admin/admin — set
# ADMIN_USER/ADMIN_PASS before exposing it). The prod block below sets its own bind.
if bind = System.get_env("WEB_BIND_IP") do
  case :inet.parse_address(String.to_charlist(bind)) do
    {:ok, ip} -> config :fathom, FathomWeb.Endpoint, http: [ip: ip]
    {:error, _} -> raise "WEB_BIND_IP is not a valid IP address: #{inspect(bind)}"
  end
end

# OpenTelemetry OTLP trace export — enabled only when an endpoint is set, so it stays a no-op
# in dev/test/CI and in any deploy without a collector (config/config.exs defaults to :none).
# The exporter also honors the standard OTEL_EXPORTER_OTLP_* env vars (headers, protocol).
# The checkout-span bridge (:otel_spans) attaches together with the exporter: without a
# collector its handlers built recording spans on every checkout and exported them to
# nothing (expert review 2026-07-23 #3).
if otlp_endpoint = System.get_env("OTEL_EXPORTER_OTLP_ENDPOINT") do
  config :opentelemetry, traces_exporter: {:opentelemetry_exporter, %{}}
  config :opentelemetry_exporter, otlp_endpoint: otlp_endpoint
  config :fathom, otel_spans: true

  # Trace sampling ratio for ROOT spans (expert review 2026-10-19 #20). Unset keeps the SDK default
  # (parent_based over always_on: every checkout span is recorded and exported, and the batch queue
  # of 2048 silently drops spans at ~7k spans/s anyway). A value in [0, 1] switches to
  # parent_based + trace_id_ratio_based, so an incoming sampled trace is still honoured.
  # Anything else raises at boot rather than silently tracing everything.
  case System.get_env("OTEL_TRACES_SAMPLER_RATIO") do
    nil ->
      :ok

    raw ->
      case Float.parse(raw) do
        {ratio, ""} when ratio >= 0.0 and ratio <= 1.0 ->
          config :opentelemetry,
            sampler: {:parent_based, %{root: {:trace_id_ratio_based, ratio}}}

        _ ->
          raise "OTEL_TRACES_SAMPLER_RATIO must be a number in [0, 1], got: #{inspect(raw)}"
      end
  end
end

# ---- Shard-plane deploy knobs (env-gated, any config_env) --------------------------------
# These configure the shard data plane for real deployments (a release in a container, the
# deploy/chaos rig). Unset ⇒ the compile-time defaults (Local storage under System.tmp_dir!),
# so dev/test are unaffected.

# An optional integer env var: unset, empty, or non-positive ⇒ nil, so the reading module falls
# back to its own default rather than to 0. A malformed value (not a whole integer) fails the boot,
# naming the variable (see `parse_int!` above).
env_int = fn name ->
  case System.get_env(name) do
    nil ->
      nil

    "" ->
      nil

    v ->
      case parse_int!.(name, v) do
        n when n > 0 -> n
        _ -> nil
      end
  end
end

# The strict integer knob with a floor (cleanliness audit 2026-11-13 #14): unset or empty is nil (compose
# passes `X: "${X:-}"` for an unset variable), surrounding whitespace is trimmed (`"2000\n"` from a secrets
# file), the whole string must be an integer, and a value below `min` (nil = no floor) RAISES, naming
# the variable and what it wants. `what` is that phrase ("a non-negative integer (ms)"), so each knob keeps
# its own message. It is the same `{n, ""}` rule as `parse_int!` above, repeated here rather than called
# because `parse_int!` raises its own generic message and these messages are pinned per knob.
#
# Several knobs used to hand-roll this with `Integer.parse` and differed: some trimmed and some did not
# (`POOL_DRAIN_GRACE_MS="2000\n"` failed the boot while `SHARD_IDLE_MS` accepted it), some treated empty as
# an error and some as unset, and `env_nonneg_int` silently IGNORED a negative, the "typo reads as
# configured and does nothing" failure `env_bool` fixed for booleans (2026-11-07 #81).
#
# NB: `Fathom.ConfigurationDocTest` and `Fathom.EnvReachabilityTest` match this helper by NAME, like the
# others below.
env_int_min! = fn name, min, what ->
  case System.get_env(name) do
    nil ->
      nil

    "" ->
      nil

    raw ->
      case Integer.parse(String.trim(raw)) do
        {n, ""} when min == nil or n >= min -> n
        _ -> raise "#{name} must be #{what}, got: #{inspect(raw)}"
      end
  end
end

# Same, but 0 is a VALUE rather than a rejection. For knobs where zero means "disable this bound"
# (the replication byte caps), `env_int` above would silently ignore the one setting an operator
# reaches for in an incident — it returns nil for 0, which leaves the default in place. A NEGATIVE
# raises (it used to be silently ignored; see `env_int_min!`).
env_nonneg_int = fn name ->
  case System.get_env(name) do
    nil ->
      nil

    "" ->
      nil

    v ->
      case parse_int!.(name, v) do
        n when n >= 0 -> n
        _ -> raise "#{name} must be a non-negative integer, got: #{inspect(v)}"
      end
  end
end

# A TRI-STATE boolean env var: "true"/"1" ⇒ true, "false"/"0" ⇒ false (case-insensitive, surrounding
# whitespace trimmed), unset or empty ⇒ nil, meaning "say nothing" so the compiled default survives.
# ANYTHING ELSE RAISES, naming the variable (expert review 2026-11-07 #81).
#
# Until then an unrecognised string was `nil` too, which the 2026-11-06 #8 sweep kept on purpose
# ("same results on every input"). That decision was wrong for booleans: `REPLICATION_ENABLED=False`
# or `=no` left a defaults-ON gate ON, and `REPLICATION_FSYNC=yes`, `TENANT_NOMUTEX=on`,
# `ALLOW_UNANCHORED_ROUTING=ye` silently left a safety gate OFF — the typo reads as configured and
# does nothing. 2026-11-06 #8 concerned integers (`parse_int!`), not this third state. Empty stays
# `nil` because compose files pass `X: "${X:-}"` for an unset variable. Case-folding is accepted
# ("TRUE" is unambiguous); other spellings ("yes", "on") are not, so a deployment that wrote them
# gets a boot error rather than a silently-ignored gate.
#
# A flag that defaults OFF reads it as `if env_bool.("X") == true`. A flag that defaults ON branches
# on all three states (`case`), because an operator needs a way to turn it off short of editing
# config and rebuilding, which is not a flag, it is a hardcode with extra steps. The A2 gates below
# were the first to need that.
#
# NB: `Fathom.ConfigurationDocTest` scans this file for env-var names by matching the helper forms
# by NAME. Adding a helper without adding it to that regex makes every knob read through it
# invisible to the doc-completeness guard — which already happened once with `env_int`.
env_bool = fn name ->
  case System.get_env(name) do
    nil ->
      nil

    raw ->
      case raw |> String.trim() |> String.downcase() do
        "" -> nil
        v when v in ~w(true 1) -> true
        v when v in ~w(false 0) -> false
        _ -> raise "#{name} must be true, false, 1 or 0 (or unset), got: #{inspect(raw)}"
      end
  end
end

# Storage backend for shard files. SHARD_STORAGE=s3 selects the S3 backend and reads its
# connection settings; the boot fence probe (Fathom.BootChecks.check_storage_fence!) then
# verifies the store enforces conditional writes before serving a byte.
case System.get_env("SHARD_STORAGE") do
  nil ->
    :ok

  "local" ->
    config :fathom, :shard_storage, Fathom.Shard.Storage.Local

  "s3" ->
    config :fathom, :shard_storage, Fathom.Shard.Storage.S3

    config :fathom, Fathom.Shard.Storage.S3,
      bucket: System.get_env("S3_BUCKET") || raise("SHARD_STORAGE=s3 requires S3_BUCKET"),
      region: System.get_env("S3_REGION", "us-east-1"),
      # Optional override for S3-compatible stores (MinIO, R2, Tigris). Unset ⇒ AWS.
      endpoint: System.get_env("S3_ENDPOINT"),
      # MinIO and R2 need path-style addressing (endpoint/bucket/key).
      path_style: env_bool.("S3_PATH_STYLE") == true,
      prefix: System.get_env("S3_PREFIX", ""),
      access_key_id: System.get_env("AWS_ACCESS_KEY_ID"),
      secret_access_key: System.get_env("AWS_SECRET_ACCESS_KEY"),
      token: System.get_env("AWS_SESSION_TOKEN"),
      # Finch pool sizing (expert review 2026-07-24 #14). The defaults (200/1) are the measured
      # knee on the LOCALHOST MinIO rig — past ~200 connections that server saturates, so
      # `pool_count` can only show a win against real S3. Without these env vars that
      # localhost-derived number was baked into every release with no way to tune a deployment.
      pool_size: env_int.("S3_POOL_SIZE"),
      pool_count: env_int.("S3_POOL_COUNT"),
      conn_max_idle_time: env_int.("S3_CONN_MAX_IDLE_MS")

  other ->
    raise "SHARD_STORAGE must be \"s3\" or \"local\", got: #{inspect(other)}"
end

# TEST-STORE escape hatch for the boot fence's conditional-DELETE probe (expert review #8). A store
# that does not implement conditional DELETE (MinIO answers a stale-etag If-Match DELETE 204, not
# 412) cannot pass it, so the chaos rig sets this to boot on MinIO. NEVER set in production: the
# guard exists to refuse a store the lock-release fence (#22) cannot trust. Default OFF ⇒ strict.
if env_bool.("SHARD_STORAGE_ALLOW_WEAK_CONDITIONAL_DELETE") do
  config :fathom, :allow_weak_conditional_delete, true
end

# Lock-lifecycle trace (jepsen 2026-11-14 hard-1 root-cause hunt): logs, at :info, every S3 lock
# acquire branch (what lock body was read, the claim computed) and every release. Off by default; the
# chaos rig turns it on. One line per acquire/release, so not for a 1024-tenant fleet.
case System.get_env("SHARD_ACQUIRE_TRACE") do
  nil ->
    :ok

  value ->
    if String.downcase(String.trim(value)) == "debug" do
      # `debug` = the info tier plus the verbose `lock-debug` lines (`Storage.trace_debug/4`).
      config :fathom, :acquire_trace, :debug
    else
      if env_bool.("SHARD_ACQUIRE_TRACE"), do: config(:fathom, :acquire_trace, true)
    end
end

# Boot guard override (expert review 2026-10-10 #8): a prod node refuses to boot without the
# fathom_udf SQLite extension unless this acknowledges the degraded posture.
if env_bool.("ALLOW_NO_UDF") do
  config :fathom, :allow_no_udf, true
end

# Boot guard override (expert review 2026-11-07 #8): a prod node on the Local store (the default
# when SHARD_STORAGE is unset) with replication on / followers set refuses to boot, because Local's
# lease is node-local and a fleet on it split-brains at the first remap. This acknowledges that a
# single active writer is guaranteed some other way. It does NOT cover LB_BACKENDS.
if env_bool.("ALLOW_LOCAL_STORAGE") do
  config :fathom, :allow_local_storage, true
end

# Per-stream Hrana idle timeout (ms). Filo's default is 10s and fathom used to pass nothing, so
# this was unreachable on a deployed release (expert review 2026-07-24 #22). It bounds CLIENT THINK
# TIME inside an open transaction, not the server: a stream holds live transaction state, and
# expiring it mid-transaction discards acked work as an opaque STREAM_NOT_FOUND. Each held stream
# costs one shard checkout and ~3 fds, and :max_checkouts_per_shard caps per-tenant exposure.
# Do NOT set this to a value that never expires.
if ms = env_int.("HRANA_STREAM_IDLE_MS") do
  config :fathom, :hrana_stream_idle_ms, ms
end

# --- Per-query resource bounds (expert review 2026-08-26 #15) --------------------------------
#
# All three existed in the code and NONE had env wiring, so an operator running a release could
# not turn any of them on without a code change. That mattered most for :query_timeout_ms, because
# `Connection.with_deadline/3` — and therefore `Sqlite3.cancel/1` — only runs when it is set: the
# 2026-07-24 #1 fix made a busy-handler wait CANCELLABLE, and nothing in a default deployment ever
# cancelled it. With `set_busy_timeout(conn, 5000)` and `+SDio 10` (rel/vm.args.eex), ten
# concurrently lock-blocked statements park the ENTIRE dirty-IO scheduler pool for 5 s — node-wide,
# not per-tenant.
#
# It also invalidated an earlier decision: the 2026-07-19 #25 note closed the per-tenant
# rate-limit finding on the grounds that noisy-neighbour was "already covered by the per-query
# resource bounds". Those bounds were not reachable.
#
# QUERY_TIMEOUT_MS defaults to 30_000 ms in prod (`config/config.exs`, `:query_timeout_ms`);
# set 0 to opt out and restore the unbounded park.
if ms = env_nonneg_int.("QUERY_TIMEOUT_MS") do
  config :fathom, :query_timeout_ms, if(ms == 0, do: nil, else: ms)
end

if n = env_nonneg_int.("QUERY_MAX_ROWS") do
  config :fathom, :query_max_rows, if(n == 0, do: nil, else: n)
end

# Per-shard concurrent-stream cap. Library default: unlimited. PROD DEFAULT 256 (expert review
# 2026-10-08 #8): each held stream is one connection with up to `:shard_cache_size_kb` of page
# cache + ~3 fds, so uncapped, one tenant's stream leak scales its memory and fds with nothing in
# the way. A Django worker/thread holds ONE stream (`CONN_MAX_AGE=None`, docs/quickstart-django.md),
# and the LB sends every worker of a tenant to that tenant's one node, so this cap is the tenant's
# whole app-tier concurrency. 64 was tried first and refused by the bench gate: the same-shard
# contention metric runs schedulers × 4 = 72 workers on one shard, which is also what a modest app
# fleet (say 20 pods × 4 workers) looks like. 256 still bounds one tenant at 256 × 2 MiB = 512 MiB
# of cache and ~768 fds. Past the cap a checkout is refused as a retryable 503 `FILO_SHARD_BUSY`.
# MAX_CHECKOUTS_PER_SHARD=0 restores unlimited.
if config_env() == :prod do
  case env_nonneg_int.("MAX_CHECKOUTS_PER_SHARD") do
    nil -> config :fathom, :max_checkouts_per_shard, 256
    0 -> config :fathom, :max_checkouts_per_shard, nil
    n -> config :fathom, :max_checkouts_per_shard, n
  end
else
  if n = env_nonneg_int.("MAX_CHECKOUTS_PER_SHARD") do
    config :fathom, :max_checkouts_per_shard, if(n == 0, do: nil, else: n)
  end
end

# Node-wide SQLite soft heap limit, in bytes (expert review 2026-10-08 #8). The per-connection
# `:shard_cache_size_kb` ceiling multiplies by held streams with no node-wide bound; this is that
# bound. It is SOFT: past it SQLite recycles cache pages instead of growing, it never fails a
# statement, so the cost of setting it too low is page re-reads (usually from the OS page cache —
# a pread + copy), not errors. Applied once at boot by `Fathom.Application` from a trusted
# connection (`Fathom.Shard.Connection.apply_soft_heap_limit/0`); process-global in SQLite.
#
# PROD DEFAULT 8 GiB, chosen to err generous: the heaviest measured regime, `served-data`
# (docs/reviews/fleet-density-2026-07-10.md: 10k held data-bearing streams/node at ~640 KiB each
# vs ~220 KiB without data), puts at most ~420 KiB × 10k ≈ 4 GiB/node in SQLite's heap. CAVEAT
# (expert review 2026-10-21 #18): that ~420 KiB was measured on the 6-table keystone schema. Each
# connection holds its own schema copy, and a Django-sized schema (45 tables / 114 indexes) measured
# ~250 KiB per served connection vs ~187 KiB keystone (`served_django_kb_per_shard`, +34%; SQLite-only
# probe: 60 tables/120 idx = +68%), so re-derive this for a schema-heavy fleet: 10k × (420 + ~65) ≈
# 4.6 GiB for the Django case, still inside the 8 GiB default but with less than 2× headroom. So 8 GiB
# leaves 2× headroom over everything we have measured while cutting the 60 GB worst-case tail
# (2 MiB × 30k streams) by ~7×. A fixed number rather than a fraction of system RAM on purpose: in
# a container `memsup` reports the HOST's memory, not the cgroup limit, so a derived default would
# be wrong exactly where it matters. On a node with less than ~16 GiB, set it lower.
# SHARD_SOFT_HEAP_LIMIT_BYTES=0 turns it off (SQLite's default: no limit).
if config_env() == :prod do
  case env_nonneg_int.("SHARD_SOFT_HEAP_LIMIT_BYTES") do
    nil -> config :fathom, :shard_soft_heap_limit_bytes, 8 * 1024 * 1024 * 1024
    0 -> config :fathom, :shard_soft_heap_limit_bytes, nil
    n -> config :fathom, :shard_soft_heap_limit_bytes, n
  end
else
  if n = env_nonneg_int.("SHARD_SOFT_HEAP_LIMIT_BYTES") do
    config :fathom, :shard_soft_heap_limit_bytes, if(n == 0, do: nil, else: n)
  end
end

# Per-connection prepared-statement cache budget, in SQLite statement bytes (expert review
# 2026-10-20-2027 #7). Default 256 KiB in every env (`Fathom.Shard.Connection`), beside the
# 64-entry count cap. A 29-column Django SELECT holds 10-19 KiB, so the default keeps ~25 wide
# statements per stream; an app cycling more distinct wide statements than that per connection
# re-prepares (measured: 32 distinct wide statements, Zipf access, 100% -> 90% hits). Raise it for
# such an app if memory allows. STMT_CACHE_BYTES=0 turns the byte bound off (count cap only).
if n = env_nonneg_int.("STMT_CACHE_BYTES") do
  config :fathom, :stmt_cache_bytes, if(n == 0, do: nil, else: n)
end

# --- Herd-derived storm brakes (expert review 2026-08-26 #13b and #16) ------------------------
#
# Both replace a FIXED window with one derived from the open-shard population, and both are the
# knob an operator reaches for while watching the exact incident they bound. Wired here for the
# same reason #15 exists: a brake nobody can reach on a running release is not a brake.
#
# The lapse revalidation spread. Target `check_lease` GETs per second across the node when a
# heartbeat lapse broadcasts to every open coordinator at once. Lower = gentler on the object
# store during a lapse, at the cost of coordinators revalidating later.
if n = env_int.("LAPSE_REVALIDATIONS_PER_SEC") do
  config :fathom, :lapse_revalidations_per_sec, n
end

# The flush-gate refusal backoff. Target gate PROBES per second when more shards are dirty than
# the concurrency cap allows through. Lower = fewer wakeups during a node-wide flush backlog, at
# the cost of a refused shard waiting longer for its slot. Capped at one flush interval regardless.
if n = env_int.("FLUSH_GATE_PROBE_TARGET_PER_SEC") do
  config :fathom, :flush_gate_probe_target_per_sec, n
end

# Scheduled point-in-time snapshots (expert review 2026-08-01 #18). Both jobs are fleet singletons
# on the Oban crontab and INERT until sized here.
#
# The live durable object is overwritten every :shard_flush_interval_ms (library default 5 s; prod
# default 300 s, set below), so without these the last-good state for a LOGICAL corruption — the
# more common incident — is gone within seconds (5 s) to minutes (300 s). Snapshots are the only answer to "restore tenant acme to 09:00".
if n = env_int.("SNAPSHOT_SCHEDULE_SAMPLE") do
  config :fathom, :snapshot_schedule_sample, n
end

if n = env_int.("SNAPSHOT_RETENTION_SAMPLE") do
  config :fathom, :snapshot_retention_sample, n
end

# Grandfather-father-son policy, e.g. "24h,7d,4w" ⇒ keep the newest snapshot in each of the last
# 24 populated hours, 7 populated days and 4 populated ISO weeks. Only snapshots the scheduler
# created (labelled `auto`) are ever eligible; a manual one is never expired.
if spec = System.get_env("SNAPSHOT_RETENTION") do
  policy =
    spec
    |> String.split(",", trim: true)
    |> Enum.reduce(%{}, fn part, acc ->
      case Integer.parse(String.trim(part)) do
        {n, "h"} -> Map.put(acc, :hourly, n)
        {n, "d"} -> Map.put(acc, :daily, n)
        {n, "w"} -> Map.put(acc, :weekly, n)
        _ -> raise "SNAPSHOT_RETENTION: expected e.g. \"24h,7d,4w\", got #{inspect(part)}"
      end
    end)

  # AN EMPTY POLICY IS "KEEP NOTHING", NOT "NOT CONFIGURED" (expert review 2026-08-20 #13).
  # `String.split("", ",", trim: true)` is `[]`, so the reduce returns its `%{}` accumulator and the
  # raise above — which lives inside the per-part branch — never runs. `RetentionJob.policy/0` then
  # matched `%{} = policy` (any map, including the empty one) and `Retention.plan/3` evaluated
  # `Map.get(policy, granularity, 0)` for all three buckets. Every automatic snapshot of every
  # tenant deleted on the next hourly tick, with a normal success log.
  #
  # `""` is not exotic: `System.get_env/1` returns it for a set-but-empty variable, and
  # `SNAPSHOT_RETENTION: "${SNAPSHOT_RETENTION:-}"` is the exact passthrough shape this repo
  # already uses for a dozen variables in `deploy/chaos/docker-compose.yml`. So the act that
  # triggers it is the act of enabling the feature.
  #
  # A policy that would delete 100% of every shard's snapshots refuses to boot rather than running.
  if policy == %{} or Enum.all?(policy, fn {_k, n} -> n == 0 end) do
    raise "SNAPSHOT_RETENTION=#{inspect(spec)} parses to a policy that keeps NOTHING " <>
            "(#{inspect(policy)}) — every automatic snapshot of every tenant would be deleted on " <>
            "the next hourly tick. Give it a real policy (e.g. \"24h,7d,4w\") or UNSET the " <>
            "variable to leave retention off."
  end

  config :fathom, :snapshot_retention, policy
end

# The Django-compatibility SQLite extension (expert review 2026-08-01 #19). Unset means "load
# priv/sqlite_ext/ if the artifact is there", which is what makes an unchanged Django app work
# without an operator having to discover a flag.
#
#   SQLITE_EXTENSION=false          disable — Django's ~35 UDFs become unavailable and its
#                                   __year / __date / Trunc* / __regex lookups raise
#                                   OperationalError, i.e. fathom's pre-#19 behaviour.
#   SQLITE_EXTENSION=/path/to.so    load that file instead of the bundled one.
#
# Loading requires briefly enabling SQLite's extension mechanism; `Fathom.Shard.Extension` closes
# it again before the connection is used, and a failure to close fails the open. See its moduledoc.
case System.get_env("SQLITE_EXTENSION") do
  nil -> :ok
  "false" -> config :fathom, :sqlite_extension, false
  path -> config :fathom, :sqlite_extension, path
end

# How long an idle stream process waits before hibernating (ms). A WebSocket stream lives for hours
# between requests while holding its heap; hibernation gives that back. Raise it if a workload is
# burst-heavy enough that the hibernate/wake pair costs more than the heap it reclaims.
if ms = env_int.("HRANA_STREAM_HIBERNATE_MS") do
  config :fathom, :hrana_stream_hibernate_ms, ms
end

# How many listen sockets the Hrana listener binds (expert review 2026-07-24 #6). The default of 4
# uses ThousandIsland's `reuseport` multi-queue path so acceptors don't all contend on one kernel
# accept queue. `1` is the documented escape hatch — ThousandIsland FAILS STARTUP if the platform
# refuses `reuseport`, so an operator on an exotic kernel needs a way out. That escape hatch was
# compile-time only until now, i.e. unreachable on a release: a node that boot-looped on this could
# not be recovered without a rebuild. It is also the A/B seam (1 vs 4) for the accept-queue claim.
if n = env_int.("HRANA_LISTEN_SOCKETS") do
  config :fathom, :hrana_listen_sockets, n
end

# Kernel accept-queue depth per listen socket. Pairs with HRANA_LISTEN_SOCKETS: together they are
# the two halves of the accept-path fix, and each wants its own A/B. Silently clamped to the OS
# `net.core.somaxconn`, so raising that is a separate node-provisioning step.
if n = env_int.("HRANA_BACKLOG") do
  config :fathom, :hrana_backlog, n
end

# How often Bandit runs a forced full GC on an HTTP/1 connection process, in requests (expert
# review 2026-07-24 #40). Bandit's default is 5, which suits a connection serving a handful of
# requests; fathom's is LB-pooled and serves thousands. Raising it trades connection-process
# memory (× 30k held connections) for fewer forced sweeps — measure BOTH before moving it:
# `chaos.sh tpc-fleet` for throughput and `chaos.sh served` for RSS/shard.
if n = env_int.("HRANA_GC_EVERY_N") do
  config :fathom, :hrana_gc_every_n, n
end

# Compression for stored shard objects (expert review 2026-07-24 #38). Default `zstd` (level 3,
# since 2026-10-05, perf review 2026-10-01 #31: ~9x less CPU than zlib-6 for a slightly better
# ratio on a 4.2 MB shard — 8.7 ms vs 75 ms). `zlib` and `none` remain selectable.
#
# DECODING IS ALWAYS ON regardless of this setting — a node reads any marked object — so the flag
# rolls forward and back without a flag day and mixed-version nodes interoperate. This only
# controls what this node WRITES.
#
# It does NOT speed up single-shard cold-open: that path is RTT-bound at fathom's shard sizes
# (~1 RTT with the body essentially free). It pays on aggregate-bandwidth-bound work — mass
# warming/failover, steady-state PUT volume for write-hot shards, cross-region, storage cost.
#
# Applies to the S3 backend; `Storage.Local` (dev/test) stores raw bytes either way. Not
# `String.to_atom` — an unknown value must not mint an atom or silently mean "none".
case System.get_env("SHARD_OBJECT_ENCODING") do
  nil -> :ok
  "" -> :ok
  "zstd" -> config(:fathom, :shard_object_encoding, :zstd)
  "none" -> config(:fathom, :shard_object_encoding, :none)
  "zlib" -> config(:fathom, :shard_object_encoding, :zlib)
  other -> raise ~s(SHARD_OBJECT_ENCODING must be zstd, zlib or none, got: #{inspect(other)})
end

# Where shard files live locally while a shard is open (default: System.tmp_dir!/fathom_shards).
# Point it at the node's fast local disk in a real deployment.
if dir = System.get_env("SHARD_DATA_DIR") do
  config :fathom, :shard_data_dir, dir
end

# Node heartbeat / lease TTL (ms). Bounds how long a dead node's shards stay unstealable —
# the failover-stall ceiling. Default 30_000.
#
# BOUNDED to [5 s, 10 min] (expert review 2026-11-07 #81). The write-validity margin
# (`Heartbeat.margin_ms/0` = ttl/3) and the heartbeat renew cadence derive from it, so a unit slip is
# not a tuning choice: `SHARD_LEASE_TTL_MS=30` (meant as
# seconds) gives a ~10 ms margin and every write `:not_valid`; `300000` as an afterthought is a
# five-minute failover stall. The chaos rig runs 10 s. Outside the range the boot fails, naming the
# variable, rather than serving with a lease that cannot work or cannot fail over.
if ttl = System.get_env("SHARD_LEASE_TTL_MS") do
  case parse_int!.("SHARD_LEASE_TTL_MS", ttl) do
    ms when ms >= 5_000 and ms <= 600_000 ->
      config :fathom, :shard_lease_ttl_ms, ms

    ms ->
      raise "SHARD_LEASE_TTL_MS must be between 5000 and 600000 (milliseconds), got: #{ms}"
  end
end

# --- Node shutdown / drain (expert review 2026-11-07 #58) -------------------------------------
#
# All six were read only through `Application.get_env` and the runbooks told operators to set them,
# but a release cannot edit `config/*.exs`, so on a deployed node none of them could be set. The
# stop-grace arithmetic they feed (`docs/runbooks/deploy.md` § Stop-grace arithmetic):
#
#   stop grace >= DRAIN_LB_SETTLE_MS + DRAIN_ALL_BUDGET_MS + SHARD_SHUTDOWN_MS + 90 s
#
# Unset leaves each key unwritten, so `Fathom.Shards` / `Fathom.Shard` keep their own defaults
# (0 / 55 s / 64 / 5 s / 60 s / drain on). `env_int` (positive) for the budgets and the width, since
# a zero there is not a setting; `env_nonneg_int` where 0 is a real value (no LB settle sleep, no
# per-shard flush tail).
if ms = env_nonneg_int.("DRAIN_LB_SETTLE_MS") do
  config :fathom, :drain_lb_settle_ms, ms
end

if ms = env_int.("DRAIN_ALL_BUDGET_MS") do
  config :fathom, :drain_all_budget_ms, ms
end

if n = env_int.("DRAIN_ALL_CONCURRENCY") do
  config :fathom, :drain_all_concurrency, n
end

if ms = env_nonneg_int.("DRAIN_ALL_FLUSH_GRACE_MS") do
  config :fathom, :drain_all_flush_grace_ms, ms
end

if ms = env_int.("SHARD_SHUTDOWN_MS") do
  config :fathom, :shard_shutdown_ms, ms
end

# Default ON (`Fathom.Application.prep_stop/1`), so the off switch has to be reachable.
case env_bool.("DRAIN_ON_SHUTDOWN") do
  nil -> :ok
  v -> config :fathom, :drain_on_shutdown, v
end

# Periodic durability-flush cadence, ms (SHARD_FLUSH_INTERVAL_MS). The idle (flush+drop+stop)
# threshold, SHARD_IDLE_MS, is read separately further down and keeps its own default.
#
# The DEPLOYMENT default is 300 s, deliberately 60× looser than the library default
# (`Fathom.Shard.@default_flush_interval_ms`, 5 s). Cost analysis 2026-08-07: PUT count is
# driven by how OFTEN a dirty shard uploads, not by how much it uploads (S3 ingress bytes are
# free), and a shard's writes are sparse enough that 5 s / 30 s / 60 s all cost the SAME —
# each write lands in its own flush window regardless. The interval only starts saving money
# once it approaches the session length, so 300 s is the first setting that actually reduces
# the bill (measured ~3× fewer PUTs; ~$1,200/mo at 1M DAU).
#
# 300 s and NOT 0 (`idle-only`), which costs exactly the same: with the periodic flush disabled
# a CONTINUOUSLY ACTIVE shard never flushes at all, so the busiest tenants get an unbounded
# loss window — the worst durability for the most valuable data. 300 s keeps it bounded.
#
# The library default stays 5 s: this repo is public, and a stranger embedding Fathom should
# get the safe RPO, not this deployment's cost tradeoff. Prod-gated for the same reason the
# test suite must keep the tight default — several tests drive a real flush and would other-
# wise wait 5 minutes for it.
if config_env() == :prod do
  config :fathom,
         :shard_flush_interval_ms,
         parse_int!.(
           "SHARD_FLUSH_INTERVAL_MS",
           System.get_env("SHARD_FLUSH_INTERVAL_MS") || "300000"
         )
else
  if ms = System.get_env("SHARD_FLUSH_INTERVAL_MS") do
    config :fathom, :shard_flush_interval_ms, parse_int!.("SHARD_FLUSH_INTERVAL_MS", ms)
  end
end

# The ± spread on every periodic durability-flush re-arm, as a fraction of the interval (default
# 0.25 = `Fathom.Shard.@default_flush_jitter_ratio`; 0 = none; a value outside [0, 1] fails the boot). An env
# knob so the rig can A/B timer phase lock after a mass (re)open without a rebuild (expert review
# 2026-10-22 r8 #11). A malformed value fails the boot rather than silently keeping 0.25.
if raw = System.get_env("SHARD_FLUSH_JITTER_RATIO") do
  case Float.parse(String.trim(raw)) do
    {ratio, ""} when ratio >= 0.0 and ratio <= 1.0 ->
      config :fathom, :shard_flush_jitter_ratio, ratio

    _ ->
      raise "SHARD_FLUSH_JITTER_RATIO must be a number in [0, 1], got: #{inspect(raw)}"
  end
end

# The largest shard image (bytes) the periodic flush's VACUUM route snapshots with a page copy
# (`sqlite3_serialize`) instead of `VACUUM INTO` (expert review 2026-10-22 r8 #9; default 16 MiB,
# 0 = always VACUUM INTO). Peak memory per concurrent scan is ~2x this.
if n = env_int_min!.("FLUSH_SERIALIZE_MAX_BYTES", 0, "a non-negative integer of bytes") do
  config :fathom, :flush_serialize_max_bytes, n
end

# Node-wide permits for the NON-flush whole-shard scans (migration replay + verify, restore drill,
# tenant export; expert review 2026-10-29 #3, `Fathom.Shard.BackgroundScanGate`). Unset = a quarter
# of `+SDio` (2 on the default 10), 0 = the gate off. Separate from the flush `ScanGate` (SDio-2).
if n = env_nonneg_int.("BACKGROUND_SCAN_PERMITS") do
  config :fathom, :background_scan_permits, n
end

# The migration replay handle's own limits (expert audit 2026-12-01 #1, `Copy.harden_replay/1`). Both
# were app-env only, so the "raise it" remedy the code comment gave an operator whose pre-2026-10-10
# row exceeds the length limit was not deployable (found by the Fable review of the parked items).
# Unset or non-positive = the compiled default (30 min per statement; 64 MiB per value).
if n = env_int.("REPLAY_STATEMENT_TIMEOUT_MS") do
  config :fathom, :replay_statement_timeout_ms, n
end

if n = env_int.("REPLAY_LIMIT_LENGTH") do
  config :fathom, :replay_limit_length, n
end

# The WAL's on-disk size bound in bytes (expert review 2026-10-10 #30; default 64 MiB, see
# `Fathom.Shard.Connection.maybe_journal_size_limit/1`). -1 turns it off. The chaos rig sets 0 to
# make every log reset truncate, which is the A2 stress case.
#
# A clear boot error, not a `String.to_integer` ArgumentError (expert review 2026-10-12 #33).
# `maybe_journal_size_limit/1` would silently ignore a non-integer, so there is no later check.
if n = env_int_min!.("JOURNAL_SIZE_LIMIT", nil, "an integer number of bytes (-1 = no limit)") do
  config :fathom, :journal_size_limit, n
end

if ms = System.get_env("SHARD_IDLE_MS") do
  config :fathom, :shard_idle_ms, parse_int!.("SHARD_IDLE_MS", ms)
end

# Expert review 2026-10-20-2027 #22: the node disk budget (bytes) for keeping a shard's local `.db`
# after a clean durable drop, so the next open here is warm instead of a full pull. Default 0 = OFF
# until the rig measures it (`Fathom.Shard.Retained`).
if bytes = System.get_env("SHARD_RETAIN_LOCAL_BYTES") do
  config :fathom, :shard_retain_local_bytes, parse_int!.("SHARD_RETAIN_LOCAL_BYTES", bytes)
end

# Expert review 2026-10-22 r8 #26: the smallest `.db` worth retaining. Unset = 0 with replication on,
# 1 MiB with it off (`Fathom.Shard.Retained.min_bytes/0` has the request arithmetic).
if n = env_int_min!.("SHARD_RETAIN_MIN_BYTES", 0, "a non-negative integer") do
  config :fathom, :shard_retain_min_bytes, n
end

# Perf review 2026-10-14 #4: how long an idle shard keeps its pooled SQLite handle after its last
# stream closes (default 2000 ms; was 250 until 2026-10-31), so a serial client's next request reuses
# it. 0 = drain on close. A tenant whose gaps are longer than the grace pays the close-time checkpoint
# and a new replication WAL generation on every request.
#
# Validated here, not with `String.to_integer/1`: that crashed the boot with a bare ArgumentError on
# garbage ("2s") and ACCEPTED a negative, which only failed later, per shard, when the coordinator
# armed its grace timer (review of bef51a2a, 2026-10-31).
if n = env_int_min!.("POOL_DRAIN_GRACE_MS", 0, "a non-negative integer (ms)") do
  config :fathom, :connection_pool_opts, drain_grace_ms: n
end

# Expert review 2026-10-21 #15: how long a POOLED idle handle sits before `PRAGMA shrink_memory`
# releases its SQLite page cache (up to 2 MiB; nothing else returns it). Default 5000 ms; 0 = off.
# Validated like POOL_DRAIN_GRACE_MS above, for the same reason.
if n = env_int_min!.("POOL_SHRINK_IDLE_MS", 0, "a non-negative integer (ms)") do
  config :fathom, :connection_pool_opts, shrink_idle_ms: n
end

# Perf review 2026-10-14 #16: node-wide cap on idle pooled handles (default 8192). Over it a checkin
# is closed instead of pooled; a checkout is never refused.
if n = System.get_env("POOL_IDLE_BUDGET") do
  config :fathom, :connection_pool_idle_budget, parse_int!.("POOL_IDLE_BUDGET", n)
end

# Rollout sweep per-run cap (#19): how many laggards the hourly ReconcileJob enqueues per run.
# Default 100; raise it (RECONCILE_BATCH_SIZE) to converge a large cold tail faster.
if n = System.get_env("RECONCILE_BATCH_SIZE") do
  config :fathom, :reconcile_batch_size, parse_int!.("RECONCILE_BATCH_SIZE", n)
end

# Perf review 2026-10-14 #14: the run keeps enqueuing RECONCILE_BATCH_SIZE chunks while the live
# migration-job backlog is below RECONCILE_WATERMARK (default 1000), within RECONCILE_ROLLOUT_BUDGET_MS
# (default 10 min). Set the watermark <= the batch size for the old one-chunk-per-hour behaviour.
if n = System.get_env("RECONCILE_WATERMARK") do
  config :fathom, :reconcile_watermark, parse_int!.("RECONCILE_WATERMARK", n)
end

if n = System.get_env("RECONCILE_ROLLOUT_BUDGET_MS") do
  config :fathom, :reconcile_rollout_budget_ms, parse_int!.("RECONCILE_ROLLOUT_BUDGET_MS", n)
end

# THE PER-SHARD SIZE CAP, and the reason it is a knob at all: past S3's 5 GiB single-PUT ceiling a
# shard keeps ACKING writes it can never flush, snapshot, fork or retain — permanently, with no
# operator remedy, because the data is already acknowledged. The cap turns that into an honest
# SQLITE_FULL at write time. `Fathom.Shard.Connection` derives pages from `PRAGMA page_size` per
# file, so the bound is in bytes rather than a page count that means different things at 4 KiB and
# 64 KiB.
#
# `env_nonneg_int`, NOT `env_int`, and the difference is the whole opt-out: **0 means unlimited**
# and is the value the code comment tells an operator to reach for. `env_int` returns nil for 0,
# which would silently leave the cap in place while the operator believed they had removed it.
#
# NEITHER OF THESE WAS READABLE FROM THE ENVIRONMENT until 2026-08-26, while
# `connection.ex` said "Set `SHARD_MAX_BYTES=0` (or `SHARD_MAX_PAGE_COUNT=0`) to opt out" and
# docs/configuration.md carried a row for the first. Found by `Fathom.EnvReachabilityTest`, which
# exists because this was the fourth instance of the same defect in one session.
if n = env_nonneg_int.("SHARD_MAX_BYTES") do
  config :fathom, :shard_max_bytes, n
end

# Pages instead of bytes (expert review 2026-07-14 #19: pages × page_size, e.g. 262144 ≈ 1 GiB at 4 KiB).
# Wins over SHARD_MAX_BYTES when set: an operator who configured pages meant pages, and reinterpreting
# their number as bytes would be its own bug. Unset means the byte cap's 4 GiB default
# (`Connection`'s `@default_max_bytes`); `0` is the documented opt-out.
#
# PARSED HERE ONCE, FOR EVERY ENV (cleanliness audit 2026-11-13 #1). A second read of this variable
# with a bare `parse_int!` used to sit in the prod block below and, running later, won: in prod an
# empty value (compose's `X: "${X:-}"`) refused to boot and a NEGATIVE value was stored, which
# `Connection.max_page_count_sql/1` reads as the opt-out, so a typo silently removed the 4 GiB write
# brake in prod only. `env_nonneg_int` ignores both, and `runtime_config_test.exs` pins it per env.
if n = env_nonneg_int.("SHARD_MAX_PAGE_COUNT") do
  config :fathom, :shard_max_page_count, n
end

# READ-ONLY restore drill: per-run sample size. Pulls each sampled shard's stored object,
# `quick_check`s it, and compares its `PRAGMA user_version` against the directory — one GET per
# sample, no copy. Unset ⇒ off, which is the shipped default.
#
# IT HAD NO ENV WIRING UNTIL 2026-08-26, the same hole `:replication_lineage_wire` and
# `:template_shard_id` each had: `:restore_drill_sample` was settable only from a config file, so a
# RELEASE could not turn the drill on at all — while `docs/configuration.md` already referred to
# `RESTORE_DRILL_SAMPLE` by name inside another knob's description, as if it existed. It is also
# the only thing that populates `stamp_drift` / `stamp_drift_checked` in `Migrator.status/0`
# (expert review 2026-08-24 #25), so with it unreachable that whole signal read a permanent zero —
# and a zero there is indistinguishable from "nobody looked", which is why the denominator is
# published alongside it.
if n = env_int.("RESTORE_DRILL_SAMPLE") do
  config :fathom, :restore_drill_sample, n
end

# Full restore drill (expert review 2026-08-01 #48): per-run sample size for the drill that
# actually RESTORES — forks each sampled shard to a scratch tenant, compares row counts, drops it.
# Separate from RESTORE_DRILL_SAMPLE and much smaller: a fork is a full object copy, so this costs
# real storage I/O per sample where the read-only drill costs a GET. Unset ⇒ off.
if n = System.get_env("RESTORE_DRILL_FULL_SAMPLE") do
  config :fathom, :restore_drill_full_sample, parse_int!.("RESTORE_DRILL_FULL_SAMPLE", n)
end

# The WARM_* warm-cache config (WARM_DISK_FREE_FLOOR_BYTES, WARM_CACHE_MAX_BYTES, and the
# WARM_FOLLOWER / WARM_CACHE_DIR / WARM_POLL_MS / WARM_HOME_RETENTION_MS / WARM_MIN_REPULL_MS /
# WARM_REFRESH_BYTES_PER_S block that was below) was removed 2026-09-14 with the WarmFollower
# retirement (superseded by A2).

# How long a migration job may keep DEFERRING before it is reported as stalled (2026-08-04).
# A `{:retry, _}` (shard busy / lease held) snoozes, and an Oban snooze raises max_attempts
# alongside attempt — so the job never exhausts, never quarantines, and never reaches `failed`.
# Past this window it logs at [warning], emits [:fathom, :migrator, :migration_stalled], and
# counts in `Migrator.status/0`'s `stalled`. Default 10 minutes.
if ms = System.get_env("MIGRATION_STALL_AFTER_MS") do
  config :fathom, :migration_stall_after_ms, parse_int!.("MIGRATION_STALL_AFTER_MS", ms)
end

# Per-shard load counters (`Fathom.ShardLoad`) — the Phase-2 rebalancing input. ON by default
# in prod (2026-10-15): the admin dashboard reads it, so a prod node should always be measuring.
# Dev/test stay off (the module default) so the hot path there doesn't pay for an unread counter.
# SHARD_LOAD=false|0 turns it off in prod; true|1 turns it on anywhere; unset keeps the env default.
# Read live via `Application.get_env`, so it also gates the record_* calls.
case env_bool.("SHARD_LOAD") do
  nil ->
    if config_env() == :prod do
      config :fathom, :shard_load, true
    end

  on? ->
    config :fathom, :shard_load, on?
end

# BLOCK_TENANT_DDL=true|1 refuses schema-changing statements (CREATE/ALTER/DROP, tenant `user_version`
# writes, ...) from tenant streams, so schema evolution has to go through the migration engine (audit
# 2026-11-22 #20). `ShardExecutor`'s comments always said to enable this in prod, but nothing set
# `:block_tenant_ddl`: it was an app-env default (false) with no environment reader, so an operator
# could not turn it on without rebuilding the release. Unset leaves the key unwritten (false), so
# nothing changes for a node that does not set it: Django tenants run DDL through `migrate`, which is
# why this stays opt-in. The template shard is exempt in the executor (it IS where DDL is captured).
# Read live per stream open (`stream_opts/2`), so the value at open applies to that stream.
case env_bool.("BLOCK_TENANT_DDL") do
  nil -> :ok
  on? -> config :fathom, :block_tenant_ddl, on?
end

# SKEW_DEFER_TO_STEAL_WATCH=true|1: a node whose clock lags the store past the self-lapse bound keeps
# writing (alarm only) instead of fencing itself, because a stealer must first see the heartbeat
# unchanged for a whole steal-watch window and a renewing owner changes it every cycle (audit
# 2026-11-22 #3). Off by default: it is safe only if EVERY node runs the watch at >= ttl + steal_margin,
# which one node cannot verify about the others. Boot refuses it when this node's own watch is too short.
case env_bool.("SKEW_DEFER_TO_STEAL_WATCH") do
  nil -> :ok
  on? -> config :fathom, :skew_defer_to_steal_watch, on?
end

# Host-level tail attribution (expert review 2026-10-29 #17; docs/deploy-cluster.md "Host writeback").
# SYSTEM_MONITOR: the `:erlang.system_monitor` long_schedule (20 ms) / long_gc (50 ms) counters. On in
# prod, off elsewhere (the monitor is VM-global, so dev/test must not own it). `false` leaves the
# monitor free for an operator's own tool; if something already owns it the counters stay at zero.
case env_bool.("SYSTEM_MONITOR") do
  nil -> if config_env() == :prod, do: config(:fathom, :system_monitor, true)
  on? -> config :fathom, :system_monitor, on?
end

# FSYNC_PROBE: a 1 Hz 4 KiB write + fdatasync to `<SHARD_DATA_DIR>/.fsync_probe`, into a histogram.
# OFF by default in every env: it is a diagnostic to turn on while attributing a tail, not a
# standing probe. Only `true`/`1` enable it.
if env_bool.("FSYNC_PROBE") == true do
  config :fathom, :fsync_probe, true
end

# Tenant handles open SQLite NOMUTEX (expert review 2026-10-21 r7 #16): skips a recursive mutex
# enter/leave on every sqlite3_column_* call (19% of execute-only on Linux, ~5% of a wire row
# metric). Default OFF; TENANT_NOMUTEX=true|1 turns it on. See Fathom.Shard.Connection and the r7
# progress notes before flipping it: the audit of the exqlite NIFs that bypass its own lock is open.
case env_bool.("TENANT_NOMUTEX") do
  nil -> :ok
  on? -> config :fathom, :tenant_nomutex, on?
end

# Migrate-on-touch mode (expert review #40): how a checkout handles a shard behind the fleet HEAD
# after a release. `off` (default) — the hourly reconcile converges the cold tail (stale-schema
# window up to the cron; expand-contract makes serving vN-1 correct). `async` — enqueue the shard's
# migration on touch and serve vN-1 this request (converges next job cycle, no inline block).
# `inline` — block the checkout on the full blue/green migration (no stale window, multi-second
# first-request latency). See docs/quickstart-django.md.
case System.get_env("MIGRATE_ON_TOUCH") do
  nil ->
    :ok

  "off" ->
    config :fathom, :migrate_on_touch, :off

  "async" ->
    config :fathom, :migrate_on_touch, :async

  "inline" ->
    config :fathom, :migrate_on_touch, :inline

  other ->
    raise "MIGRATE_ON_TOUCH must be \"off\", \"async\", or \"inline\", got: #{inspect(other)}"
end

# Django's ledger (`django_migrations`) checked BY NAME against the shard's version label, before and
# after every migration's replay (`Fathom.Migrator.Ledger`). `enforce` (default) migrates a shard
# whose label is provably ahead of its ledger from the real version, and refuses + quarantines one
# whose ledger cannot be reconciled. `warn` logs a mismatch and migrates from the label anyway — the
# escape hatch for a fleet with known legacy drift mid-rollout. `off` skips the check.
case System.get_env("MIGRATION_LEDGER_CHECK") do
  nil -> :ok
  "enforce" -> config :fathom, :migration_ledger_check, :enforce
  "warn" -> config :fathom, :migration_ledger_check, :warn
  "off" -> config :fathom, :migration_ledger_check, :off
  other -> raise "MIGRATION_LEDGER_CHECK must be enforce, warn or off, got: #{inspect(other)}"
end

# The reserved capture template (`Fathom.Migrator.Capture`): the one shard Django migrates
# directly, whose transaction SQL is recorded as the next fleet version and replayed onto every
# other shard. This had NO env wiring — it was set only in `config/dev.exs` ("demo"), so a
# release could not reach the migration engine's entry point at all without editing config and
# rebuilding, while `mix fathom.snapshot template-head` errored telling the operator to
# "set TEMPLATE_SHARD_ID" — a knob nothing read.
#
# Top-level (not prod-only) so dev/test can override the compiled default too. The two prod boot
# guards already cover a set template: `Fathom.BootChecks.check_template_default!` refuses
# :default_shard == the template (finding #17 — anonymous default traffic would drive fleet-wide
# capture) and `check_template_auth!` refuses a prod template with :hrana_auth disabled (expert
# review #9 — an anonymously reachable template is a fleet-wide poisoning vector).
#
# Cast rather than trust the string: an id that ShardId rejects (or that normalizes to a
# different id than the operator typed) would silently never match the template branch in
# `Fathom.ShardExecutor`, so capture would stay off with the template *looking* configured.
if template = System.get_env("TEMPLATE_SHARD_ID") do
  case Fathom.ShardId.cast(template) do
    {:ok, id} ->
      config :fathom, :template_shard_id, id

    :error ->
      raise "TEMPLATE_SHARD_ID is not a valid shard id: #{inspect(template)}"
  end
end

# --- Phase-2 B1 dynamic rebalancing (all off by default) ---------------------------
# A stable per-node key the LB addresses this node as (the exception table / backend set
# reference it). Default node(); set per node in a fleet (e.g. NODE_KEY=fathom1).
if key = System.get_env("NODE_KEY") do
  config :fathom, :node_key, key
end

# The LB backend set as node_key=address pairs, e.g.
# LB_BACKENDS="fathom1=fathom1:8080,fathom2=fathom2:8080". The policy picks targets from
# the keys; the map renderer emits a pin-upstream per entry.
if spec = System.get_env("LB_BACKENDS") do
  backends =
    spec
    |> String.split(",", trim: true)
    |> Map.new(fn pair ->
      [k, v] = String.split(pair, "=", parts: 2)
      {String.trim(k), String.trim(v)}
    end)

  # Two keys that render to ONE nginx `upstream` name (`fathom-1` and `fathom_1`) make `nginx -t`
  # fail on every tick, so no pin could ever be applied or removed (expert review 2026-11-07 #81).
  case Fathom.Rebalancer.LbMap.upstream_name_collision(Map.keys(backends)) do
    nil ->
      :ok

    keys ->
      raise "LB_BACKENDS node keys #{inspect(keys)} map to the same nginx upstream name " <>
              "(#{Fathom.Rebalancer.LbMap.upstream_name(hd(keys))}); keep them distinct after " <>
              "replacing every character outside [a-zA-Z0-9_] with _"
  end

  config :fathom, :lb_backends, backends
end

# Publish this node's hot shards to Postgres (needs SHARD_LOAD too).
if env_bool.("LOAD_REPORTER") == true do
  config :fathom, :load_reporter, true
end

# Act on handoff warm/drain commands addressed to this node.
if env_bool.("COMMAND_POLLER") == true do
  config :fathom, :command_poller, true
end

# Run the rebalance control loop (the cron is scheduled everywhere but inert until this).
#
# TRUST ASSUMPTION (expert review #17): the pin decision trusts q_per_s, a signal a tenant
# fully controls from the data path. Enabling the rebalancer presumes the Hrana trust
# boundary is enforced: `HRANA_AUTH=required`, or `disabled` with EVERY LB client trusted (a single
# trust domain; LB-only reachability keeps outsiders off the port but does not separate LB clients
# from each other — see docs/auth.md).
# Without it, any LB-reachable caller could drive a shard they don't own over the hot bar to
# induce a handoff (a brief drain blip on the victim). The move is bounded by confirm_windows,
# cooldown_ms, max_moves (1/tick), and the improvement guard, but the boundary is the
# defense — do not enable REBALANCER_ENABLED on a data path open to untrusted callers.
if env_bool.("REBALANCER_ENABLED") == true do
  config :fathom, :rebalancer_enabled, true
end

# Where the rebalancer writes the rendered nginx exception map, and how to reload the LB
# (e.g. "nginx -s reload"; unset ⇒ the map is written but reload is applied out of band).
if path = System.get_env("LB_MAP_PATH") do
  config :fathom, :lb_map_path, path
end

if cmd = System.get_env("LB_RELOAD_CMD") do
  config :fathom, :lb_reload_cmd, cmd
end

# Optional config test run against the candidate map BEFORE it's promoted (finding #3): a
# non-zero exit aborts the promotion and keeps the last-good file. `{}` in the command is
# replaced with the candidate temp path (also exported as LB_MAP_CANDIDATE), e.g.
# LB_TEST_CMD="nginx -t -c /etc/nginx/test.conf" where test.conf includes the candidate.
if cmd = System.get_env("LB_TEST_CMD") do
  config :fathom, :lb_test_cmd, cmd
end

# Hard deadlines for the LB config-test / reload shell commands (review 2026-07-09 #2): a hung
# command is killed at the deadline so it can't hold the fleet advisory lock / a pooled
# connection. Defaults 10s each.
if ms = System.get_env("LB_TEST_TIMEOUT_MS") do
  config :fathom, :lb_test_timeout_ms, parse_int!.("LB_TEST_TIMEOUT_MS", ms)
end

if ms = System.get_env("LB_RELOAD_TIMEOUT_MS") do
  config :fathom, :lb_reload_timeout_ms, parse_int!.("LB_RELOAD_TIMEOUT_MS", ms)
end

# The hot-detection floor (absolute q/s). Unset ⇒ the p99-relative rule. Accepts an integer
# or float and raises at boot on an unusable value (finding #16) — a mis-set floor is an
# operator footgun that would otherwise silently disable the rebalancer.
if floor = System.get_env("REBALANCE_HOT_QPS_FLOOR") do
  config :fathom, :rebalance_hot_qps_floor, Fathom.Rebalancer.parse_hot_qps_floor!(floor)
end

# Rebalancer cadence/policy tunables (all have code defaults).
if ms = System.get_env("LOAD_REPORT_INTERVAL_MS") do
  config :fathom, :load_report_interval_ms, parse_int!.("LOAD_REPORT_INTERVAL_MS", ms)
end

if n = System.get_env("REBALANCE_CONFIRM_WINDOWS") do
  config :fathom, :rebalance_confirm_windows, parse_int!.("REBALANCE_CONFIRM_WINDOWS", n)
end

if ms = System.get_env("REBALANCE_COOLDOWN_MS") do
  config :fathom, :rebalance_cooldown_ms, parse_int!.("REBALANCE_COOLDOWN_MS", ms)
end

# Opt out of the boot-time conditional-write probe (expert review #16) ONLY for rigs where
# storage isn't reachable at boot and the store is known-good. Never in prod.
if env_bool.("VERIFY_STORAGE_FENCE") == false do
  config :fathom, :verify_storage_fence, false
end

# Warm-standby follower (Phase 2 A1) removed 2026-09-14, superseded by A2 replication. Its env —
# WARM_FOLLOWER, WARM_CACHE_DIR, WARM_POLL_MS, WARM_HOME_RETENTION_MS, WARM_MIN_REPULL_MS,
# WARM_REFRESH_BYTES_PER_S — is no longer read.

# ---- Quorum replication (Phase 2 A2) ------------------------------------------------------
# Off by default, like every other Phase 2 component. Until this section existed A2 had NO
# runtime gate at all — every knob was reachable only from `Application.put_env` in tests, so the
# feature was unshippable regardless of how finished the code was.
#
# READ docs/a2-quorum-replication.md BEFORE enabling. Turning this on puts a network round trip
# inside every tenant COMMIT, and the measured cost is dominated by WHERE the followers are, not
# how many: with two near and two far, a quorum acks in ~1.6 ms while all-N pays 134 ms on the
# same replicas. Placement is the decision; replica count is not.
#
# ALSO READ `SHARD_FLUSH_INTERVAL_MS` BEFORE ENABLING (expert review 2026-08-20 #33). It lives in
# the durability section above and reads like a pure RPO knob, but with replication on it is the
# largest throughput dial there is: a durability flush CHECKPOINTS the WAL, a checkpoint starts a
# new generation, and `Primary.plan/3` then correctly ships the ENTIRE WAL rather than a delta. One
# variable, same image, 512 tenants (2026-08-18): 5,000 -> 30,000 ms took the run from 22,599
# errors to 4 and +49% throughput, with `:stale_wal_gen` and `:overloaded` both going to ZERO.
# `Fathom.BootChecks.check_replication_flush_interval!/0` warns at boot when the two disagree.
# ON BY DEFAULT IN PROD (config/config.exs) — replication is core, not opt-in. This override forces
# it either way: REPLICATION_ENABLED=false opts a single prod node out (also the first step of a
# rolling upgrade FROM a fleet that had replication off), =true turns shipping on in dev for a local
# multi-node test.
case env_bool.("REPLICATION_ENABLED") do
  nil -> :ok
  v -> config :fathom, :replication_enabled, v
end

# The follower set, as `node_key@host:port` pairs, e.g.
# REPLICATION_FOLLOWERS="fathom2@10.0.1.2:9100,fathom3@10.0.2.3:9100".
#
# `node_key` matches `Fathom.Rebalancer.node_key/0` (NODE_KEY) so a follower is identifiable in
# logs, telemetry and `Fleet.health/0` rather than an anonymous address.
#
# ORDER AND LOCALITY ARE A LATENCY DECISION. A quorum skips the SLOWEST replicas, so it buys
# nothing unless a quorum's worth are near: measured 2-of-4 tracked 4-of-4 exactly at every
# latency when all four sat at the same distance. With Q=2 that means TWO near followers, and
# they should be in a nearby but DIFFERENT AZ — two in the primary's own AZ means one AZ failure
# takes three of five copies and leaves exactly Q with no slack.
if spec = System.get_env("REPLICATION_FOLLOWERS") do
  config :fathom, :replication_followers, Fathom.Shard.Replication.Fleet.parse_followers!(spec)
end

# The nodes a TAKEOVER asks for a newer copy of a shard (promote-on-open / recover-from-peers), as
# `node_key@host:port` pairs, the same form as REPLICATION_FOLLOWERS. Unset (default) = this node's
# own follower set. SET IT whenever REPLICATION_FOLLOWERS is not "every other node": recovery's
# responder floor (`Recovery` moduledoc) is only a guarantee when the nodes asked include the dead
# owner's followers, and a node knows only ITS OWN follower list, not the owner's. With
# REPLICATION_FOLLOWERS a subset of the fleet, a takeover asking just its own followers can count
# two "I hold nothing" answers as a quorum of silence, open from the stale S3 object and lose acked
# writes (Jepsen 2026-10-27, docs/reviews/jepsen-2026-10-27.md). List EVERY other node.
if spec = System.get_env("REPLICATION_RECOVERY_PEERS") do
  config :fathom,
         :replication_recovery_peers,
         Fathom.Shard.Replication.Fleet.parse_followers!(spec)
end

# Assert that REPLICATION_FOLLOWERS is EVERY other node (a full mesh), so a takeover's own follower
# list is the dead owner's follower set and recovery's responder floor is a real guarantee. This is
# an operator's statement, not a check: nothing verifies it. It only satisfies the prod boot guard
# (`Fleet.recovery_peers_problem/0`); with a subset it is simply wrong, so prefer
# REPLICATION_RECOVERY_PEERS, which makes recovery ask every node without relying on the claim.
case env_bool.("REPLICATION_RECOVERY_SYMMETRIC") do
  nil -> :ok
  v -> config :fathom, :replication_recovery_symmetric, v
end

# Acks required before a tenant's commit returns. MUST be < the follower count, and
# `Fleet.validate_quorum!/0` refuses to boot otherwise: Q=N tolerates zero follower failures and
# inherits the slowest replica's latency — measured 32× worse with one straggler on loopback and
# 82× worse with two far followers.
if n = env_int.("REPLICATION_QUORUM") do
  config :fathom, :replication_quorum, n
end

# Whether a follower fdatasyncs before acking. Off matches Waterpark, which acks from RAM and
# takes durability from replica count. Measured cost of turning it on: ~398 µs against a ~96 µs
# floor, i.e. ~2.4× fathom's whole current request round trip. Off is never WORSE than today
# either — if every replica holding an un-synced frame dies at once, the shard falls back to its
# S3 object, which is exactly the pre-A2 behaviour.
if env_bool.("REPLICATION_FSYNC") == true do
  config :fathom, :replication_fsync, true
end

# Where a follower reads the OS boot id, to tell a reboot (which can drop frames acked from RAM)
# from a process restart (which cannot). Default /proc/sys/kernel/random/boot_id; the chaos rig's
# LazyFS overlay points it at a file its power-loss fault rewrites. See
# `Follower.hold_torn_after_reboot/2`.
if path = System.get_env("REPLICATION_BOOT_ID_PATH") do
  config :fathom, :replication_boot_id_path, path
end

# How long a commit waits for its quorum before failing with 503 FILO_NO_QUORUM. This is a
# ceiling on tenant write latency when followers are unreachable, not a target — the quorum
# reports :impossible and returns early as soon as too few followers remain, so this only binds
# when a follower is silent rather than refusing.
if ms = env_int.("REPLICATION_TIMEOUT_MS") do
  config :fathom, :replication_timeout_ms, ms
end

# How much SHORTER the commit handler's internal deadline is than the caller's `GenServer.call`
# timeout above (expert review 2026-08-31 #21). The caller starts its call timer before the message
# is delivered and the reply travels back after the handler finishes, so an internal deadline equal
# to the call timeout means a commit that runs right to the wire is abandoned by the caller as
# `{:session_down, :timeout}` exactly when the handler would have replied `{:no_quorum, _}` cleanly.
# The default (100 ms) is floored at half the call timeout in code, so this rarely needs setting.
if ms = env_nonneg_int.("REPLICATION_REPLY_MARGIN_MS") do
  config :fathom, :replication_reply_margin_ms, ms
end

# THE TWO BOUNDS THAT CLOSE THE 1024-TENANT OOM. See
# `docs/reviews/a2-shipper-feedback-loop-2026-08-16.md` — the failure is a positive feedback loop,
# not a leak: a push carries the WAL since the follower's last ACK, so a delayed send makes the
# next payload bigger, which delays it further. Measured on one shipper 40 s apart, the queued
# MESSAGE count fell while the binary held DOUBLED. That is why neither of these is a message count
# and why retuning `REPLICATION_MAX_QUEUE` cannot reach it.
#
# The most WAL a single push may carry (default 1 MiB). This is the one that breaks the loop: a
# capped delta cannot grow without limit no matter how far behind a follower falls. `Session` ships
# in bounded rounds until the follower is current, so the commit still only acks once the quorum
# holds every byte — capping costs latency under lag, never durability.
if n = env_nonneg_int.("REPLICATION_MAX_PUSH_BYTES") do
  config :fathom, :replication_max_push_bytes, n
end

# Total queued WAL bytes this NODE may hold across all its shippers (default 1 GiB). The safety net
# under the cap above, claimed in the committing process before the payload reaches any mailbox —
# a dequeue-time check cannot bound a mailbox a cast fills faster than the process drains it.
#
# It should never bite in health; if it does, that is a signal to look at the link, not to raise it.
# Shedding load in a clean range is how the message-count cap failed: 1,024 turned a clean
# 256-tenant step from 3,505 txn/s / 0 errors into 1,580 / 5,333.
#
# Either may be set to 0 to disable, matching REPLICATION_MAX_QUEUE. Both zeroed restores the
# pre-fix behaviour, OOM included.
if n = env_nonneg_int.("REPLICATION_MAX_QUEUE_BYTES") do
  config :fathom, :replication_max_queue_bytes, n
end

# The free-space FLOOR on the replica volume (default 1 GiB, read by `Follower`).
# Below it (or below the inode floor) a follower REFUSES to seed a shard: that shard's RPO stays at
# its stored object (the pre-A2 behaviour), because a full replica volume would instead break this
# node's own tenants, whose flushes and cold-open pulls need the same disk. The operator log lines
# that report a refusal tell the operator to free space or move `REPLICATION_DIR` to its own volume;
# this is the knob for a volume that is legitimately small or large. `0` removes the floor.
if n = env_nonneg_int.("REPLICATION_DISK_FREE_FLOOR_BYTES") do
  config :fathom, :replication_disk_free_floor_bytes, n
end

# How long after a push OUR OWN shipper refused before the session retries it (default 1000 ms).
#
# A push can be refused locally without ever reaching the follower — `:already_in_flight` (that
# shard's single waiter is still held by an earlier push) or `:overloaded` (the node byte budget
# above). Neither is the follower's fault and neither leaves it holding the bytes, and nothing else
# re-sends them: the follower stays behind until the shard's NEXT WRITE. On a busy shard that is one
# round; on a QUIET one it is unbounded — and quiet is exactly when it bites, because the
# fire-and-forget ship path is taken precisely when the other followers are already current, i.e.
# when no further write is coming to fix it. The commit returns :ok, so nothing looks wrong.
#
# The retry RE-ENTERS the normal commit path rather than shipping alongside it, and skips entirely
# when a commit has landed since it was armed (that commit already re-planned for every follower).
# An earlier design that shipped in parallel cost -15% throughput and 35x the errors at 512 tenants.
#
# Set to 0 to disable, restoring the stale-replica window.
if ms = env_nonneg_int.("REPLICATION_CATCHUP_MS") do
  config :fathom, :replication_catchup_ms, ms
end

# A follower asks for a fresh SEED (answers `:unknown_shard`) on a push from a new ownership, on a
# reset it is short for, and on any push while its replica is torn (expert review 2026-09-29 #1).
# Default ON. The primary seeds inside that write, so the first write after each shard reopen or
# takeover pays one seed at link speed — measured ~290 ms for a 32 MiB shard on 1 Gbit/s
# (`./chaos.sh seed-rate`). `false` is for a fleet whose shards are too large to seed inside
# REPLICATION_TIMEOUT_MS: the replica then stays torn (un-promotable) instead, and still never
# absorbs across an ownership change.
case env_bool.("REPLICATION_RESEED") do
  nil -> :ok
  v -> config :fathom, :replication_reseed, v
end

# QUIET-SHARD ABSORB (tuning audit 2026-11-11 #20). A follower absorbs a replica's last WAL
# generation into its `.db` once no push has touched it for this many ms, so a shard whose primary
# dropped does not leave its whole WAL on every follower (measured: 1,449 MB of `-wal` against
# 5.9 MB of `.db` over 79 replicas, unchanged 3 minutes after the primaries dropped). Default twice
# `SHARD_IDLE_MS`; 0 turns it off. A primary that is alive but silent for longer than the window pays
# one re-ship of its WAL from offset 0 on its next write, the cost a follower restart already has.
# Needs the ordinal wire (the default ON in prod); inert without it.
if ms = env_nonneg_int.("REPLICATION_QUIET_ABSORB_MS") do
  config :fathom, :replication_quiet_absorb_ms, ms
end

# How often the follower's housekeeping tick runs: the idle-row sweep and the quiet-shard absorb above
# (default 60 s). A tick only does work for replicas past their window, so shortening it makes a quiet
# absorb land sooner after its window, nothing more; the rig sets it so a short Jepsen run can see
# absorbs inside its faults. 0 and unset keep the default.
if ms = env_nonneg_int.("REPLICATION_ROW_SWEEP_MS") do
  if ms > 0, do: config(:fathom, :replication_row_sweep_ms, ms)
end

# DEFERRED WAL SYNC (expert review 2026-10-21 #7). OFF BY DEFAULT, and it stays off until the rig
# hot-shard write arm and the crash test named in the commit that added it have passed. With it on
# (and replication on), tenant `:rw` handles run `synchronous=NORMAL` and the A2 Session issues one
# `fdatasync` of the `-wal` per commit round, overlapped with the push; no write is acked until both
# the quorum and that fdatasync succeed. See `Fathom.Shard.Replication.WalSync`. Inert with
# replication off: handles stay FULL.
case env_bool.("REPLICATION_DEFERRED_WAL_SYNC") do
  nil -> :ok
  v -> config :fathom, :replication_deferred_wal_sync, v
end

# REPLICATION-PATH SCHEDULING PRIORITY (expert review 2026-10-21 r7 #12): normal | hubs | all.
# DEFAULT normal, i.e. unchanged, until the rig A/B (tpc-tail 1024, replication on, alternating
# modes) shows commit_stage{stage=build} and commit_total p99 drop without tenant read p99 rising
# 20% or more. `hubs` runs the Shipper, Writer, follower reader and workers at :high; `all` adds
# every Session and its deferred-sync task. See `Fathom.Shard.Replication.Priority`. A value outside
# the three refuses to boot.
if v = System.get_env("REPLICATION_PROCESS_PRIORITY") do
  case Fathom.Shard.Replication.Priority.parse(v) do
    {:ok, mode} ->
      config :fathom, :replication_process_priority, mode

    :error ->
      raise "REPLICATION_PROCESS_PRIORITY must be normal, hubs or all, got #{inspect(v)}"
  end
end

# Let a cold open serve a local REPLICA when it is provably newer than the stored object — the
# failover half of A2, and the only thing that actually turns node-loss RPO from ~300 s into ~0.
#
# DELIBERATELY SEPARATE FROM REPLICATION_ENABLED. Shipping frames is safe and measurable on its
# own; this changes what a cold open SERVES, on the code path that owns the lease fence and the
# provenance sidecar. Run replication first — every flush then stamps its position, so by the time
# this is flipped the comparison data already exists fleet-wide and can be sanity-checked.
#
# Safe by construction in three ways, all of which fail toward the stored object: the object's
# stamp over-claims (it is read after the snapshot), promotion needs the replica STRICTLY ahead,
# and an object with no stamp is never overridable at all. The last one means this is inert for a
# shard until its next flush after upgrading.
#
# ON BY DEFAULT since 2026-08-25 — `REPLICATION_PROMOTE_ON_OPEN=false` turns it off. It was a
# separate opt-in gate while its safety was unproven; the three fail-safe properties above are now
# the reason it can lead rather than follow. It is INERT only for a node that is not receiving
# replicas, i.e. one with `REPLICATION_LISTEN` turned off. `REPLICATION_LISTEN` is ON BY DEFAULT in
# prod (off in dev/test, `config/config.exs`), so on a prod node this is LIVE and pays the cost listed
# under peer recovery below; it removes a step from the rollout that people were reaching failover
# without having taken.
case env_bool.("REPLICATION_PROMOTE_ON_OPEN") do
  nil -> :ok
  v -> config :fathom, :replication_promote_on_open, v
end

# SURVIVOR SELECTION. Requires REPLICATION_PROMOTE_ON_OPEN, and completes it.
#
# Promote-on-open serves a fresher replica when the node taking the shard over happens to hold one.
# The LB fails over by consistent hash on the Host subdomain, which knows nothing about
# replication, so "happens to" is doing real work there: measured on the rig, an acked
# quorum-replicated write was LOST while three other nodes held it. With this on, a cold open asks
# every peer where its replica sits, adopts the best one that is provably ahead of the stored
# object, and pulls it over A2's own socket.
#
# COSTS ON THE COLD-OPEN PATH, which is why it is separate from the gate above: one object-position
# read on every promote-eligible open plus one concurrent round trip to each peer (bounded by
# REPLICATION_RECOVERY_TIMEOUT_MS), and a whole-database transfer when a peer wins. A node that
# already holds the freshest copy short-circuits before touching the network.
#
# Fails toward the stored object in every uncertain case — an unreachable fleet, a peer one deploy
# behind, an unstamped object — so there is no state in which it serves older bytes than leaving it
# off would. It also needs REPLICATION_LISTEN on this node: the pull installs through the local
# follower's replica directory.
#
# ON BY DEFAULT since 2026-08-25 — `REPLICATION_RECOVER_FROM_PEERS=false` turns it off. Requires
# `REPLICATION_LISTEN` on THIS node (the pull installs through the local replica directory), which
# is ON by default in prod (off in dev/test, `config/config.exs`), so on a prod node this is live; it
# is inert, and never opens a socket, only where listening was turned off. It defaults on so that a fleet which turns listening and shipping on gets the
# whole RPO story, rather than the "~0-if-lucky" half that a forgotten fourth flag leaves behind.
case env_bool.("REPLICATION_RECOVER_FROM_PEERS") do
  nil -> :ok
  v -> config :fathom, :replication_recover_from_peers, v
end

# How long a cold open waits for peers to answer "where is your replica?". All peers are asked at
# once, so this is one round trip's budget, not N. Default 2000 ms — deliberately short: a peer
# that cannot answer in that time is one whose replica we would rather not wait to transfer either,
# and the fallback is the stored object.
if ms = env_int.("REPLICATION_RECOVERY_TIMEOUT_MS") do
  config :fathom, :replication_recovery_timeout_ms, ms
end

# Persistent connections for that ask (expert review 2026-10-21 #9): up to this many per peer,
# each authenticated once and closed after REPLICATION_RECOVERY_POOL_IDLE_MS unused. Default 4 and
# 30000 ms. 0 turns the pool off, and every ask dials a fresh connection, the pre-pool behaviour.
# Each follower sees at most pool_size x (nodes - 1) of these, inside its
# :replication_max_connections cap (256).
if n = env_nonneg_int.("REPLICATION_RECOVERY_POOL_SIZE") do
  config :fathom, :replication_recovery_pool_size, n
end

if ms = env_int.("REPLICATION_RECOVERY_POOL_IDLE_MS") do
  config :fathom, :replication_recovery_pool_idle_ms, ms
end

# Budget for transferring a winning peer's replica. Default 60000 ms. This one is a whole tenant
# database over the network, so it is sized like a seed rather than like a query.
if ms = env_int.("REPLICATION_RECOVERY_PULL_TIMEOUT_MS") do
  config :fathom, :replication_recovery_pull_timeout_ms, ms
end

# The responder floor's bounded wait (expert review 2026-10-12 #5). A failover open whose peer
# query heard fewer than N-Q+1 definite answers (this node's own included) cannot rule out a peer
# holding quorum-acked writes, so it is refused with a retryable 503 (FILO_RECOVERING) for this long
# per shard, anchored at the first refusal; after it, the open proceeds best-effort with an error log
# and a [:fathom, :replication, :recovery_underquorum] event. Default 60000 ms.
if ms = env_int.("REPLICATION_RECOVERY_UNDERQUORUM_WINDOW_MS") do
  config :fathom, :replication_recovery_underquorum_window_ms, ms
end

# Bytes per frame when seeding a follower's base copy. Bounds MEMORY on both sides (a seed is a
# whole database) and is the head-of-line unit on a link: one socket per follower node carries
# every shard, and a seed chunk holds it for chunk/link-rate (docs/configuration.md; perf review
# 2026-10-14 #18). Default 4 MiB.
if n = env_int.("REPLICATION_SEED_CHUNK_BYTES") do
  config :fathom, :replication_seed_chunk_bytes, n
end

# Node-wide cap on concurrent seeds (expert review 2026-10-01 #6; see SeedGate). Off by default:
# a cap of 8 measured ~5x the failed commits at flush 5 s on the rig. 0 disables.
if n = env_nonneg_int.("REPLICATION_SEED_MAX_CONCURRENCY") do
  config :fathom, :replication_seed_max_concurrency, n
end

# ---- The RECEIVE half: this node acts as somebody's follower --------------------------------

# Workers per primary connection on the follower (expert review 2026-10-01 #7). Each shard's frames
# go to one worker, so a slow absorb on one shard no longer holds every other shard on the link.
# Default 32 (8 until 2026-10-26); 1 restores the old single serial loop.
if n = env_int.("REPLICATION_FOLLOWER_WORKERS") do
  config :fathom, :replication_follower_workers, n
end

# Held replica-WAL fds per follower worker (expert review 2026-10-08 #28). Node total = this ×
# REPLICATION_FOLLOWER_WORKERS × inbound primaries, held for the connections' lifetime — size it
# from `nofile`. Default 16 (64 until the worker default went 8 -> 32); 0 disables the cache (open-pwrite-close per push).
if n = env_nonneg_int.("REPLICATION_HELD_WAL_FDS") do
  config :fathom, :replication_held_wal_fds, n
end

# The durability flush's post-snapshot checkpoint under replication runs only once the WAL's commit
# extent reaches this many bytes (expert review 2026-10-20 #15; default 1/4 of the Session's
# 4000-frame threshold). 0 restores a PASSIVE on every flush — the rig A/B lever.
if n = env_nonneg_int.("REPLICATION_FLUSH_CHECKPOINT_MIN_BYTES") do
  config :fathom, :replication_flush_checkpoint_min_bytes, n
end

# SEPARATE GATE FROM REPLICATION_ENABLED, and the reason is a real gap this closes (2026-08-10):
# the `Follower` listener was only ever started by the test suite, so a node with replication on
# shipped every commit to addresses where nothing listened, got no acks, and 503'd
# `FILO_NO_QUORUM` on every tenant write — while REPLICATION_FOLLOWERS below documented a port
# fathom never opened.
#
# ROLLOUT ORDER: turn this on FLEET-WIDE FIRST, confirm every node is listening, and only then
# enable REPLICATION_ENABLED anywhere. A node can host others' replicas without replicating its
# own shards, which is exactly why these are two flags and not one.
# ON BY DEFAULT IN PROD (config/config.exs). This override forces it either way; REPLICATION_LISTEN=false
# opts a node out of hosting replicas. The ROLLOUT ORDER above still holds when turning replication on
# by env on a fleet that had it off: listeners up fleet-wide FIRST, shippers second.
case env_bool.("REPLICATION_LISTEN") do
  nil -> :ok
  v -> config :fathom, :replication_listen, v
end

# Port the follower listener binds. Default 9100 — the port this file's REPLICATION_FOLLOWERS
# example has always shown, and clear of :hrana_port 8080 and :health_port 8081.
if n = env_int.("REPLICATION_LISTEN_PORT") do
  config :fathom, :replication_listen_port, n
end

# WHICH INTERFACE THE REPLICATION PORT BINDS. This is a security control, not tuning.
#
# The replication protocol has NO AUTHENTICATION: whoever can reach this port can push WAL frames
# into any shard this node follows. Unset, `:gen_tcp` binds EVERY interface, which on a cloud host
# means the public one. The trust boundary is the network — the same posture as `hrana_auth:
# :disabled` — so pin it to a private address and firewall it, exactly as HRANA_BIND_IP does for
# the data plane. The follower logs which interface it bound at boot; read that line.
if bind = System.get_env("REPLICATION_BIND_IP") do
  case :inet.parse_address(String.to_charlist(bind)) do
    {:ok, ip} -> config :fathom, :replication_bind_ip, ip
    {:error, _} -> raise "REPLICATION_BIND_IP is not a valid IP address: #{inspect(bind)}"
  end
end

# FRAME AUTHENTICATION (expert review 2026-08-20 #3, tier 3). Two flags, and the ORDER between
# them is the whole safety property.
#
# Until this landed, the sentence above — "whoever can reach this port can push WAL frames into any
# shard this node follows" — was the entire story, and REPLICATION_BIND_IP was the only thing
# between a misconfigured security group and write access to every tenant on the node. An HMAC over
# the frame header means an unauthenticated peer cannot construct a frame at all, regardless of
# where it connects from.
#
# ROLLOUT, and it runs in this order or it is an outage:
#
#   1. Deploy the code everywhere. Nothing changes: both flags default off, frames go out in the
#      legacy shape, and every node still accepts them.
#   2. REPLICATION_SIGN_FRAMES=true fleet-wide. Nodes now emit signed frames (which also carry
#      #11a's `prev_extent`). Every node already understands them from step 1, so there is no
#      window in which a peer receives something it cannot parse.
#   3. REPLICATION_HMAC_REQUIRED=true fleet-wide. Unsigned frames are now refused.
#
# Doing 3 before 2 is caught at boot. Doing 2 before 1 is finished is what the ordering above
# prevents, and it is why signing is a flag rather than unconditional: a node that signed the
# moment it restarted would be sending frames its not-yet-restarted peers reject, and every shard
# across that boundary would lose quorum for the length of the deploy.
#
# There is deliberately NO permissive middle value. A mode that accepts what it cannot verify is
# not a control, and the ones that ship as temporary never get turned off.
#
# BOTH DEFAULT ON IN PROD (config/config.exs) — the greenfield fleet has no version boundary to
# straddle, so the 1-2-3 above is the procedure for a FUTURE rolling upgrade across a wire change,
# reached by forcing these `=false` on the first deploy. The overrides below force either way; a
# prod node with signing on still needs a key (`HRANA_TOKEN_SECRET` / `REPLICATION_HMAC_SECRET`) or
# `check_replication_frame_auth!` refuses the boot.
case env_bool.("REPLICATION_SIGN_FRAMES") do
  nil -> :ok
  v -> config :fathom, :replication_sign_frames, v
end

case env_bool.("REPLICATION_HMAC_REQUIRED") do
  nil -> :ok
  v -> config :fathom, :replication_hmac_required, v
end

# PER-CONNECTION REPLAY BINDING (expert review 2026-09-29 #17). With this on, each new replication
# connection opens with a `hello` exchange of 16 random bytes per side, every signed frame's MAC
# covers the nonce the RECEIVER generated for that connection (so a frame recorded off the wire
# verifies on no other connection), and seed chunks' payloads are MAC'd as well. Pushes still sign
# the header only; on-path rewriting of a live connection needs TLS, which this is not.
#
# It changes the connection's FIRST exchange, so it is all-or-nothing across the fleet: a node with
# it on waits for a `hello` a node with it off never sends. ON BY DEFAULT IN PROD (config/config.exs)
# on the same greenfield reasoning as the flags above; a future rolling upgrade across it forces
# `REPLICATION_CONN_NONCE=false` on the first deploy, then removes the override. Only meaningful with
# REPLICATION_SIGN_FRAMES on — the nonce is only ever used inside a MAC.
case env_bool.("REPLICATION_CONN_NONCE") do
  nil -> :ok
  v -> config :fathom, :replication_conn_nonce, v
end

# The signing key. Derived (never used raw) from REPLICATION_HMAC_SECRET when set, otherwise from
# HRANA_TOKEN_SECRET — so a fleet already distributing one shared secret does not have to
# distribute a second, while an operator who wants them rotated independently can have that. Both
# flags above refuse to boot without one.
#
# EMPTY IS UNSET (cleanliness audit 2026-11-13 #5), like every `env_*` helper here and the compose
# convention `REPLICATION_HMAC_SECRET: "${REPLICATION_HMAC_SECRET:-}"`. Storing the empty string made
# `FrameAuth.configured_secret/0` return `""` (truthy), so the documented HRANA_TOKEN_SECRET fallback was
# never reached and a node with only the Hrana secret refused to boot with "set REPLICATION_HMAC_SECRET,
# or HRANA_TOKEN_SECRET".
case System.get_env("REPLICATION_HMAC_SECRET") do
  secret when secret not in [nil, ""] -> config :fathom, :replication_hmac_secret, secret
  _ -> :ok
end

# THE LINEAGE-CARRYING SEED FRAME (expert review 2026-08-24 #12). The second wire-shape gate, and
# it carries the same two-step contract the signing pair above does, for the same reason.
#
# What it fixes: a seed used to ship only the primary's LOCK epoch, but the lock epoch RESETS to 1
# on every clean idle-drop, drain and handoff, while the stored object's position stamp carries the
# monotonic LINEAGE. `Promote.fresher?/2` was therefore comparing two different counters, which made
# promotion inert from a shard's second replicating open onward. With this on the seed ships both.
#
# ROLLOUT: deploy the code everywhere FIRST, then set this fleet-wide. A peer one deploy behind has
# no clause for the new frame code, answers `{:error, :malformed}` and closes that socket — so it
# stops being seeded for as long as the boundary exists. Landing the code changes nothing on the
# wire; this flag is what starts emitting the new shape.
#
# ON BY DEFAULT since 2026-08-25 — `REPLICATION_LINEAGE_WIRE=false` turns it off, and that is the
# switch to reach for during a rolling upgrade FROM a build that predates the frame. The default
# flipped because leaving it off makes promotion inert, and an inert failover path that looks
# configured is worse than a rollout step: the gate was protecting a mixed-version window that only
# exists while upgrading across this one commit.
case env_bool.("REPLICATION_LINEAGE_WIRE") do
  nil -> :ok
  v -> config :fathom, :replication_lineage_wire, v
end

# THE ORDINAL-CARRYING PUSH FRAME (expert review 2026-08-26 #2, Critical — data loss).
#
# `wal_gen` is SQLite's `ckpt_seq`, which restarts at 0 whenever SQLite recreates the `-wal` —
# after every Hrana stream on a quiet shard. So `Promote.fresher?/2`'s `{lineage, wal_gen, offset}`
# ordering can compare two unrelated WALs, a replica holding a recreated WAL loses to an older
# object, and the survivor cold-opens the stale bytes with the acked tail gone. Silently.
# `REPLICATION_ORDINAL_WIRE` starts emitting the monotone ordinal that fixes it.
#
# ON BY DEFAULT IN PROD (config/config.exs) since 2026-08-29 — off in dev/test. It adds a frame code
# that a peer running OLDER code answers `{:error, :malformed}` to and then closes the socket, so on
# an ALREADY-RUNNING fleet it must not be emitted before the code is everywhere: land, roll out, THEN
# flip (the same order as REPLICATION_SIGN_FRAMES). Defaulting it on is safe here because fathom has
# no deployed fleet to straddle; a future rolling upgrade across the frame code forces it `=false`
# on the first deploy via the override below, then removes it.
#
# OFF, A2 PROMOTION IS INERT — not "keeps today's behaviour". `Promote.fresher?/2` ranks on the
# ordinal and refuses a replica that states none, so promote-on-open and cross-fleet recovery both
# fall back to the stored object, which is the pre-A2 answer and always correct. The ordering they
# used before this landed could rank two unrelated WALs and promote over a NEWER object; off is
# never worse than off, subtly wrong on a data-loss path is.
case env_bool.("REPLICATION_ORDINAL_WIRE") do
  nil -> :ok
  v -> config :fathom, :replication_ordinal_wire, v
end

# zstd-compress push payloads on the wire (perf review 2026-10-01 #32). Default ON; effective only
# with REPLICATION_ORDINAL_WIRE (the frame prod sends). TPC-B pushes shrink 4.5–13.6x at 8–12 µs
# each. Receivers always decode it; a peer one deploy BEHIND does not know the frame, so a future
# rolling upgrade across it sets this false on the first deploy.
case env_bool.("REPLICATION_COMPRESS") do
  nil -> :ok
  v -> config :fathom, :replication_compress, v
end

# Where the follower set comes from. `static` (default) is the hand-maintained
# REPLICATION_FOLLOWERS list; `roster` derives it from the addresses nodes publish to
# `rebalancer_nodes`, refreshed on a timer, so adding or replacing a node stops meaning "edit every
# other node's config".
#
# THE STATIC LIST REMAINS THE FLOOR in roster mode. Whenever the roster cannot supply
# REPLICATION_QUORUM+1 candidates — a fresh fleet, a rolling upgrade where peers publish no
# address, a Postgres outage — membership falls back to it rather than to nothing. And a set
# smaller than quorum+1 is REFUSED outright, keeping the previous one live: `n` shrinking below `q`
# is how `q >= n` starts raising inside a tenant's commit.
#
# Roster mode needs REPLICATION_ADVERTISE_HOST set on the nodes that should be candidates, and
# LOAD_REPORTER on (the beat that publishes the address rides that tick).
if System.get_env("REPLICATION_MEMBERSHIP") == "roster" do
  config :fathom, :replication_membership, :roster
end

# How often roster membership is recomputed. Deliberately slow: this is a control-plane read, not
# a liveness signal, and every membership CHANGE costs a seed per shard on the added follower.
if ms = env_int.("REPLICATION_MEMBERSHIP_POLL_MS") do
  config :fathom, :replication_membership_poll_ms, ms
end

# The host peers should use to reach THIS node's replication port, published to the fleet roster
# (`rebalancer_nodes.replication_address`) so membership can be derived instead of hand-listed.
#
# EXPLICIT, never guessed. A node cannot reliably know which of its addresses a peer can reach —
# the hostname is often a container id and the first non-loopback interface is often the wrong
# one — and publishing an unreachable endpoint is worse than publishing none, because the roster
# then reports the node present while every shipper fails to connect. Unset ⇒ this node is not a
# membership candidate. Set it to the private DNS name or IP peers dial (the same one you would
# have written into REPLICATION_FOLLOWERS by hand).
if host = System.get_env("REPLICATION_ADVERTISE_HOST") do
  config :fathom, :replication_advertise_host, host
end

# Where a follower keeps the replicas it receives. Defaults under System.tmp_dir!/ like
# SHARD_DATA_DIR — fine for dev, wrong for a node that is somebody's durability
# guarantee. Point it at real local disk; it holds a full copy of every shard this node follows,
# and `fathom.node.disk` reports it as `dir=replica`.
if dir = System.get_env("REPLICATION_DIR") do
  config :fathom, :replication_dir, dir
end

# ---- Admin dashboard (/admin + /admin/metrics) BasicAuth ----------------------------------
# Credentials for the operator surface. The router's admin_auth plug fails closed (503) when
# unset, so the dashboard/scrape is never anonymously reachable — set both to enable it. Read in
# any env so a dev can override the config/dev.exs default; prod has no default (see the warn).
admin_user = System.get_env("ADMIN_USER")
admin_pass = System.get_env("ADMIN_PASS")

# A blank value is UNSET (expert review 2026-10-13 #9). `ADMIN_USER=` used to configure "" credentials,
# which Plug.BasicAuth accepts as ":". Blank values are dropped here, and a prod boot that carried
# one is refused by Fathom.BootChecks.check_admin_credentials!/0 (the flag below tells it so).
admin_blank? = fn v -> is_binary(v) and String.trim(v) == "" end

if admin_blank?.(admin_user) or admin_blank?.(admin_pass) do
  config :fathom, :admin_auth_blank_env, true
end

admin_user = if admin_blank?.(admin_user), do: nil, else: admin_user
admin_pass = if admin_blank?.(admin_pass), do: nil, else: admin_pass

# Opt-out for the prod boot guard that refuses a weak dashboard password (under 16 bytes, or equal
# to the username). Blank and half-configured credentials are never opted out of. See
# docs/runbooks/admin-dashboard.md.
if env_bool.("ADMIN_WEAK_CREDENTIALS_OK") == true do
  config :fathom, :admin_weak_credentials_ok, true
end

if is_binary(admin_user) and is_binary(admin_pass) do
  config :fathom, :admin_auth, username: admin_user, password: admin_pass
end

if config_env() == :prod and (is_nil(admin_user) or is_nil(admin_pass)) do
  # Warn loudly, but don't take the data plane down over a dashboard credential: the request-time
  # admin_auth plug already fails closed (503), so the surface stays non-public without creds.
  IO.warn(
    "ADMIN_USER/ADMIN_PASS unset in prod: /admin and /admin/metrics will fail closed (503). " <>
      "Set both to enable the operator dashboard.",
    []
  )
end

if config_env() == :prod do
  database_url =
    System.get_env("DATABASE_URL") ||
      raise """
      environment variable DATABASE_URL is missing.
      For example: ecto://USER:PASS@HOST/DATABASE
      """

  maybe_ipv6 = if env_bool.("ECTO_IPV6") == true, do: [:inet6], else: []

  # The Oban demand floor: the sum of every queue's concurrency in config.exs (25 today: migrations
  # 10, retirement 5, rebalance 3, tenants 3, tokens 3, erasure 1). Read from the merged config,
  # not restated, so a queue added later raises the POOL_SIZE default with it (expert review
  # 2026-10-21 #11: `tokens` and `erasure` were added without raising the old fixed 25, and the
  # headroom became zero). A queue is an integer or a keyword list with `:limit`; `queues: false`
  # runs none. `Fathom.BootChecks.oban_queue_limit_sum/1` is the same sum for the boot guard; this
  # copy exists because runtime.exs should not call into the application's own modules.
  oban_queue_sum =
    case Keyword.get(Application.get_env(:fathom, Oban, []), :queues, []) do
      queues when is_list(queues) ->
        Enum.reduce(queues, 0, fn
          {_queue, limit}, acc when is_integer(limit) -> acc + limit
          {_queue, opts}, acc when is_list(opts) -> acc + Keyword.get(opts, :limit, 0)
          _, acc -> acc
        end)

      _ ->
        0
    end

  config :fathom, Fathom.Repo,
    # ssl: true,
    url: database_url,
    # Expert review 2026-07-24 #21. The phx.new default of 10 sat under the demand floor from Oban
    # ALONE (`oban_queue_sum` above), each executing job holding a connection — and
    # ShardMigrationJob's cutover runs `Oban.insert` inside a transaction, holding one for its full
    # duration. On top of that: the Oban Cron/Pruner/Peer plugins, the endpoint and every admin
    # LiveView, Directory.Recorder, Migrator.HeadCache, HranaAuth.Revocations (on the stream-open
    # path), Tenants.Tombstones/Suspensions, Rebalancer.Reporter and CommandPoller.
    #
    # The default is that floor + 10 (expert review 2026-10-21 #11, Q10 option A), so it follows
    # `queues:` instead of drifting under it: the fixed 25 equalled the queue sum (25) once `tokens`
    # and `erasure` were added. A POOL_SIZE at or under the queue sum refuses to boot
    # (`Fathom.BootChecks.check_repo_pool_headroom!/0`); one with less than 10 spare warns.
    pool_size: parse_int!.("POOL_SIZE", System.get_env("POOL_SIZE") || "#{oban_queue_sum + 10}"),
    # DBConnection's defaults (50/1000) were already in force implicitly; they are stated here
    # because they are load-bearing. Past `queue_interval` of saturation, checkouts are DROPPED
    # rather than queued — and the module that most needs them, HranaAuth.Revocations, sits on the
    # stream-open path, where a queued caller pins its Hrana stream. That is the pressure #5 removed
    # from the common case; this bounds what happens when the pool saturates anyway.
    queue_target:
      parse_int!.("POOL_QUEUE_TARGET_MS", System.get_env("POOL_QUEUE_TARGET_MS") || "50"),
    queue_interval:
      parse_int!.("POOL_QUEUE_INTERVAL_MS", System.get_env("POOL_QUEUE_INTERVAL_MS") || "1000"),
    # For machines with several cores, consider starting multiple pools of `pool_size`
    # pool_count: 4,
    socket_options: maybe_ipv6

  # The secret key base is used to sign/encrypt cookies and other secrets.
  # A default value is used in config/dev.exs and config/test.exs but you
  # want to use a different value for prod and you most likely don't want
  # to check this value into version control, so we use an environment
  # variable instead.
  secret_key_base =
    System.get_env("SECRET_KEY_BASE") ||
      raise """
      environment variable SECRET_KEY_BASE is missing.
      You can generate one by calling: mix phx.gen.secret
      """

  host = System.get_env("PHX_HOST") || "example.com"

  # The Hrana data path carries no in-app credential (see docs/deploy-cluster.md): the trust
  # boundary is the network, so the port must be reachable only via the L7 LB. Pin the listener
  # to the private interface the LB reaches as defense-in-depth alongside the firewall/security
  # group (the primary control). Unset ⇒ bind all interfaces (relies on network isolation alone).
  # Anchor Host-subdomain shard routing to the serving zone (expert review #13):
  # with SHARD_BASE_DOMAIN=fathom.example, only <shard>.fathom.example selects a
  # shard; any foreign/misrouted Host fails closed to the default-shard chain.
  # Unset = unanchored (the pre-anchor behavior) — set it in any real deployment.
  # A BLANK env var is a misconfig, not a zone (round-2 #35): `if "" do` is truthy,
  # and an empty configured zone makes zone_matches? deny ALL subdomain routing —
  # fail-closed 400s in prod, but cross-tenant COMMINGLING into :default_shard if
  # that is ever set. Treat blank/whitespace as unset.
  zone = "SHARD_BASE_DOMAIN" |> System.get_env("") |> String.trim()

  if zone != "" do
    config :fathom, :shard_base_domain, zone
  end

  # Explicit ack for a prod deployment that intends UNANCHORED Host-subdomain routing (no
  # SHARD_BASE_DOMAIN). Without the zone anchor, shard_from_host promotes any attacker-controlled
  # Host first-label to a shard id, so Fathom.BootChecks.check_shard_base_domain! refuses to boot
  # an exposed data plane with the zone unset (expert review 2026-07-14 #6) — set this to override.
  if env_bool.("ALLOW_UNANCHORED_ROUTING") == true do
    config :fathom, :allow_unanchored_routing, true
  end

  if bind = System.get_env("HRANA_BIND_IP") do
    case :inet.parse_address(String.to_charlist(bind)) do
      {:ok, ip} -> config :fathom, :hrana_bind_ip, ip
      {:error, _} -> raise "HRANA_BIND_IP is not a valid IP address: #{inspect(bind)}"
    end
  end

  # Where the admin query console connects (expert review 2026-11-07 #41). Unset (the default) it
  # follows the Hrana listener's bound interface — `Fathom.QueryConsole.default_endpoint/0` — which
  # is right for a pinned `HRANA_BIND_IP`; set this only when the console must reach the listener
  # some other way (a different local address, a TLS terminator in front). Only the CONNECT target
  # changes: the console still sends the real `Host`, so routing, auth and admission still apply.
  # A blank value is unset (compose passes `X: "${X:-}"`).
  case System.get_env("QUERY_CONSOLE_ENDPOINT") do
    blank when blank in [nil, ""] ->
      :ok

    url ->
      case URI.parse(url) do
        %URI{scheme: scheme, host: host}
        when scheme in ["http", "https"] and is_binary(host) and host != "" ->
          config :fathom, :query_console_endpoint, String.trim_trailing(url, "/")

        _ ->
          raise "QUERY_CONSOLE_ENDPOINT must be an http(s) URL with a host: #{inspect(url)}"
      end
  end

  # In-app bearer-token auth on the Hrana data path (Fathom.HranaAuth). Off by default —
  # the network trust boundary above stands alone; set HRANA_AUTH=required to make every
  # stream open present a per-shard token (needed if 8080 is ever reachable beyond the LB,
  # or for revocable per-tenant credentials). Tokens are signed with SECRET_KEY_BASE.
  # Dedicated token-signing secret (expert review #31), separate from
  # SECRET_KEY_BASE so a data-path secret rotation never touches web sessions/CSRF.
  # Falls back to secret_key_base when unset (backward compatible).
  if token_secret = System.get_env("HRANA_TOKEN_SECRET") do
    config :fathom, :hrana_token_secret, token_secret
  end

  # The data-plane auth posture must be a DECISION, not a default (expert review 2026-10-10 #21).
  # Replication is fail-closed in prod (it refuses to boot without its bind IP and frame-auth key),
  # but an unset HRANA_AUTH silently shipped an unauthenticated data plane. Require it be set
  # explicitly — either value is accepted (`disabled` is a valid posture behind a trusted LB; the
  # operator just has to say so).
  if is_nil(System.get_env("HRANA_AUTH")) do
    raise """
    environment variable HRANA_AUTH is missing.
    Set it explicitly: HRANA_AUTH=required (every stream presents a per-shard token) or
    HRANA_AUTH=disabled (the network is the trust boundary: :8080 reachable only via the LB, and
    EVERY LB client can open EVERY shard — a single trust domain only; see docs/auth.md). Prod no longer defaults to an unauthenticated data plane.
    """
  end

  case System.get_env("HRANA_AUTH", "disabled") do
    "required" -> config :fathom, :hrana_auth, :required
    "disabled" -> config :fathom, :hrana_auth, :disabled
    other -> raise "HRANA_AUTH must be \"required\" or \"disabled\", got: #{inspect(other)}"
  end

  # Optional token expiry in seconds (unset ⇒ tokens don't expire; revoke by rotating
  # SECRET_KEY_BASE).
  if max_age = System.get_env("HRANA_TOKEN_MAX_AGE") do
    config :fathom, :hrana_token_max_age, parse_int!.("HRANA_TOKEN_MAX_AGE", max_age)
  end

  # Revocation-floor posture when the directory is unreadable and this node has no cached floor
  # (expert review 2026-10-12 #32; see Fathom.HranaAuth.Revocations). Default `fail_open` (decided
  # 2026-10-10 #7): consult the durable storage floor, else floor 0. `fail_closed` refuses the token
  # instead. Unset leaves the key unwritten so the module default stands. An unknown value raises at
  # boot rather than silently picking a posture.
  case System.get_env("HRANA_REVOCATION_ON_ERROR") do
    nil ->
      :ok

    "fail_open" ->
      config :fathom, :hrana_revocation_on_error, :fail_open

    "fail_closed" ->
      config :fathom, :hrana_revocation_on_error, :fail_closed

    other ->
      raise "HRANA_REVOCATION_ON_ERROR must be \"fail_open\" or \"fail_closed\", got: #{inspect(other)}"
  end

  # Budget for the durable storage-floor read on a cold hello (expert review 2026-10-29 #20; see
  # Fathom.HranaAuth.Revocations): ONE attempt, no retries, this many ms of wire time. Unset leaves
  # the key unwritten so the module default (3000) stands. A stall past it maps to the
  # HRANA_REVOCATION_ON_ERROR posture.
  if n = env_int_min!.("HRANA_STORAGE_FLOOR_BUDGET_MS", 1, "a positive integer (ms)") do
    config :fathom, :hrana_storage_floor_budget_ms, n
  end

  # Per-node open-shard cap (finding #14). config.exs sets a conservative finite default; operators
  # tune it to their node's measured fd/RSS density (mix fathom.scale --ramp) here.
  #
  # Must be positive (expert review 2026-11-07 #81). `0` used to be stored as 0, and `at_capacity?`
  # is then always true: every new shard open is `:node_at_capacity`, a node that boots healthy and
  # serves only the shards it already had. Unlike its sibling knobs (`MAX_CHECKOUTS_PER_SHARD`,
  # `SHARD_SOFT_HEAP_LIMIT_BYTES`, where 0 means "unlimited") there is no unbounded setting here to
  # reach for: the cap is the fd-cliff protection, and `:infinity` is not an env-selectable value.
  # So it raises instead of guessing which meaning of 0 was intended.
  if cap = System.get_env("MAX_OPEN_SHARDS") do
    case parse_int!.("MAX_OPEN_SHARDS", cap) do
      n when n > 0 ->
        config :fathom, :max_open_shards, n

      n ->
        raise "MAX_OPEN_SHARDS must be a positive integer, got: #{n} (0 would refuse every new shard)"
    end
  end

  # Background pre-eviction headroom below that cap (perf review 2026-10-21 #14). Unset = auto (1% of
  # the cap, at least 16); 0 turns it off (inline eviction at the cap only).
  if n = env_nonneg_int.("PRE_EVICT_HEADROOM") do
    config :fathom, :pre_evict_headroom, n
  end

  # Novel-shard creation rate limit (finding #14's churn half; see Fathom.Shards.NovelLimiter).
  # Grants/sec for brand-new shard ids only; unset = off. Size to tenant-signup rate with
  # headroom — legitimate novel creation is rare, so single digits/sec is generous.
  if rate = System.get_env("NOVEL_SHARD_RATE") do
    config :fathom, :novel_shard_rate, parse_int!.("NOVEL_SHARD_RATE", rate)
  end

  if burst = System.get_env("NOVEL_SHARD_BURST") do
    config :fathom, :novel_shard_burst, parse_int!.("NOVEL_SHARD_BURST", burst)
  end

  # Control-plane abuse throttles (#34; see Fathom.RateLimiter). ON by default in prod with
  # generous limits — brute-force / hammering protection should not be opt-in — tunable via env,
  # `=0` disables. The Hrana token path is HMAC-verified (not brute-forceable); these guard the
  # one shared admin password (#8) and the expensive /api ops (list/export/fork).
  #
  # Admin BasicAuth: lock out a source IP after this many failed attempts within the window.
  admin_fail_max =
    parse_int!.("ADMIN_AUTH_MAX_FAILURES", System.get_env("ADMIN_AUTH_MAX_FAILURES", "20"))

  if admin_fail_max > 0, do: config(:fathom, :admin_auth_max_failures, admin_fail_max)

  if window = System.get_env("ADMIN_AUTH_WINDOW_MS") do
    config :fathom, :admin_auth_window_ms, parse_int!.("ADMIN_AUTH_WINDOW_MS", window)
  end

  # /api per-IP request rate: this many requests per window before 429.
  api_rate = parse_int!.("API_RATE_LIMIT", System.get_env("API_RATE_LIMIT", "120"))
  if api_rate > 0, do: config(:fathom, :api_rate_limit, api_rate)

  if window = System.get_env("API_RATE_WINDOW_MS") do
    config :fathom, :api_rate_window_ms, parse_int!.("API_RATE_WINDOW_MS", window)
  end

  # Which peers may speak for a client via `X-Forwarded-For` (expert review 2026-08-01 #35).
  # Comma-separated addresses or CIDR, IPv4 or IPv6.
  #
  # Both throttles above are documented as PER-IP, but `conn.remote_ip` behind a proxy is the
  # PROXY — so unset, they degrade to ONE shared bucket for the whole fleet: one attacker's failed
  # logins lock out every operator (the lockout is checked before credentials are verified), and
  # the /api limit becomes a global cap that limits no attacker. Set this to the addresses of
  # whatever terminates TLS in front of `:4000` — the same thing `force_ssl: rewrite_on:
  # [:x_forwarded_proto]` in prod.exs already assumes exists.
  #
  # UNSET IS FAIL-CLOSED, not fail-open: the header is ignored entirely and behaviour is exactly
  # what it was. Never set this to a range you do not control — a peer inside it can name any
  # client it likes, which would let an attacker both evade their own limit and pin a real
  # operator into the lockout.
  if proxies = System.get_env("TRUSTED_PROXIES") do
    config :fathom,
           :trusted_proxies,
           proxies |> String.split(",", trim: true) |> Enum.map(&String.trim/1)
  end

  # The opt-out for the prod boot guard that refuses throttles on with no trusted proxy (expert
  # review 2026-10-12 #12). Only for a deployment with NOTHING in front of :4000, where remote_ip
  # is already the client. Setting it behind a proxy reinstates the one-flood lockout.
  if env_bool.("ADMIN_THROTTLE_SHARED_BUCKET_OK") == true do
    config :fathom, :admin_throttle_shared_bucket_ok, true
  end

  # Wildcard-TLS serving (#35): set when the deployment terminates TLS with a `*.<zone>` wildcard
  # cert, which CANNOT serve an id that isn't a DNS-safe label (an underscore id — RFC 6125). With
  # this on, `Tenants.provision`/`fork` REFUSE such an id (422) instead of handing back an un-servable
  # `libsql://<id>.<zone>` URL; off (default) they provision but return a `warnings` entry.
  if env_bool.("WILDCARD_TLS_SERVING") == true do
    config :fathom, :wildcard_tls_serving, true
  end

  # Fork-from-template (finding #10): birth admitted NOVEL shards at the fleet HEAD from
  # the retained template@HEAD snapshot (mix fathom.snapshot template-head). Off by
  # default; enable only with a template + snapshot in place. Fork failures fall back to
  # born-empty. See config/config.exs and Fathom.Migrator.fork_from_template/1.
  if env_bool.("FORK_FROM_TEMPLATE") == true do
    config :fathom, :fork_from_template, true
  end

  config :fathom, FathomWeb.Endpoint,
    url: [host: host, port: 443, scheme: "https"],
    http: [
      # Enable IPv6 and bind on all interfaces.
      # Set it to  {0, 0, 0, 0, 0, 0, 0, 1} for local network only access.
      # See the documentation on https://hexdocs.pm/bandit/Bandit.html#t:options/0
      # for details about using IPv6 vs IPv4 and loopback vs public addresses.
      ip: {0, 0, 0, 0, 0, 0, 0, 0}
    ],
    secret_key_base: secret_key_base

  # ## SSL Support
  #
  # To get SSL working, you will need to add the `https` key
  # to your endpoint configuration:
  #
  #     config :fathom, FathomWeb.Endpoint,
  #       https: [
  #         ...,
  #         port: 443,
  #         cipher_suite: :strong,
  #         keyfile: System.get_env("SOME_APP_SSL_KEY_PATH"),
  #         certfile: System.get_env("SOME_APP_SSL_CERT_PATH")
  #       ]
  #
  # The `cipher_suite` is set to `:strong` to support only the
  # latest and more secure SSL ciphers. This means old browsers
  # and clients may not be supported. You can set it to
  # `:compatible` for wider support.
  #
  # `:keyfile` and `:certfile` expect an absolute path to the key
  # and cert in disk or a relative path inside priv, for example
  # "priv/ssl/server.key". For all supported SSL configuration
  # options, see https://hexdocs.pm/plug/Plug.SSL.html#configure/1
  #
  # We also recommend setting `force_ssl` in your config/prod.exs,
  # ensuring no data is ever sent via http, always redirecting to https:
  #
  #     config :fathom, FathomWeb.Endpoint,
  #       force_ssl: [hsts: true]
  #
  # Check `Plug.SSL` for all available options in `force_ssl`.
end
