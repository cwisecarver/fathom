#!/usr/bin/env bash
# Fathom chaos-rig driver — the "failover time + loss window" layer of
# docs/deploy-cluster.md "Chaos testing" (the in-process suite pins safety;
# this rig measures latency and demonstrates the failure modes end to end).
#
#   ./chaos.sh build              build the fathom release image
#   ./chaos.sh build-driver       build the in-network elixir tpc-driver image (for TPC_NET=container)
#   ./chaos.sh up | down | logs [-f] [svc]   (logs prints and exits; -f follows)
#                                 (`up` caps VM writeback at 1 GB; RIG_DIRTY_BACKGROUND_BYTES=0 keeps the default)
#   ./chaos.sh smoke              write+read a few tenants through the LB; check isolation
#   ./chaos.sh owner <shard>      which node holds the shard file
#   ./chaos.sh latency <ms>|clear inject S3 latency on every node (toxiproxy)
#   ./chaos.sh repl-latency <ms>|clear  inject latency on the REPLICATION (follower) links to model a
#                                 cross-AZ/region replica set. Needs `REPL_VIA_TOXI=1 ./chaos.sh up`.
#   ./chaos.sh failover <shard>   silent-kill the owner; time LB reroute + survivor steal
#   ./chaos.sh failover-herd [shards]  kill a node holding N shards; measure time-to-served
#                                 across ALL its tenants (p50/p90/p99/max) — the herd
#   ./chaos.sh deploy [shards node]  clean-shutdown (rolling-deploy) proof: hold N open+dirty shards
#                                 on a node, SIGTERM it, verify the graceful terminate flushed EVERY
#                                 shard (zero loss) — the herd analog of failover for a node upgrade
#   ./chaos.sh pause-fence <shard>  freeze the owner past TTL; steal on a survivor;
#                                   unpause the zombie and prove it self-fences
#   ./chaos.sh partition <node> [secs]  cut one node off S3; observe lapse + recovery
#   ./chaos.sh soak <secs>        sustained load + node churn; end-to-end integrity check
#   ./chaos.sh hotspots [shards secs zipf workers]  drive Zipf-skewed REAL Hrana
#                                 traffic through the LB, then read Fathom.ShardLoad.top
#                                 per node — the non-synthetic Phase-2 §B hot-spot run
#   ./chaos.sh rebalance [shard secs]  the Phase-2 B1 handoff live: detect a hot shard,
#                                 pin it + reload the LB, drain the source, prove it moved
#   ./chaos.sh replication [shard]  Phase-2 A2: prove every node's follower listener accepts
#                                 from its peers (the half that was never started outside tests).
#                                 Add REPLICATION_ENABLED=true — to `up` AND to this — to also
#                                 ship a write and check followers hold a replica.
#   TPC_NET=container TPC_DRIVER=elixir ./chaos.sh repl-cpu [tenants]  CPU ATTRIBUTION for replication
#                                 (expert review 2026-10-19 #15): runs a tpc-fleet at `tenants` (default
#                                 1024) and, once load is flowing, samples every node in parallel every
#                                 REPL_CPU_TICK_S (5) s for REPL_CPU_TICKS (12) ticks: :reductions delta per
#                                 replication role, run-queue length, msacc busy% for scheduler / dirty-IO /
#                                 poll. Prints reductions per committed replication txn per role. Run it
#                                 with replication ON, then again on a fleet brought up with
#                                 REPLICATION_ENABLED=false for the baseline. Never part of a gate.
#   ./chaos.sh repl-latency <ms>|clear [node]  latency on the follower links (REPL_VIA_TOXI=1); with a node, ONE link
#   ./chaos.sh wake-big <MB>      time the first write after a <MB> tenant idle-drops (replication ON, flush 30 s)
#   ./chaos.sh bulk-commit <MB>   one large single transaction: wall time + replicated commit rounds
#   TPC_NET=container TPC_DRIVER=elixir ./chaos.sh tpc-churn [tenants duration_s median_gap_s retain:idle,...]
#                                 lognormal-gap idle->reopen churn; A/B SHARD_RETAIN_LOCAL_BYTES x SHARD_IDLE_MS
#   ./chaos.sh msacc-poll [secs] [-- <arm args>]  :msacc poll-thread busy% on every node (review #21)
#   ./chaos.sh seed-rate [kib...] Phase-2 A2: what one seed costs by shard size (default 64 1024
#                                 8192 32768 KiB) — per-seed ms and the first-write latency a
#                                 seed-on-ownership-change rule would add. Needs REPLICATION_ENABLED;
#                                 SEED_LINK_KBPS=125000 (+ REPL_VIA_TOXI=1 on up) models a 1 Gbit link.
#   ./chaos.sh rpo [shard]        Phase-2 A2: kill a node with NO flush in between and prove an
#                                 acked, replicated write survives on a survivor that holds no
#                                 replica of its own. Runs BOTH arms — gate off must LOSE the row,
#                                 gate on must KEEP it — so a run that proves nothing says so.
#                                 Needs REPLICATION_ENABLED=true on `up`.
#   ./chaos.sh quorum-loss [shard]  Phase-2 A2: kill several followers at the SAME INSTANT — the
#                                 boundary `soak` cannot reach, since it kills one at a time. Runs
#                                 BOTH arms: n-q dead must keep committing, n-q+1 dead must fail
#                                 closed AND fast (Quorum's :impossible branch, not the 5s ship
#                                 timeout). Needs REPLICATION_ENABLED=true on `up` AND here.
#   ./chaos.sh tpcb [shards txns accounts]  remote TPC-B: RTT probe + N tenant shards driven
#                                 through the LB by a real libSQL client (the Phase-4 realism run)
#   ./chaos.sh tpcc [max_w threads txns scale]  remote TPC-C: W=1..max_w sweep through the LB
#                                 by a real libSQL client — per-txn-type latency + tpmC
#   ./chaos.sh tpc-fleet [tenants_csv per_client accounts]  multi-tenant TPC-B THROUGHPUT across the
#                                 fleet: sweep the tenant count (one single-writer shard each), read
#                                 aggregate txn/s + the per-node load split — the throughput-across-nodes run
#   TPC_NET=container TPC_DRIVER=elixir ./chaos.sh tpc-tail [tenants per_client accounts runs]  TAIL
#                                 measurement (expert review 2026-10-20-2027 #3): `runs` (default 3)
#                                 CLOSED-loop runs, then `runs` OPEN-loop runs at TPC_OPEN_FRAC (0.7) of
#                                 the closed-loop median txn/s (or TPC_OPEN_RATE=<txn/s>); per run p99
#                                 with a bootstrap CI, p99 excluding the first TPC_EXCL_S (10) s, the
#                                 p99-by-10s-window series, per-node p99, and the A2 commit histograms
#   TPC_NET=container ./chaos.sh tpcc-fleet [tenants_csv per_client scale]  the TPC-C analog: sweep the
#                                 tenant count with a 1-warehouse TPC-C per tenant; aggregate tpmC +
#                                 per-node split (elixir driver only)
#   TPC_DRIVER=elixir ./chaos.sh pool-fleet [tenants streams ops caps_csv]  CONNECTION-POOL A/B:
#                                 `streams` concurrent one-shot (open+exec+close) workers per tenant
#                                 shard, alternating max_per_scope over caps_csv; ops/s + pool hit%
#   TPC_DRIVER=elixir ./chaos.sh pool-gap [tenants streams_csv ops gap_s cap]  SAME-SHARD COLLAPSE
#                                 reproducer: rounds on the SAME shard(s) separated by an idle gap the
#                                 coordinator+Session survive; prints seeds, checkpoint_during_push,
#                                 session_down, catching_up and clock-lag counts per round
#   TPC_DRIVER=elixir ./chaos.sh tpcb|tpc-fleet  drive with the Filo.Client BEAM driver
#                                 (tpc_driver.exs): one process per client instead of python's
#                                 thread-per-client, so one box models far more concurrent clients.
#                                 Covers rtt/tpcb/tpcc.
#   TPC_NET=container TPC_DRIVER=elixir ./chaos.sh tpcb|tpc-fleet  run that driver IN-NETWORK
#                                 (compose run driver → LB as http://lb), past the host forwarder's
#                                 ~1k-conn ceiling. Build it once: `./chaos.sh build-driver`.
#   TPC_DRIVER=elixir ./chaos.sh tpc-sparse [tenants ops think_ms graces_csv]  SPARSE-TENANT arm (expert
#                                 review 2026-10-29 #2): one one-shot write per tenant per think_ms
#                                 (open loop, default 1000 ms; keep it above the pool drain grace, which is
#                                 2000 ms by default since 2026-10-31, so pass graces_csv below the think time
#                                 to see drains), rounds alternating POOL_DRAIN_GRACE_MS over graces_csv
#                                 (default 250,5000,250,5000); p99, pool hit% and A2 commit histograms
#   RIG_DISK_CAP=gp3|gp3-split ./chaos.sh up   cap each node's disk at gp3 (3000 IOPS / 125 MiB/s; see
#                                 docker-compose.gp3*.yml) - `gp3`: data+replicas share one cap,
#                                 `gp3-split`: replicas on the second disk, the same cap on EACH device
#   RIG_DISK_CAP=... ./chaos.sh disk-cap [show|probe]  prove the cap is applied to the device that backs
#                                 /data (io.max vs the VM's major:minor) and that it binds (dd probe)
#   TPC_AUTH=required ./chaos.sh up   nodes run HRANA_AUTH=required (docker-compose.auth.yml); the same
#                                 variable on any elixir-driver arm mints one token per tenant and
#                                 sends it (rtt|tpcb|oneshot-fleet arms: tpc-fleet, tpc-tail, pool-*, tpc-sparse)
#   TPC_RESTART_NODE=fathom3 [TPC_RESTART_AT_S=60] ./chaos.sh tpc-tail ...  `compose restart` that node
#                                 mid-run (tpcb / oneshot-fleet driver runs only); with TPC_AUTH the cold-auth phase
#   REPLICATION_ENABLED=true ./chaos.sh takeover-chain [shard]  A -> B (killed right after its steal) -> C on real
#                                 MinIO: the lock's took_from chain, the recovery floor's exclusions, no acked-row loss
#   REPLICATION_ENABLED=true ./chaos.sh takeover-spare [shard]  A -> B (serves, drops DIRTY) -> C with one non-owner
#                                 peer silenced: does the recovery floor keep its spare answer (review 2026-12-04 #3)?
#   ./chaos.sh rollout [tenants limit timeout_s]  fleet SCHEMA-MIGRATION throughput: seed N tenants
#                                 at v1, release v2, run the sweep, measure shards/s + the rate/ETA
#                                 status/0 reports + the per-node split from shard_migrated telemetry
#                                 — the evidence base for :reconcile_batch_size (review 2026-08-01 #43)
#   ./chaos.sh density [shards workers]  mint N novel shards through the LB; read per node
#                                 the coordinators held (the partition) + BEAM/RSS per shard
#                                 (the cost) — the fathom counterpart to turso_density.sh
#   ./chaos.sh served [per]       hold `per` shards under a LIVE connection on each node at once
#                                 (the fd-bound served ceiling, ~220 KiB/shard); needs container
#                                 nofile raised (compose sets soft 65536; default 1024 caps ~940)
#   ./chaos.sh served-data [per rows blob]  same, but each shard seeded with rows×blob bytes and
#                                 scanned — the data-bearing served cost (page cache + 3 WAL fds/shard)
#   ./chaos.sh latency-cost [ms samples rows blob]  MEASURE cold-open (pull) + flush (upload) cost
#                                 per node, baseline vs an injected S3 RTT — the TPC Phase-4 follow-on
#                                 (what `latency <ms>` INJECTS, this quantifies). Cold-open ≈ ~2× one-way
#
# All timings are RELATIVE (one host, loopback MinIO): run `latency 30` first so
# failover numbers reflect a real S3 RTT rather than loopback.

set -u -o pipefail
cd "$(dirname "$0")"

LB_PORT=${LB_PORT:-8080}
LB=${LB:-http://localhost:$LB_PORT}
TOXI=${TOXI:-http://localhost:8474}
DOMAIN=fathom.test
TTL_MS=10000
# A steal is allowed once the owner's heartbeat age exceeds TTL + steal_margin
# (the clock-skew guard, Fathom.Shard.Storage.steal_margin_ms, default 5000 and
# not overridden in the rig). Scenarios that force a steal must wait past both.
STEAL_MARGIN_MS=5000
# FIVE nodes since Phase-2 A2 (docs/a2-quorum-replication.md): a shard's replica set is
# 1 primary + 4 read-only followers acking at 2-of-4, so five is the MINIMUM fleet that can
# hold one. Every scenario below reads this array rather than naming nodes, so growing the
# fleet is this one line plus the port map — the exceptions are noted where they exist
# (`deploy`/`failover-herd` target fathom1 by default, and the control-plane rpc calls in
# `rebalance`/`rollout` go to fathom1 because Postgres is fleet-shared, not per-node).
NODES=(fathom1 fathom2 fathom3 fathom4 fathom5)
# direct (LB-bypassing) Hrana port per node, for forced-steal experiments.
# A function (not an associative array) so the script runs on macOS's bash 3.2.
direct_port() {
  case $1 in
    fathom1) echo 18081 ;;
    fathom2) echo 18082 ;;
    fathom3) echo 18083 ;;
    fathom4) echo 18084 ;;
    fathom5) echo 18085 ;;
    *) echo "unknown node: $1" >&2; return 1 ;;
  esac
}

# -- docker CLI resolution (colima setups often have the CLI unlinked) ---------
if command -v docker >/dev/null 2>&1; then
  DOCKER=docker
else
  DOCKER=$(ls /opt/homebrew/Cellar/docker/*/bin/docker 2>/dev/null | head -1)
  [ -n "$DOCKER" ] || { echo "docker CLI not found" >&2; exit 1; }
  export DOCKER_HOST=${DOCKER_HOST:-unix://$HOME/.colima/default/docker.sock}
fi
compose() { "$DOCKER" compose "$@"; }
cname() { echo "fathom-chaos-$1-1"; }
netname() { echo "fathom-chaos_default"; }
# The fixed address docker-compose.yml gives fathomN; a reconnect must ask for it back.
nodeip() { echo "10.200.0.1${1#fathom}"; }

# Descriptor 3 = the terminal's stderr, saved before any caller's `2>/dev/null`. The tpc arms run the
# driver as `json=$(tpc_run ... 2>/dev/null)`, which would swallow a note written from inside
# tpc_run (the restart timestamps); `>&3` goes around that.
exec 3>&2

# -- opt-in rig overlays (expert review 2026-10-29 #16, #18) ------------------------------------------
# Everything below is OFF unless asked for, so a plain `./chaos.sh up` is exactly what it was. Runbook:
# docs/runbooks/rig-arms.md.
#
#   RIG_DISK_CAP=gp3         docker-compose.gp3.yml: every node's block I/O capped at a gp3 volume
#   RIG_DISK_CAP=gp3-split   docker-compose.replicadisk.yml + docker-compose.gp3-split.yml: replicas on
#                            the second virtio disk, the same cap on EACH device
#   TPC_AUTH=required        docker-compose.auth.yml: nodes run HRANA_AUTH=required (the tpc arms then
#                            mint and send a token per tenant, see tpc_run)
#   RIG_LB_VARIANT=<v>[,<v>] docker-compose.lbvariant.yml: nginx.conf with an A/B change applied, GENERATED
#                            from nginx.conf on every run so the arm cannot drift from the LB config.
#                            workers4 (4 nginx workers, tuning audit 2026-11-11 #8), noaccesslog (no
#                            per-request access log, #5)
#
# Overlays stack on COMPOSE_FILE (docker compose's own mechanism, which the replicadisk header already
# documents), exported here so every compose call in this script - up, exec, run driver - sees the
# same project. A COMPOSE_FILE the caller already set is kept and extended.
rig_add_compose_file() {
  local f=$1
  : "${COMPOSE_FILE:=docker-compose.yml}"
  case ":$COMPOSE_FILE:" in
    *":$f:"*) ;;
    *) COMPOSE_FILE="$COMPOSE_FILE:$f" ;;
  esac
  export COMPOSE_FILE
}

# rig_vm_disk <path>: the WHOLE-DISK device that backs <path> inside the colima VM, e.g. /dev/vdc for a
# /var/lib/docker on /dev/vdc1 (on the 2026-10-30 rig it is colima's data disk vdc, NOT the root disk
# vda). io.max (what docker's blkio_config becomes) is a whole-disk control: naming the partition is
# refused, and the cap would not be on the queue the I/O goes through anyway. `findmnt -T` resolves the
# filesystem holding <path> (stripping the `[/docker]` bind-subpath suffix); `lsblk PKNAME` walks a
# partition up to its disk. The script goes through `sh -c` as separate args: `colima ssh -- "<script>"`
# treats the whole string as one command name.
rig_vm_disk() {
  command -v colima >/dev/null 2>&1 || return 1
  local script="d=\$(findmnt -no SOURCE -T $1 2>/dev/null | head -n1); d=\${d%%\\[*}; [ -n \"\$d\" ] || exit 1; p=\$(lsblk -no PKNAME \"\$d\" 2>/dev/null | head -n1); if [ -n \"\$p\" ]; then echo \"/dev/\$p\"; else echo \"\$d\"; fi"
  colima ssh -- sh -c "$script" 2>/dev/null | tr -d '\r'
}

# rig_vm_majmin <device>: the device's major:minor inside the VM (what io.max is keyed by).
rig_vm_majmin() {
  colima ssh -- sh -c "lsblk -dno MAJ:MIN $1" 2>/dev/null | tr -d '\r '
}

case "${RIG_DISK_CAP:-}" in
  "") ;;
  gp3|gp3-split)
    # gp3 baseline: 3,000 IOPS and 125 MiB/s (an external AWS figure, docs/deploy-cluster.md).
    # RIG_CAP_MIBPS / RIG_CAP_IOPS change both devices' rate together, which is the point of the A/B.
    export RIG_CAP_IOPS=${RIG_CAP_IOPS:-3000}
    export RIG_CAP_BPS=${RIG_CAP_BPS:-$(( ${RIG_CAP_MIBPS:-125} * 1048576 ))}
    if [ -z "${RIG_DATA_DEV:-}" ]; then
      RIG_DATA_DEV=$(rig_vm_disk /var/lib/docker)
      [ -n "$RIG_DATA_DEV" ] || { echo "RIG_DISK_CAP=$RIG_DISK_CAP: could not resolve the disk behind /var/lib/docker in the colima VM; set RIG_DATA_DEV=/dev/<whole disk> (docs/runbooks/rig-arms.md, 'Finding the device')" >&2; exit 1; }
    fi
    export RIG_DATA_DEV
    if [ "$RIG_DISK_CAP" = gp3-split ]; then
      if [ -z "${RIG_REPLICA_DEV:-}" ]; then
        RIG_REPLICA_DEV=$(rig_vm_disk /mnt/lima-replicadisk)
        [ -n "$RIG_REPLICA_DEV" ] || { echo "RIG_DISK_CAP=gp3-split: could not resolve the disk behind /mnt/lima-replicadisk; set up the second disk (docker-compose.replicadisk.yml header) or set RIG_REPLICA_DEV" >&2; exit 1; }
      fi
      # A replica mount that is not its own disk resolves to the root disk, and a "split" arm that is
      # really the shared arm would be reported as a null result.
      [ "$RIG_REPLICA_DEV" != "$RIG_DATA_DEV" ] || { echo "RIG_DISK_CAP=gp3-split: /mnt/lima-replicadisk is on $RIG_DATA_DEV, the same disk as /var/lib/docker, so there is no second device to cap (is the colima additionalDisks entry applied? docker-compose.replicadisk.yml header)" >&2; exit 1; }
      export RIG_REPLICA_DEV
      rig_add_compose_file docker-compose.replicadisk.yml
      rig_add_compose_file docker-compose.gp3-split.yml
      echo "rig disk cap: gp3-split - data $RIG_DATA_DEV and replicas $RIG_REPLICA_DEV, EACH capped at $((RIG_CAP_BPS / 1048576)) MiB/s and $RIG_CAP_IOPS IOPS per node" >&3
    else
      rig_add_compose_file docker-compose.gp3.yml
      echo "rig disk cap: gp3 - data and replicas share $RIG_DATA_DEV, capped at $((RIG_CAP_BPS / 1048576)) MiB/s and $RIG_CAP_IOPS IOPS per node" >&3
    fi
    ;;
  *) echo "RIG_DISK_CAP must be gp3 or gp3-split, got: $RIG_DISK_CAP" >&2; exit 64 ;;
esac

# TPC_AUTH=required: see tpc_run. The overlay gives the nodes HRANA_AUTH=required and the in-network
# driver its read-only token mount; ./tpc-auth must exist first or docker creates it root-owned.
case "${TPC_AUTH:-}" in
  "") ;;
  required) mkdir -p tpc-auth; rig_add_compose_file docker-compose.auth.yml ;;
  *) echo "TPC_AUTH must be 'required' (or unset), got: $TPC_AUTH" >&2; exit 64 ;;
esac

# RIG_LB_VARIANT=<v>[,<v>...]: render nginx.variant.conf from nginx.conf (never a hand-kept copy: the two
# variants used to be whole-file copies that silently missed every later nginx.conf edit) and mount it
# over the LB's config. Each edit must match nginx.conf exactly once, so an nginx.conf change that moves
# the anchor fails here instead of producing an arm that quietly is not the arm.
case "${RIG_LB_VARIANT:-}" in
  "") ;;
  *)
    /usr/bin/python3 - "$RIG_LB_VARIANT" <<'PY' || exit 64
import re, sys
edits = {
    "workers4": (r"(?m)^worker_processes auto;", "worker_processes 4;  # RIG_LB_VARIANT=workers4"),
    "noaccesslog": (r"(?m)^http \{\n", "http {\n  access_log off;  # RIG_LB_VARIANT=noaccesslog\n"),
}
conf = open("nginx.conf").read()
for name in filter(None, sys.argv[1].split(",")):
    if name not in edits:
        sys.exit(f"RIG_LB_VARIANT: unknown variant {name!r} (known: {', '.join(sorted(edits))})")
    pattern, repl = edits[name]
    conf, n = re.subn(pattern, lambda _m, r=repl: r, conf)
    if n != 1:
        sys.exit(f"RIG_LB_VARIANT={name}: expected exactly one match for {pattern!r} in nginx.conf, found {n}")
open("nginx.variant.conf", "w").write(conf)
PY
    rig_add_compose_file docker-compose.lbvariant.yml
    echo "rig LB variant: $RIG_LB_VARIANT (nginx.variant.conf generated from nginx.conf)" >&3
    ;;
esac

now_ms() { /usr/bin/python3 -c 'import time; print(int(time.time()*1000))'; }

# -- Hrana v2 pipeline over HTTP ------------------------------------------------
# pipeline_body <sql>: the one request body every rig probe sends: execute <sql>, then close.
pipeline_body() {
  printf '{"requests":[{"type":"execute","stmt":{"sql":%s}},{"type":"close"}]}' "$(jq -Rn --arg s "$1" '$s')"
}

# pipeline_ok <http-code> <body>: THE definition of "the write succeeded" (audit 2026-11-13 #23; there used
# to be three, with different strictness). rc 0 ONLY on HTTP 200 AND a well-formed pipeline whose execute
# result is type "ok" AND no error-typed result anywhere. A refused stream open (lease held / node down)
# comes back as a non-2xx or an error-shaped body with NO .results; a 200 carrying one is a failure too, or
# a failover experiment would time a false success.
pipeline_ok() {
  local code=$1 body=$2
  [ "$code" = 200 ] || return 1
  [ "$(printf '%s' "$body" | jq -r 'try (.results[0].type) catch "none"' 2>/dev/null)" = ok ] || return 1
  [ "$(printf '%s' "$body" | jq -r '[.results[]? | select(.type=="error")] | length' 2>/dev/null)" = 0 ]
}

# hrana <base-url> <shard> <sql>  → full pipeline response JSON on stdout; rc per pipeline_ok.
hrana() {
  local base=$1 shard=$2 sql=$3 raw code out
  raw=$(curl -sS --max-time 8 -w $'\n%{http_code}' -X POST "$base/v2/pipeline" \
    -H "Host: $shard.$DOMAIN" -H "Content-Type: application/json" \
    -d "$(pipeline_body "$sql")") || return 1
  code=${raw##*$'\n'}   # trailing status line
  out=${raw%$'\n'*}     # body
  echo "$out"
  pipeline_ok "$code" "$out"
}

sql() { hrana "$LB" "$@"; }                      # through the LB

# rpc <node> <elixir-expr>: evaluate on a running node via the release, return stdout.
rpc() { local node=$1; shift; compose exec -T "$node" /app/bin/fathom rpc "$*" 2>/dev/null | tr -d '\r'; }
# other_node <node>: any NODES element that isn't <node>.
other_node() { local not=$1 n; for n in "${NODES[@]}"; do [ "$n" != "$not" ] && { echo "$n"; return 0; }; done; }
sql_direct() { local node=$1; shift; hrana "http://localhost:$(direct_port "$node")" "$@"; }

# The HTTP status of one statement through the LB, and nothing else. For checks that need to know
# WHETHER a request succeeded rather than what it returned — `hrana` prints the body and its exit
# code collapses several failure kinds, so a caller that only wants "did this work" ends up
# redirecting the body away and losing the status with it.
hrana_status() {
  local shard=$1 sql=$2
  curl -sS --max-time 20 -o /dev/null -w '%{http_code}' -X POST "$LB/v2/pipeline" \
    -H "Host: $shard.$DOMAIN" -H "Content-Type: application/json" \
    -d "$(pipeline_body "$sql")" \
    2>/dev/null || echo "ERR"
}
val() { jq -r '.results[0].response.result.rows[0][0].value'; } # first row/col
vals() { jq -r '.results[0].response.result.rows[]?[0].value'; } # every row, first col

# recoverable_seqs <tenant>: every `seq` an operator could still recover on ANY node, one per
# line — across all three places an acked row legitimately survives a kill.
#
# A shard whose owner is SIGKILLed mid-write keeps its un-flushed rows in that node's local file.
# From there the row can end up in any of:
#
#   <shard>.db           the node's plain local copy, when it has NOT re-opened the shard since
#                        restarting — nothing has run the fork check yet, so the rows just sit
#                        there. Easy to forget because this file is invisible through the LB,
#                        which serves whichever node currently owns the lease.
#   <shard>.db.forked.*  quarantined on re-open, once the node sees a peer advanced the lineage.
#   <shard>.db.fenced.*  quarantined when the lease was superseded with un-flushed writes
#                        ("acked writes preserved for recovery" — a DIFFERENT suffix, and the
#                        first version of this helper globbed only `.forked.*` and missed it).
#
# Scanning fewer than all three under-counts, and soak then reports recoverable rows as DESTROYED.
recoverable_seqs() {
  local t=$1 n
  for n in "${NODES[@]}"; do
    rpc "$n" "
      ([\"/data/shards/$t.db\"] ++ Path.wildcard(\"/data/shards/$t.db.forked.*\") ++
         Path.wildcard(\"/data/shards/$t.db.fenced.*\"))
      |> Enum.filter(&File.exists?/1)
      |> Enum.each(fn f ->
        case Fathom.Shard.Connection.open(f) do
          {:ok, c} ->
            case Fathom.Shard.Connection.query(c, \"SELECT seq FROM kv\", []) do
              {:ok, %{rows: rows}} -> Enum.each(rows, fn [s] -> IO.puts(s) end)
              _ -> :ok
            end
            Fathom.Shard.Connection.close(c)
          _ -> :ok
        end
      end)"
  done
}
# `val` yields the literal "null" on an error/empty response. Guard every arithmetic use:
# bash arithmetic treats a bare word as a variable name, so `$(( n + null ))` aborts under set -u.
is_num() { case "${1:-}" in ''|*[!0-9]*) return 1 ;; *) return 0 ;; esac; }
# A survivor starts its own TTL + margin watch on its FIRST look at a dead owner's lease (the
# clock-free steal, Jepsen 2026-10-24 finding 3), so a fixed sleep past the TTL is not enough:
# the first direct request is refused and only starts the clock. Poll a read until the takeover
# lands; the scenario's own write then goes in once, so a retry can never duplicate it.
await_steal() {
  local node=$1 shard=$2 out deadline=$((SECONDS + (TTL_MS + STEAL_MARGIN_MS) / 1000 + 20))
  while (( SECONDS < deadline )); do
    out=$(sql_direct "$node" "$shard" "SELECT count(*) FROM kv" 2>/dev/null | val)
    is_num "$out" && return 0
    sleep 2
  done
  return 1
}

# seed <shard>: kv table exists AND is EMPTY.
#
# Every run starts fresh. This used to be `CREATE TABLE IF NOT EXISTS` alone, so a shard kept
# whatever earlier runs left in it — and since the rig reuses shard files and the object store
# across runs, that state is durable and silently carried forward.
#
# It is not cosmetic: `soak` compares rows it ACKED this run against rows STORED in the shard,
# so a previous run's survivors counted as stored but never as acked and the headline came out
# as NEGATIVE loss (`acked=1233 stored=1808 lost=-575`). Diagnosed by grouping on `seq`: every
# value appeared exactly twice and never three times — one copy per run. `smoke` drifted the
# same way, reporting rows=2, then 3, then 5 across successive runs.
#
# Truncating here rather than in each command means every caller (smoke, failover, pause-fence,
# soak, rebalance) gets a clean baseline by construction, and a command added later
# cannot forget to. Every current caller seeds once at setup, never between steps, so this
# cannot clear data a run is still relying on.
seed() {
  sql "$1" "CREATE TABLE IF NOT EXISTS kv (id INTEGER PRIMARY KEY AUTOINCREMENT, tenant TEXT, seq INTEGER)" >/dev/null
  sql "$1" "DELETE FROM kv" >/dev/null 2>&1 || true

  # Quarantine copies are durable too, and truncating only the LIVE table left them behind.
  # `soak` now reconciles acks against `.forked.*` (see forked_seqs), so a previous run's
  # quarantine files counted as this run's recoverable rows: the first run with the new verdict
  # printed DESTROYED=-656, negative because `recoverable` (1125, carrying seqs up to 1809 from
  # the prior run) exceeded `acked` (469). Exactly the shape of the `lost=-575` contamination
  # this function's DELETE was written for — a second surface of the same bug.
  #
  # `.fenced.*` and `.corrupt.*` are swept for the same reason: they are per-shard forensic
  # copies a later run must not inherit.
  local n
  for n in "${NODES[@]}"; do
    compose exec -T "$n" sh -lc \
      "rm -f /data/shards/$1.db.forked.* /data/shards/$1.db.fenced.* /data/shards/$1.db.corrupt.*" \
      >/dev/null 2>&1 || true
  done

  # Make the empty state DURABLE before the run starts. The DELETE above only lands in the
  # owner's local file; if a churn kill hits before the next periodic flush, a survivor
  # cold-opens the last STORED object — which still holds the previous run's rows. That is how
  # a 90s soak came back with `t6 acked=49 stored=152`: 152 was mostly last run's data restored
  # from S3, and it dragged `needs-operator-recovery` negative. Same "every run starts fresh"
  # contract as the DELETE; it just has to reach storage to hold across a kill.
  for n in "${NODES[@]}"; do
    rpc "$n" "Fathom.Shards.flush(\"$1\")" >/dev/null 2>&1 || true
  done
}

# -- commands -------------------------------------------------------------------
cmd_build() { compose build migrate; }
# The in-network elixir driver image (deploy/chaos/Dockerfile.driver), used by TPC_NET=container.
cmd_build_driver() { compose build driver; }
# `ensure_nodes_up` runs LAST so its status is the function's status. A shell function returns the
# exit code of its final command, so ordering it before `compose ps`/`check_lb_port` — both of which
# succeed — silently swallowed the failure and `up` returned 0 with a node dead, which is the exact
# thing this check exists to stop.
cmd_up()    { set_vm_writeback; check_docker_disk_headroom; compose up -d --wait --wait-timeout 180 || true; compose ps; check_lb_port; ensure_nodes_up; }

# Cap the docker VM's dirty page cache so writeback runs steadily instead of in bursts.
#
# The colima VM has ~94 GB of RAM, so the kernel's default `dirty_background_ratio=10` (~9.4 GB) is
# never reached: dirty pages (mostly A2 follower writes, which are not fsynced) pile up until the
# 30 s `dirty_expire_centisecs` and ~7 GB is then written back at once. Every `synchronous=FULL`
# commit fsync waits behind that, which put a 1.1-1.2 s p99 spike in the 30 s and 60 s windows of
# every replication-ON tpc-fleet run (docs/reviews/tpc-fleet-repl-on-2026-10-26.md). Measured at
# 1024 tenants: default 4,317 txn/s p99 598 ms; 1 GB 4,008 / 417 (flat); 256 MB 3,404 / 485; 64 MB
# 2,273 / 762 (constant writeback slows every fsync). `vm.*` is not namespaced, so a privileged
# container sets it for the whole VM; `colima restart` resets it, and every `up` sets it again.
# RIG_DIRTY_BACKGROUND_BYTES=0 leaves the VM's default alone (to reproduce the old numbers).
set_vm_writeback() {
  local bytes=${RIG_DIRTY_BACKGROUND_BYTES:-1073741824}
  [ "$bytes" = "0" ] && { echo "vm writeback: left at the VM default (RIG_DIRTY_BACKGROUND_BYTES=0)" >&2; return 0; }
  if "$DOCKER" run --rm --privileged alpine:3.20 sysctl -w "vm.dirty_background_bytes=$bytes" >/dev/null 2>&1; then
    echo "vm writeback: vm.dirty_background_bytes=$bytes" >&2
  else
    echo "WARNING: could not set vm.dirty_background_bytes; p99 will show ~30 s writeback spikes" >&2
  fi
}

# The Docker data disk needs headroom, or the whole fleet fences writes mid-run.
#
# A 1024-tenant tpc-fleet run writes about 22 GiB onto the Docker data disk (each node's primary WAL plus
# three followers' WAL copies, ~270 MB/s fleet-wide, and the shard WALs do not shrink within a run). MinIO's
# data lives on the same disk, so when it fills MinIO answers 507 to the lease-heartbeat PUT, every node logs
# `heartbeat renew failed ... {:s3_put_status, 507}` and then fences writes (~80 s in), and the run reads as
# 12%+ failed txns and ~3.5k txn/s. It looks like a regression and is not one (docs/reviews/tuning-audit-2026-11-11.md,
# "The late rig fault"). Docker image builds silently eat the headroom (the build cache grows by tens of GB):
# Diagnose with `docker system df`; free it by removing stale `fathom-chaos:*` tags/images. `docker builder prune`
# is a last resort: Docker is machine-wide, so it also makes every other project's next build cold.
# This only WARNS; RIG_MIN_FREE_GB=0 silences it (default 30).
check_docker_disk_headroom() {
  local min_gb=${RIG_MIN_FREE_GB:-30} avail_kb
  [ "$min_gb" = "0" ] && return 0
  avail_kb=$("$DOCKER" run --rm alpine:3.20 df -k / 2>/dev/null | awk 'NR==2 {print $4}')
  case "$avail_kb" in ''|*[!0-9]*) return 0 ;; esac
  if [ "$avail_kb" -lt $(( min_gb * 1024 * 1024 )) ]; then
    echo "WARNING: the Docker data disk has $(( avail_kb / 1024 / 1024 )) GiB free; a 1024-tenant run needs about 22 GiB and MinIO starts answering 507" >&2
    echo "  (nodes then fence writes: failed txns, ~3.5k txn/s) when it fills. See \`docker system df\`; remove stale fathom-chaos:* images (\`docker builder prune\` is a last resort: it slows every project's next build). RIG_MIN_FREE_GB=0 silences this." >&2
  fi
}

# EVERY fathom node must be up, or say so loudly.
#
# A node that loses the startup race with MinIO fails CLOSED — `shard storage fence self-test
# unreachable (If-None-Match enforcement)` — and refusing to boot on an unverified fence is correct
# (expert review #16). What is not correct is the rig continuing as if nothing happened: `compose up
# -d --wait` returns non-zero, `cmd_up`'s output is routinely redirected to /dev/null by scenarios
# and by the operator, and `compose ps` scrolls past. The fleet then serves on 4 of 5 nodes and
# every scenario still "runs".
#
# That is not hypothetical. On 2026-08-13 a whole session — smoke, pause-fence, rpo, soak,
# tpc-fleet, rebalance — ran with fathom1 dead and restarted out of band ten minutes later, and two
# rebalance failures were attributed to the code under test before the fleet was even checked. A rig
# that reports a result while a node is missing produces evidence that has to be thrown away.
#
# Retry a FEW times, then FAIL rather than warn: an incomplete fleet invalidates the run, so
# continuing is worse than stopping.
#
# Two attempts is not enough, measured: a node whose object store only just came back needs a beat
# before it can pass the fence self-test, so the first restart can still lose and a second `up`
# by hand then succeeds. A check that needs the operator to run it twice is the same "reports a
# result while the fleet is wrong" failure in a smaller costume. Three attempts with a pause
# between still fails fast on a genuinely broken node (~15 s), which is nothing next to a scenario.
ensure_nodes_up() {
  local n down=() attempt
  for attempt in 1 2 3; do
    down=()
    for n in "${NODES[@]}"; do
      [ "$(compose ps -a --status running --services 2>/dev/null | grep -cx "$n")" = "1" ] || down+=("$n")
    done

    [ ${#down[@]} -eq 0 ] && return 0

    if [ "$attempt" -lt 3 ]; then
      echo "  !! not running after up: ${down[*]} — restart attempt $attempt (likely the MinIO startup race)"
      compose up -d --wait --wait-timeout 120 "${down[@]}" >/dev/null 2>&1 || true
      sleep 3
    fi
  done

  echo "*** FLEET INCOMPLETE: ${down[*]} did not start."
  echo "    Every scenario below would run on a partial fleet and produce results worth nothing."
  echo "    Look for 'fence self-test unreachable' (lost the race with MinIO) in:"
  local d
  for d in "${down[@]}"; do echo "      compose logs --since 5m $d"; done
  return 1
}

# Is the LB port actually OURS? Docker does not fail when the host port is already taken — it
# publishes anyway and the earlier listener keeps winning, so every request through $LB reaches
# the squatter. Cost 2026-08-10: an `mlx_lm server` had held :8080 for six days, `smoke` failed
# every write, the reply was a bare "Not Found", and nginx logged NOTHING — which reads exactly
# like a fathom 404. The tell is the Server header: nginx sets one, squatters generally do not.
#
# A warning, not a failure: the rig is still fine over the compose network, and a scenario that
# refused to run because of an unrelated host process would be worse than one that says why.
check_lb_port() {
  local server
  server=$(curl -s -m 3 -D- -o /dev/null "$LB/" -H "Host: probe.$DOMAIN" 2>/dev/null \
             | tr -d '\r' | grep -i '^server:' | head -1 | cut -d' ' -f2-)

  case "$server" in
    *nginx*) return 0 ;;
  esac

  echo
  echo "WARNING: $LB is not answering as nginx (Server: ${server:-none})."
  echo "  Something else holds host port $LB_PORT, and Docker published over it silently."
  echo "  Every LB-routed scenario will fail with confusing 404s. Find it with:"
  echo "      lsof -nP -iTCP:$LB_PORT -sTCP:LISTEN"
  echo "  Then free the port, or re-run on another one:  LB_PORT=18080 ./chaos.sh up"
}
# Abort every FUSE connection in the VM first. On the LazyFS rig a node whose app is blocked in a
# FUSE request while lazyfs dies can wedge in a half-frozen cgroup that `docker stop` cannot finish
# (Jepsen 2026-10-28: a leftover zombie fathom5 then broke the next run's `up`). Aborting the
# connection fails the blocked request, and the container exits. A no-op on a plain rig.
cmd_down()  {
  colima ssh -- sh -c 'for f in /sys/fs/fuse/connections/*/abort; do echo 1 | sudo tee "$f" >/dev/null; done' >/dev/null 2>&1 || true
  compose down -v --remove-orphans
}
# Prints and exits by default. `-f` follows, which never returns: a script that captured node
# logs with the old always-follow form hung for a day waiting on it (2026-10-11).
cmd_logs()  { compose logs "$@"; }

cmd_owner() {
  local shard=$1 n
  for n in "${NODES[@]}"; do
    if compose exec -T "$n" test -f "/data/shards/$shard.db" 2>/dev/null; then echo "$n"; return 0; fi
  done
  return 1
}

# One toxiproxy per node's S3 path, named `s3-<node>` (see toxiproxy.json) — the same
# convention `partition <node>` uses. Derived from NODES rather than spelled out, so a
# fleet-size change can't leave a node's S3 path un-injected: a scenario would then time
# a "latency" run in which one node was silently still on the loopback floor.
cmd_latency() {
  local p n
  if [ "${1:-}" = "clear" ]; then
    for n in "${NODES[@]}"; do
      p="s3-$n"
      curl -sS -X DELETE "$TOXI/proxies/$p/toxics/lat_down" >/dev/null 2>&1
      curl -sS -X DELETE "$TOXI/proxies/$p/toxics/lat_up" >/dev/null 2>&1
    done
    echo "latency cleared"
  else
    local ms=${1:?usage: latency <ms>|clear}
    for n in "${NODES[@]}"; do
      p="s3-$n"
      curl -sS -X POST "$TOXI/proxies/$p/toxics" -d \
        "{\"name\":\"lat_down\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":$ms}}" >/dev/null
      curl -sS -X POST "$TOXI/proxies/$p/toxics" -d \
        "{\"name\":\"lat_up\",\"type\":\"latency\",\"stream\":\"upstream\",\"attributes\":{\"latency\":$ms}}" >/dev/null
    done
    echo "S3 latency: ${ms}ms each way on all nodes"
  fi
}

# Inject latency on the REPLICATION (follower) links, to model a cross-AZ / cross-region replica
# set. Mirrors cmd_latency but targets the repl-fathomN toxiproxy proxies. Only has an effect when
# the fleet was brought up with REPL_VIA_TOXI=1 (which routes each follower link through toxiproxy —
# see docker-compose.yml); without that, replication goes node->node directly and this is a no-op.
# `<ms>` is added each way, so a quorum ack round-trip gains ~2x that.
cmd_repl_latency() {
  # `repl-latency <ms> [node]` / `repl-latency clear [node]`. With a node the toxic goes on THAT node's
  # follower proxy only (expert review 2026-11-04 #8: one slow follower, the others healthy) and the
  # arm reads the toxics back to prove it landed there and nowhere else; no node = all links, as before.
  local p n targets=("${NODES[@]}") only="" t
  if [ -n "${2:-}" ]; then
    only=$2
    case " ${NODES[*]} " in *" $only "*) ;; *) echo "repl-latency: '$only' is not a rig node (${NODES[*]})" >&2; return 64 ;; esac
    targets=("$only")
  fi
  if [ "${1:-}" = "clear" ]; then
    for n in "${targets[@]}"; do
      p="repl-$n"
      curl -sS -X DELETE "$TOXI/proxies/$p/toxics/lat_down" >/dev/null 2>&1
      curl -sS -X DELETE "$TOXI/proxies/$p/toxics/lat_up" >/dev/null 2>&1
    done
    echo "replication latency cleared${only:+ on $only}"
  else
    local ms=${1:?usage: repl-latency <ms> [node] | repl-latency clear [node]}
    if [ -n "$only" ] && [ "${REPL_VIA_TOXI:-}" != "1" ]; then
      echo "repl-latency $ms $only: REPL_VIA_TOXI=1 is not set in this shell; bring the fleet up with it (REPL_VIA_TOXI=1 ./chaos.sh up) and set it here, or this is inert." >&2
      return 1
    fi
    for n in "${targets[@]}"; do
      p="repl-$n"
      # Replace, not stack: a second POST of the same toxic name is a 409 and would leave the OLD value.
      curl -sS -X DELETE "$TOXI/proxies/$p/toxics/lat_down" >/dev/null 2>&1
      curl -sS -X DELETE "$TOXI/proxies/$p/toxics/lat_up" >/dev/null 2>&1
      curl -sS -X POST "$TOXI/proxies/$p/toxics" -d \
        "{\"name\":\"lat_down\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":$ms}}" >/dev/null
      curl -sS -X POST "$TOXI/proxies/$p/toxics" -d \
        "{\"name\":\"lat_up\",\"type\":\"latency\",\"stream\":\"upstream\",\"attributes\":{\"latency\":$ms}}" >/dev/null
    done
    echo "replication latency: ${ms}ms each way on ${only:-all follower links} (~$((ms * 2))ms added per quorum ack RTT)"
    if [ "${REPL_VIA_TOXI:-}" != "1" ]; then
      echo "  NOTE: bring the fleet up with REPL_VIA_TOXI=1 or replication bypasses toxiproxy and this is inert."
    fi
    if [ -n "$only" ]; then
      # Precondition: the toxic is on the named link, and ONLY there.
      for n in "${NODES[@]}"; do
        t=$(curl -sS "$TOXI/proxies/repl-$n/toxics" 2>/dev/null | jq -r '[.[]? | select(.name=="lat_down" or .name=="lat_up") | .attributes.latency] | join(",")' 2>/dev/null)
        if [ "$n" = "$only" ]; then
          [ "$t" = "$ms,$ms" ] || { echo "FAIL: repl-$n carries latency toxics '${t:-none}', wanted $ms,$ms" >&2; return 1; }
        elif [ -n "$t" ]; then
          echo "FAIL: repl-$n ALSO carries a latency toxic ($t): a previous all-links run was not cleared (./chaos.sh repl-latency clear)" >&2
          return 1
        fi
      done
      echo "  verified: only repl-$only carries the toxic"
    fi
  fi
}

cmd_smoke() {
  local t rc=0
  for t in alpha bravo charlie delta echo1; do
    seed "$t" || { echo "SMOKE FAIL: seed $t"; rc=1; continue; }
    sql "$t" "INSERT INTO kv (tenant, seq) VALUES ('$t', 1)" >/dev/null || { echo "SMOKE FAIL: write $t"; rc=1; continue; }
    local cnt foreign
    cnt=$(sql "$t" "SELECT count(*) FROM kv" | val)
    foreign=$(sql "$t" "SELECT count(*) FROM kv WHERE tenant <> '$t'" | val)
    printf "  %-8s rows=%-4s foreign=%-2s owner=%s\n" "$t" "$cnt" "$foreign" "$(cmd_owner "$t" || echo '?')"
    [ "$foreign" = "0" ] || { echo "SMOKE FAIL: ISOLATION LEAK in $t"; rc=1; }
  done
  [ $rc -eq 0 ] && echo "smoke: OK" || echo "smoke: FAILED"
  return $rc
}

silent_kill() { # network-disconnect first so peers see a hang, not a clean RST
  local node=$1
  "$DOCKER" network disconnect "$(netname)" "$(cname "$node")" 2>/dev/null
  "$DOCKER" kill "$(cname "$node")" >/dev/null
}

revive() {
  local node=$1
  # --alias: without it the revived container has no DNS name on the network, so peers dialling
  # "<node>" get nxdomain and peer recovery hears one answer too few (seen on the 2026-10-13 rig run).
  "$DOCKER" network connect --alias "$node" --ip "$(nodeip "$node")" "$(netname)" "$(cname "$node")" 2>/dev/null
  compose up -d "$node" >/dev/null 2>&1
}

# The rig's SHARD_FLUSH_INTERVAL_MS default is now 300000, matching production (expert review
# 2026-08-20 #33) -- it used to be 5000, 60x tighter, so every replication number this rig produced
# was taken at a setting production never uses. See docs/reviews/a2-flush-interval-2026-08-18.md.
#
# Three scenarios genuinely need a fast flush: they must observe a durability PUT inside their own
# window, and at 300 s they would sit there proving nothing. The interval is baked into the
# containers at boot, so a scenario cannot change it -- CHECK AND NAME IT, the same way cmd_rpo
# checks REPLICATION_ENABLED, rather than silently producing a run that means nothing.
require_fast_flush() {
  local scenario=$1 want=${2:-10000}
  local actual
  actual=$(rpc fathom1 'IO.puts(Application.get_env(:fathom, :shard_flush_interval_ms))' | tr -d '\r\n ')
  case "$actual" in
    ''|*[!0-9]*)
      echo "WARN: could not read :shard_flush_interval_ms from fathom1 (got '$actual'); continuing."
      return 0
      ;;
  esac

  if [ "$actual" -gt "$want" ]; then
    echo "FAIL: this rig's flush interval is ${actual} ms; \`$scenario\` needs <= ${want} ms."
    echo "  It has to observe a durability PUT inside its own window. The rig now defaults to"
    echo "  production's 300000 ms, so ask for a fast flush explicitly when you bring it up:"
    echo "      SHARD_FLUSH_INTERVAL_MS=5000 ./chaos.sh up"
    echo "      ./chaos.sh $scenario"
    return 1
  fi
  echo "  flush interval ${actual} ms (fast enough for $scenario)"
}

cmd_failover() {
  local shard=${1:?usage: failover <shard>}
  require_fast_flush failover || return 1
  seed "$shard"
  sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', 100)" >/dev/null
  echo "waiting one flush interval so the write is durable in S3..."
  sleep 6
  local owner; owner=$(cmd_owner "$shard") || { echo "no owner found"; return 1; }
  local pre; pre=$(sql "$shard" "SELECT count(*) FROM kv" | val)
  echo "shard=$shard owner=$owner rows(pre)=$pre — silent-killing $owner"

  local t0 t1; t0=$(now_ms)
  silent_kill "$owner"
  local tries=0
  until sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', 200)" >/dev/null 2>&1; do
    tries=$((tries + 1))
    [ $tries -gt 600 ] && { echo "FAIL: no recovery after 600 attempts"; revive "$owner"; return 1; }
    sleep 0.1
  done
  t1=$(now_ms)

  local post newowner
  post=$(sql "$shard" "SELECT count(*) FROM kv" | val)
  newowner=$(cmd_owner "$shard" || echo '?')
  echo "RESULT failover: $((t1 - t0)) ms to first acked write on a survivor"
  echo "  new owner=$newowner rows pre=$pre post=$post (seq=100 flushed pre-kill must survive)"
  case $post in
    ''|*[!0-9]*) echo "  *** post-read did not return a count ($post) — investigate" ;;
    *) [ "$post" -ge "$pre" ] || echo "  *** DATA LOSS BEYOND RPO — investigate" ;;
  esac
  grep_promote "$newowner"
  revive "$owner"
}

# takeover-chain <shard>: expert audit 2026-12-01 #6 on real MinIO. The A -> B -> C takeover chain the
# recovery floor must see through: A owns the shard with quorum-acked, UNFLUSHED rows and is silent-killed; B
# steals A's lock (we watch the lock object itself, so we kill B the moment its steal PUT lands, i.e. an unclean
# intermediate takeover: B never releases, never flushes); C then steals B's lock.
#
# What it asserts (each line prints PASS/FAIL, the verdict is the AND):
#   1. B's steal body on MinIO carries `took_from` == [A's owner] (the field survives the real S3 PUT/GET).
#   2. After C's takeover, the lock names C and carries took_from == [B, A] (the chain, bounded).
#   3. C's recovery decision line names BOTH previous owners ("takeover from B,A recovery chose ...").
#   4. every acked row is present on C once it serves (nothing was acked and lost through the chain).
# What it does NOT prove: that the floor would have counted A before the fix, which is a race between three
# nodes' answers; compare a run on the pre-fix image if that matters. Needs REPLICATION_ENABLED=true on `up`
# AND on this command (the revive compose-ups read it). The flush interval stays at the rig's 300 s, so the
# rows are unflushed by construction.
cmd_takeover_chain() {
  local shard=${1:-chain1} rows=${CHAIN_ROWS:-20} lat=${CHAIN_LATENCY_MS:-700}
  if [ "${REPLICATION_ENABLED:-}" != "true" ]; then
    echo "FAIL: REPLICATION_ENABLED is not set on THIS command (and on \`up\`)."; return 1
  fi
  if [ "$(rpc fathom1 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())')" != "true" ]; then
    echo "FAIL: shipping is off on fathom1 (REPLICATION_ENABLED=true ./chaos.sh up)"; return 1
  fi

  local i a b c n pid="" ok=1
  seed "$shard"
  for i in $(seq 1 "$rows"); do
    sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', $i)" >/dev/null ||
      { echo "FAIL: write $i was not acked"; return 1; }
  done
  a=$(cmd_owner "$shard") || { echo "FAIL: no owner found"; return 1; }
  b=$(other_node "$a")
  c=""; for n in "${NODES[@]}"; do [ "$n" != "$a" ] && [ "$n" != "$b" ] && { c=$n; break; }; done
  echo "shard=$shard A=$a B=$b C=$c rows=$rows (acked, unflushed); $lat ms each way on $b's S3 path"

  # The lock object is the observable. mc ships in the minio image; MC_HOST_<alias> avoids `alias set`.
  chain_lock() {
    compose exec -T minio sh -c \
      "MC_CONFIG_DIR=/tmp/.mc MC_HOST_local=http://fathom:fathom-secret@localhost:9000 mc cat local/fathom-shards/$shard.lock" \
      2>/dev/null | tr -d '\r'
  }
  # The DATA object's etag: B's steal-touch (a conditional self-copy) rotates it without moving bytes, so a
  # change from this baseline is the observable for "B's touch has landed" (CHAIN_AFTER_TOUCH=1).
  chain_etag() {
    compose exec -T minio sh -c \
      "MC_CONFIG_DIR=/tmp/.mc MC_HOST_local=http://fathom:fathom-secret@localhost:9000 mc stat --json local/fathom-shards/$shard.db" \
      2>/dev/null | tr -d '\r' | jq -r '.etag // empty' 2>/dev/null
  }
  local etag0; etag0=$(chain_etag)
  local lock0; lock0=$(chain_lock)
  echo "  lock before: $lock0"
  local a_owner; a_owner=$(printf '%s' "$lock0" | jq -r '.owner')
  case "$a_owner" in "$a"#*) ;; *) echo "FAIL: lock owner '$a_owner' is not $a"; return 1 ;; esac

  silent_kill "$a"
  echo "  silent-killed $a"

  # Widen the window between B's steal PUT and B's open finishing, on B's path only.
  curl -sS -X POST "$TOXI/proxies/s3-$b/toxics" -d \
    "{\"name\":\"lat_down\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":$lat}}" >/dev/null
  curl -sS -X POST "$TOXI/proxies/s3-$b/toxics" -d \
    "{\"name\":\"lat_up\",\"type\":\"latency\",\"stream\":\"upstream\",\"attributes\":{\"latency\":$lat}}" >/dev/null

  # Poke B directly until it takes the lock: the first look starts its TTL+margin watch, the steal follows.
  ( while :; do sql_direct "$b" "$shard" "SELECT count(*) FROM kv" >/dev/null 2>&1; sleep 1; done ) &
  pid=$!
  local deadline=$((SECONDS + (TTL_MS + STEAL_MARGIN_MS) / 1000 + 90)) lockb="" ownb
  while (( SECONDS < deadline )); do
    lockb=$(chain_lock)
    ownb=$(printf '%s' "$lockb" | jq -r '.owner' 2>/dev/null)
    case "$ownb" in "$b"#*) break ;; esac
    sleep 0.05
  done
  # CHAIN_AFTER_TOUCH=1: do not kill yet. Wait for B's steal-touch to rotate the data object's etag, which is the
  # Fathom-specified window (after the touch, before B's promote publish). The latency toxic keeps that window
  # several S3 round trips wide.
  local etag_touch=""
  if [ "${CHAIN_AFTER_TOUCH:-}" = 1 ] && [ -n "${ownb:-}" ]; then
    local d2=$((SECONDS + 60)) e
    while (( SECONDS < d2 )); do
      e=$(chain_etag)
      if [ -n "$e" ] && [ "$e" != "$etag0" ]; then etag_touch=$e; break; fi
      sleep 0.05
    done
    lockb=$(chain_lock)
  fi
  case "${ownb:-}" in
    "$b"#*) silent_kill "$b"
       if [ "${CHAIN_AFTER_TOUCH:-}" = 1 ]; then
         echo "  silent-killed $b AFTER its steal-touch (data etag ${etag0:0:8} -> ${etag_touch:0:8})"
       else
         echo "  silent-killed $b right after its steal landed"
       fi ;;
    *) echo "FAIL: $b never took the lock (owner=${ownb:-?})"; kill "$pid" 2>/dev/null
       curl -sS -X DELETE "$TOXI/proxies/s3-$b/toxics/lat_down" >/dev/null 2>&1
       curl -sS -X DELETE "$TOXI/proxies/s3-$b/toxics/lat_up" >/dev/null 2>&1
       revive "$a"; return 1 ;;
  esac
  kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
  # CHAIN_REVIVE_A=1: A comes back (a restarted process) and answers C's recovery ask with "I hold nothing".
  # That nil is the one the floor must NOT count; with A dead (the default) it is `:silent` and cannot matter.
  local a_revived=0
  if [ "${CHAIN_REVIVE_A:-}" = 1 ]; then revive "$a"; a_revived=1; echo "  revived $a before $c's takeover"; fi
  curl -sS -X DELETE "$TOXI/proxies/s3-$b/toxics/lat_down" >/dev/null 2>&1
  curl -sS -X DELETE "$TOXI/proxies/s3-$b/toxics/lat_up" >/dev/null 2>&1
  echo "  B's steal body: $lockb"
  if [ "${CHAIN_AFTER_TOUCH:-}" = 1 ]; then
    sleep 1
    local etag_after; etag_after=$(chain_etag)
    if [ -n "$etag_touch" ] && [ "$etag_after" = "$etag_touch" ]; then
      echo "  PASS 0: B died after its touch (etag rotated) and before any publish (etag unchanged 1 s later)"
    else
      echo "  FAIL 0: window not reached (baseline ${etag0:0:8}, at kill ${etag_touch:0:8}, 1 s later ${etag_after:0:8})"; ok=0
    fi
  fi
  if [ "$(printf '%s' "$lockb" | jq -c '.took_from')" = "[\"$a_owner\"]" ]; then
    echo "  PASS 1: B's steal body carries took_from == [A]"
  else
    echo "  FAIL 1: B's steal body took_from = $(printf '%s' "$lockb" | jq -c '.took_from')"; ok=0
  fi

  # C takes B's dead lock. Under quorum with A and B both dead the open may wait; give it the window, and
  # revive A (a node that merely restarted answers peers again) if it has not opened by then.
  echo "  waiting for $c to take over (TTL + margin, then recovery)..."
  local t0=$SECONDS served="" out revived=0
  while (( SECONDS - t0 < 240 )); do
    out=$(sql_direct "$c" "$shard" "SELECT count(*) FROM kv" 2>/dev/null | val)
    if is_num "$out"; then served=$out; break; fi
    if (( revived == 0 && SECONDS - t0 > 90 )); then
      echo "  $c still not serving after 90 s; reviving $a and $b as answering peers"
      revive "$a"; revive "$b"; revived=1
    fi
    sleep 2
  done
  [ -n "$served" ] || { echo "  FAIL: $c never served"; revive "$a"; revive "$b"; return 1; }
  echo "  $c serves after $((SECONDS - t0)) s (revived peers: $revived), rows=$served"

  local lockc; lockc=$(chain_lock)
  echo "  lock after: $lockc"
  local owc tf; owc=$(printf '%s' "$lockc" | jq -r '.owner'); tf=$(printf '%s' "$lockc" | jq -c '.took_from')
  case "$owc" in "$c"#*) ;; *) echo "  FAIL 2: lock owner is $owc, not $c"; ok=0 ;; esac
  # The body C wrote is its own steal body (heartbeat mode never renews it) or a later renew; either carries the chain.
  b_owner=$(printf '%s' "$lockb" | jq -r '.owner')
  if [ "$tf" = "[\"$b_owner\",\"$a_owner\"]" ]; then
    echo "  PASS 2: lock names $c with took_from == [B, A]"
  else
    echo "  FAIL 2: took_from = $tf (want [$b_owner, $a_owner])"; ok=0
  fi

  local line; line=$(compose logs "$c" 2>/dev/null | grep "takeover from" | tail -1)
  echo "  C decision line: ${line:-<none>}"
  case "$line" in
    *"$a_owner"*"$b_owner"*|*"$b_owner"*"$a_owner"*) echo "  PASS 3: the recovery decision excluded both previous owners" ;;
    *) echo "  FAIL 3: the decision line does not name both A and B"; ok=0 ;;
  esac

  local present; present=$(sql_direct "$c" "$shard" "SELECT count(DISTINCT seq) FROM kv" | val)
  if [ "$present" = "$rows" ]; then
    echo "  PASS 4: all $rows acked rows present on $c"
  else
    echo "  FAIL 4: $present of $rows acked rows present on $c (recoverable elsewhere: $(recoverable_seqs "$shard" | sort -un | wc -l | tr -d ' '))"; ok=0
  fi

  echo "  clock lags in the last $((SECONDS - t0 + 200)) s: $(clock_lags $((SECONDS - t0 + 200)))"
  [ "$a_revived" = 1 ] || [ "$revived" = 1 ] || revive "$a"
  [ "$revived" = 1 ] || revive "$b"
  if [ $ok = 1 ]; then echo "RESULT takeover-chain: PASS"; else echo "RESULT takeover-chain: FAIL"; return 1; fi
}

# takeover-spare <shard>: expert review 2026-12-04 #3 on real MinIO (the arm that discriminates the fix; the
# `takeover-chain` arm only proves the A -> B (dies) -> C wiring). A holds acked, UNFLUSHED rows and is
# silent-killed; B steals, serves, then drops DIRTY (its free-space reading is pinned to 0 so the drop's
# flush refuses `:flush_no_space` and the lock is released as a dirty marker, S3 untouched); A is revived
# (answers peers "I hold nothing"); one non-owner peer D is silent-killed; C then takes B's marker.
#
# Before the fix B's marker carried took_from [A] on, so C's lock had [B, A] and the floor excluded both: with
# 4 recovery peers, Q=2 (`needed` 3) and C's own answer, 3 usable answers (self, D, E) were exactly `needed`, and
# silencing D left 2: the open REFUSED for the under-quorum window (60 s). After the fix a dirty marker carries
# no chain, C's lock has [B], and self + revived A + E meet `needed` with D silent: the open decides at once.
#
# Assertions (each prints PASS/FAIL):
#   0. B's release is a DIRTY marker (released_by == B), i.e. the premise held.
#   1. the marker carries no took_from.            (pre-fix: [A])
#   2. after C's takeover the lock has took_from == [B].   (pre-fix: [B, A])
#   3. C's decision line excludes only B, and C's log has no "definite answers of the" refusal since the takeover.
#   4. C serves within TAKEOVER_SPARE_SERVE_S (default 40 s, below the 60 s window) and every acked row is on C.
# Needs REPLICATION_ENABLED=true on `up` AND here. Flush interval stays 300 s (rows unflushed by construction).
cmd_takeover_spare() {
  local shard=${1:-spare1} rows=${SPARE_ROWS:-20} serve_s=${TAKEOVER_SPARE_SERVE_S:-40}
  if [ "${REPLICATION_ENABLED:-}" != "true" ]; then
    echo "FAIL: REPLICATION_ENABLED is not set on THIS command (and on \`up\`)."; return 1
  fi
  if [ "$(rpc fathom1 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())')" != "true" ]; then
    echo "FAIL: shipping is off on fathom1 (REPLICATION_ENABLED=true ./chaos.sh up)"; return 1
  fi

  local i a b c d e n pid="" ok=1
  seed "$shard"
  for i in $(seq 1 "$rows"); do
    sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', $i)" >/dev/null ||
      { echo "FAIL: write $i was not acked"; return 1; }
  done
  a=$(cmd_owner "$shard") || { echo "FAIL: no owner found"; return 1; }
  b=$(other_node "$a")
  c=""; d=""; e=""
  for n in "${NODES[@]}"; do
    [ "$n" = "$a" ] || [ "$n" = "$b" ] && continue
    if [ -z "$c" ]; then c=$n; elif [ -z "$d" ]; then d=$n; else e=$n; fi
  done
  echo "shard=$shard A=$a B=$b C=$c D=$d (silenced) E=$e rows=$rows (acked, unflushed)"

  spare_lock() {
    compose exec -T minio sh -c \
      "MC_CONFIG_DIR=/tmp/.mc MC_HOST_local=http://fathom:fathom-secret@localhost:9000 mc cat local/fathom-shards/$shard.lock" \
      2>/dev/null | tr -d '\r'
  }
  local lock0 a_owner
  lock0=$(spare_lock); a_owner=$(printf '%s' "$lock0" | jq -r '.owner')
  case "$a_owner" in "$a"#*) ;; *) echo "FAIL: lock owner '$a_owner' is not $a"; return 1 ;; esac

  silent_kill "$a"
  echo "  silent-killed $a"

  # B takes A's dead lock (the first look starts its TTL+margin watch) and opens, recovering A's tail. The poke
  # is a WRITE (a no-op UPDATE) and keeps running: the first run of this arm found that a read-only poke let
  # B's coordinator idle out 1.4 s after its open and release CLEAN (the lock deleted, no chain), and that a
  # coordinator that wrote nothing since its open is clean at its drop whatever else is true.
  ( while :; do sql_direct "$b" "$shard" "UPDATE kv SET tenant = tenant WHERE seq = 1" >/dev/null 2>&1; sleep 1; done ) &
  pid=$!
  local deadline=$((SECONDS + (TTL_MS + STEAL_MARGIN_MS) / 1000 + 120)) lockb="" ownb served_b=""
  while (( SECONDS < deadline )); do
    lockb=$(spare_lock); ownb=$(printf '%s' "$lockb" | jq -r '.owner' 2>/dev/null)
    case "$ownb" in "$b"#*)
      served_b=$(sql_direct "$b" "$shard" "SELECT count(*) FROM kv" 2>/dev/null | val)
      is_num "$served_b" && break ;;
    esac
    sleep 1
  done
  if ! is_num "$served_b"; then
    kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
    echo "FAIL: $b never served (owner=${ownb:-?})"; revive "$a"; return 1
  fi
  echo "  $b took the lock and serves rows=$served_b"

  # B's drop must fail its flush and release DIRTY, with S3 still answering the small lock requests. Neither a
  # free-space pin (the drop's checkpoint route calls Storage.flush without the preflight) nor a bandwidth cap on
  # the 20-row shard works: its stored object is 390 bytes (a zstd-compressed 12 KB db), which a 2 KB/s cap
  # uploads in under a second (runs 1-5 of this arm). So B first takes one write of ~500 KB of incompressible
  # text (seq 1001, informational: acked on B, not required to survive an excluded owner), which also makes it
  # unambiguously dirty; then B's S3 upstream is throttled to ${SPARE_BW_KBPS:-2} KB/s, the data PUT outlives the
  # drop-flush budget (min(30 s, shutdown/3)), and the drop keeps the local copy and releases a marker
  # (:drop_flush_timeout) while the ~0.5 KB lock requests still complete.
  local wrote w2=$((SECONDS + 30))
  while (( SECONDS < w2 )); do
    wrote=$(sql_direct "$b" "$shard" "INSERT INTO kv (tenant, seq) VALUES (hex(randomblob(250000)), 1001)" 2>/dev/null | jq -r '.results[0].type // empty' 2>/dev/null)
    [ "$wrote" = "ok" ] && break
    sleep 0.5
  done
  echo "  big write on $b: ${wrote:-not acked}"
  kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
  curl -sS -X POST "$TOXI/proxies/s3-$b/toxics" -d \
    "{\"name\":\"spare_bw\",\"type\":\"bandwidth\",\"stream\":\"upstream\",\"attributes\":{\"rate\":${SPARE_BW_KBPS:-2}}}" >/dev/null
  echo "  $b's S3 upstream throttled to ${SPARE_BW_KBPS:-2} KB/s; draining $shard"
  echo "  drain: $(rpc "$b" "IO.inspect(Fathom.Shards.drain(\"$shard\", 60000))")"
  local marker="" mdl=$((SECONDS + 60)) rb
  while (( SECONDS < mdl )); do
    marker=$(spare_lock); rb=$(printf '%s' "$marker" | jq -r '.released_by // empty' 2>/dev/null)
    [ -n "$rb" ] && break
    sleep 1
  done
  curl -sS -X DELETE "$TOXI/proxies/s3-$b/toxics/spare_bw" >/dev/null 2>&1
  echo "  marker: $marker"
  local b_owner; b_owner=$(printf '%s' "$lockb" | jq -r '.owner')
  if [ "$rb" = "$b_owner" ] && [ "$(printf '%s' "$marker" | jq -r '.dirty // false')" = "true" ]; then
    echo "  PASS 0: $b released a DIRTY marker (released_by == B)"
  else
    echo "  FAIL 0: no dirty marker from $b (released_by=${rb:-none}); the premise did not hold"; ok=0
  fi
  if [ "$(printf '%s' "$marker" | jq -c '.took_from // null')" = "null" ]; then
    echo "  PASS 1: the dirty marker carries no took_from"
  else
    echo "  FAIL 1: the dirty marker carries took_from = $(printf '%s' "$marker" | jq -c '.took_from')"; ok=0
  fi

  # A comes back and answers "I hold nothing"; D goes silent. Wait for A to answer rpc before C asks.
  revive "$a"
  local w=$((SECONDS + 90))
  while (( SECONDS < w )); do
    [ "$(rpc "$a" 'IO.puts(:up)')" = "up" ] && break
    sleep 2
  done
  silent_kill "$d"
  echo "  revived $a; silent-killed $d; $c takes the marker"

  local t0=$SECONDS served=""
  while (( SECONDS - t0 < 200 )); do
    out=$(sql_direct "$c" "$shard" "SELECT count(*) FROM kv" 2>/dev/null | val)
    if is_num "$out"; then served=$out; break; fi
    sleep 1
  done
  local took=$((SECONDS - t0))
  [ -n "$served" ] || { echo "  FAIL: $c never served"; revive "$d"; return 1; }
  echo "  $c serves after ${took} s, rows=$served"

  local lockc tf line refused
  lockc=$(spare_lock); tf=$(printf '%s' "$lockc" | jq -c '.took_from // null')
  echo "  lock after: $lockc"
  if [ "$tf" = "[\"$b_owner\"]" ]; then
    echo "  PASS 2: $c's lock has took_from == [B]"
  else
    echo "  FAIL 2: took_from = $tf (want [$b_owner])"; ok=0
  fi
  line=$(compose logs --since "$((took + 30))s" "$c" 2>/dev/null | grep "takeover from" | tail -1)
  refused=$(compose logs --since "$((took + 30))s" "$c" 2>/dev/null | grep -c "definite answers of the" || true)
  echo "  C decision line: ${line:-<none>}"
  echo "  under-quorum refusals on $c since the takeover: $refused"
  case "$line" in
    *"takeover from $b_owner recovery"*) [ "${refused:-0}" = 0 ] && echo "  PASS 3: only B excluded, no under-quorum refusal" ||
        { echo "  FAIL 3: C was refused $refused time(s) although only B was excluded"; ok=0; } ;;
    *) echo "  FAIL 3: the decision line does not name only B"; ok=0 ;;
  esac
  local present
  present=$(sql_direct "$c" "$shard" "SELECT count(DISTINCT seq) FROM kv WHERE seq <= $rows" | val)
  echo "  B's own big write (seq 1001) on $c: $(sql_direct "$c" "$shard" "SELECT count(*) FROM kv WHERE seq = 1001" | val) (informational)"
  if [ "$present" = "$rows" ] && (( took <= serve_s )); then
    echo "  PASS 4: $c served in ${took} s (<= ${serve_s} s) with all $rows acked rows"
  else
    echo "  FAIL 4: served in ${took} s (limit ${serve_s} s), $present of $rows rows present"; ok=0
  fi
  echo "  clock lags in the last $((took + 400)) s: $(clock_lags $((took + 400)))"
  revive "$d"
  if [ $ok = 1 ]; then echo "RESULT takeover-spare: PASS"; else echo "RESULT takeover-spare: FAIL"; return 1; fi
}

grep_promote() { # did the survivor promote a replica on open?
  compose logs --since 2m "$1" 2>/dev/null |
    grep -Ei "promote" | tail -3 | sed 's/^/  log: /'
}

cmd_pause_fence() {
  local shard=${1:?usage: pause-fence <shard>}
  seed "$shard"
  # The schema must be DURABLE in S3 before the freeze, or the survivor steals a
  # working lease but pulls an empty shard (the flush interval hasn't elapsed) and
  # its write fails on a missing table — a false "couldn't steal".
  echo "waiting one flush interval so $shard's schema is durable in S3..."
  sleep 6
  local owner; owner=$(cmd_owner "$shard") || { echo "no owner"; return 1; }
  # pick a survivor for the forced steal
  local survivor; for survivor in "${NODES[@]}"; do [ "$survivor" != "$owner" ] && break; done

  # a dirty, unflushed write right before the freeze — the zombie's flush payload.
  # seq=300 is NOT in S3 (frozen before the next flush); losing it is within RPO.
  # The invariant is that the zombie must not RESURRECT it over the survivor's write.
  # PAUSE_FENCE_CLEAN=1 (audit 2026-11-22 #7): no dirty write, so the zombie's unpause-time idle stop takes
  # the CLEAN drop (`release_clean`, no fence) instead of the dirty one (`keeping_claim`). The schema is
  # already durable (the wait above), the pause is longer than SHARD_IDLE_MS, and the rig runs with
  # :allow_weak_conditional_delete (MinIO ignores If-Match on DELETE), so this is the arm in which a
  # superseded coordinator's release could delete the SURVIVOR's lock. The verdict is at the end.
  if [ -z "${PAUSE_FENCE_CLEAN:-}" ]; then
    sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', 300)" >/dev/null
    echo "owner=$owner survivor=$survivor — pausing owner with a dirty (unflushed) write"
  else
    echo "owner=$owner survivor=$survivor — pausing owner CLEAN (no unflushed write)"
  fi
  "$DOCKER" pause "$(cname "$owner")" >/dev/null
  local wait_s=$(( (TTL_MS + STEAL_MARGIN_MS) / 1000 + 6 ))  # + cushion past the steal threshold
  echo "frozen; waiting ${wait_s}s (past TTL ${TTL_MS}ms + steal margin ${STEAL_MARGIN_MS}ms)..."
  sleep "$wait_s"

  echo "forcing the steal: writing to $shard directly on $survivor (LB passive health can't see a frozen node — that hang is the documented OSS-nginx limitation)"
  if await_steal "$survivor" "$shard" && sql_direct "$survivor" "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', 400)" >/dev/null; then
    echo "  steal OK: $survivor serves $shard"
  else
    echo "  FAIL: survivor could not steal"; "$DOCKER" unpause "$(cname "$owner")"; return 1
  fi

  echo "unpausing the zombie; its next flush must self-fence, not overwrite"
  "$DOCKER" unpause "$(cname "$owner")" >/dev/null
  sleep 8   # > flush interval: let the zombie attempt its fenced flush
  echo "zombie ($owner) fence log (self-fence = heartbeat lapse + flush refused):"
  compose logs --since 2m "$owner" 2>/dev/null |
    grep -Ei "lapse|unconfirmed|ownership|flush skipped|fenc|supersed|quarantin|stale|epoch" |
    tail -6 | sed 's/^/  /'
  local live; live=$(sql_direct "$survivor" "$shard" "SELECT count(*) FROM kv WHERE seq = 400" | val)
  local zombie; zombie=$(sql_direct "$survivor" "$shard" "SELECT count(*) FROM kv WHERE seq = 300" | val)
  # THE VERDICT IS CONFIGURATION-DEPENDENT, and it has to be, because seq=300 means two different
  # things depending on whether A2 was carrying it.
  #
  # The non-negotiable in BOTH modes is seq=400: the survivor's post-steal write. Losing that is
  # split-brain — it means the zombie's flush landed on top of the new owner.
  #
  # seq=300 is the zombie's dirty, never-flushed write:
  #
  #   promote OFF  it existed ONLY on the frozen node's local disk. Losing it is correct and within
  #                RPO; RESURRECTING it means the zombie's flush won, so it must be 0.
  #   promote ON   it was acked to the client AND replicated to a quorum before the freeze, so A2's
  #                contract says it must SURVIVE. Recovering it is the feature working, not a fault.
  #
  # Asserting 0 in both modes is what made a correct run report SPLIT-BRAIN on 2026-08-12, which is
  # worse than no check at all. So in promote mode the question becomes WHERE it came from: a
  # promotion on the survivor (correct), or the zombie's flush (split-brain). The self-fence log
  # line settles it, and is required rather than assumed.
  if [ -n "${PAUSE_FENCE_CLEAN:-}" ]; then
    # The zombie's release path, from its own lock-trace lines after the steal, and what the survivor
    # saw next: a deleted lock shows up as the survivor's next open being a fresh_create/recreated.
    local zl; zl=$(compose logs --since 3m "$owner" 2>/dev/null | grep "shard $shard: lock-trace" | sed 's/^[^|]*| *//')
    local by_read bare surv_after
    by_read=$(printf '%s\n' "$zl" | grep -c "release_delete_by_read" || true)
    bare=$(printf '%s\n' "$zl" | grep -c "lock-trace release_delete " || true)
    surv_after=$(compose logs --since 3m "$survivor" 2>/dev/null | grep "shard $shard: lock-trace" | grep -cE "fresh_create|recreated" || true)
    echo "RESULT pause-fence (CLEAN zombie):"
    echo "  survivor's post-steal write (seq=400) present = $live   (MUST be 1)"
    echo "  zombie release_delete_by_read lines           = $by_read"
    echo "  zombie bare release_delete (fast path) lines  = $bare   (MUST be 0 on the weak-delete rig)"
    echo "  survivor fresh_create/recreated lines         = $surv_after   (MUST be 0: its lock was not deleted)"
    printf '%s\n' "$zl" | tail -6 | cut -c1-200 | sed 's/^/  trace: /'
    if [ "$live" = "1" ] && [ "$bare" = "0" ] && [ "$surv_after" = "0" ]; then
      echo "  PASS: the superseded coordinator's clean release did not touch the live owner's lock"
      return 0
    fi
    echo "  *** the zombie's release reached the survivor's lock"
    return 1
  fi
  echo "RESULT pause-fence:"
  echo "  survivor's post-steal write (seq=400) present = $live   (MUST be 1)"

  # ASK THE NODE, never the invoking shell. `REPLICATION_PROMOTE_ON_OPEN` is read at boot, so the
  # running fleet's setting is whatever `up` was given — setting it on THIS command changes nothing
  # about behaviour and only misleads the verdict. That is exactly how the first version of this
  # check reported SPLIT-BRAIN on a healthy fleet: the shell said off, the nodes were on, and the
  # promotion it then called a fault was the feature. Same lesson `cmd_rpo` records for
  # REPLICATION_ENABLED.
  local promote_on
  # Two things decide whether A2 was carrying seq=300, and BOTH are read from the node:
  #   * the promote gate, which defaults to ON when the app env is unset
  #     (`PromoteOnOpen.promote_on_open?/0`, `Fleet`) — `get_env(...) == true` without that default
  #     reported "false" on a default-on fleet and turned a correct promotion (the survivor
  #     recovering the quorum-acked seq=300) into a false SPLIT-BRAIN verdict (2026-11-07);
  #   * replication itself (`Fleet.replicating?/0`): with replication OFF there is no replica, a
  #     promotion cannot happen, and the promote default being on is meaningless — that fleet must
  #     take the strict branch below (seq=300 must be 0), or the control arm could not detect a
  #     zombie overwrite.
  promote_on=$(rpc "$survivor" \
    'IO.puts(to_string(Fathom.Shard.Replication.Fleet.replicating?() and Application.get_env(:fathom, :replication_promote_on_open, true) == true))' |
    tr -d '[:space:]')
  echo "  (promote-on-open on $survivor: ${promote_on:-unknown})"

  if [ "$promote_on" = "true" ]; then
    local fenced recovered
    fenced=$(compose logs --since 3m "$owner" 2>/dev/null |
      grep -ci "shard $shard: ownership unconfirmed before flush" || true)
    # seq=300 is only legitimate here if the SURVIVOR recovered it (a promotion of its replica, or a
    # recovery that chose :local / a peer pull). The zombie's own self-fence line proves it did not
    # flush; this proves where the row came from. Without it a row that is present but unexplained
    # would pass as "recovered".
    recovered=$(compose logs --since 3m "$survivor" 2>/dev/null |
      grep -Eci "shard $shard: (PROMOTED a local replica|takeover .*recovery chose (:local|:pull|\{:pull))" || true)
    echo "  zombie's quorum-acked write (seq=300) recovered = $zombie   (SHOULD be 1 — A2 replicated it)"
    echo "  zombie self-fenced instead of flushing          = $fenced   (MUST be >=1)"
    echo "  survivor's own recovery/promotion of $shard      = $recovered   (MUST be >=1 when seq=300 is present)"

    if [ "$live" = "1" ] && [ "$fenced" -ge 1 ] && { [ "$zombie" != "1" ] || [ "$recovered" -ge 1 ]; }; then
      if [ "$zombie" = "1" ]; then
        echo "  PASS: the fence held AND A2 recovered the acked write the fence discarded"
      else
        echo "  PASS (fence held), but seq=300 was LOST — it was acked and quorum-replicated, so"
        echo "        promote-on-open did not recover it. Check for 'PROMOTED a local replica'."
      fi
    else
      echo "  *** SPLIT-BRAIN — the zombie overwrote the survivor"
      return 1
    fi
  else
    echo "  zombie's dirty write (seq=300) resurrected     = $zombie   (MUST be 0 — self-fence held)"
    if [ "$live" = "1" ] && [ "$zombie" = "0" ]; then
      echo "  PASS: single-writer held across the zombie's flush"
    else
      echo "  *** SPLIT-BRAIN — the zombie overwrote the survivor"
      return 1
    fi
  fi
}

cmd_partition() {
  local node=${1:?usage: partition <node> [secs]} secs=${2:-25}
  local proxy="s3-${node}"
  echo "cutting $node off S3 for ${secs}s (toxiproxy $proxy disabled)"
  curl -sS -X POST "$TOXI/proxies/$proxy" -d '{"enabled": false}' >/dev/null
  sleep "$secs"
  echo "$node lapse/fence log during the partition:"
  compose logs --since "${secs}s" "$node" 2>/dev/null |
    grep -Ei "heartbeat|lapse|unconfirmed|ownership|flush skipped|fenc|error" | tail -10 | sed 's/^/  /'
  curl -sS -X POST "$TOXI/proxies/$proxy" -d '{"enabled": true}' >/dev/null
  echo "restored; node should resume renewing (watch: ./chaos.sh logs -f $node)"
}

# partition-fence <shard> [secs] (audit 2026-11-22 #6): cut the OWNER off S3 while a write loop hits the shard
# DIRECTLY on that node, then read the three instants the write breaker is judged by:
#   lapse   `heartbeat lapsed` (the heartbeat deadline: last good renew + TTL)
#   fence   `fencing writes` for THIS shard (the breaker armed)
#   refused the first loop write that failed after the cut
# Expected: fence ~= lapse + steal_margin (the instant a peer may steal), and the first refused write at or
# after it. Before #6 the fence landed a full `margin` (ttl/3) later. lapse and fence are both on the node's
# clock, so their gap is exact; the loop runs on the host clock, mapped onto the node's by one `date` read
# (+-1 s). Also counts `clock lags the store` on every node: a colima clock step invalidates the run.
cmd_partition_fence() {
  local shard=${1:?usage: partition-fence <shard> [secs]} secs=${2:-45}
  seed "$shard"
  echo "waiting one flush interval so $shard is durable..."; sleep 6
  local owner; owner=$(cmd_owner "$shard") || { echo "no owner"; return 1; }
  local loop=/tmp/pf-loop.$$; : > "$loop"
  local off_s; off_s=$(( $("$DOCKER" exec "$(cname "$owner")" date -u +%s) - $(date -u +%s) ))
  (
    local i=0 now rc
    while [ ! -f "$loop.stop" ]; do
      i=$((i+1)); now=$(python3 -c 'import time;print(int(time.time()*1000))')
      if sql_direct "$owner" "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', $i)" >/dev/null 2>&1; then rc=ok; else rc=FAIL; fi
      echo "$now $rc" >> "$loop"; sleep 0.4
    done
  ) &
  local looppid=$!
  sleep 4
  local t0; t0=$(python3 -c 'import time;print(int(time.time()*1000))')
  echo "owner=$owner: cutting S3 for ${secs}s with a write loop running"
  curl -sS -X POST "$TOXI/proxies/s3-${owner}" -d '{"enabled": false}' >/dev/null
  sleep "$secs"
  curl -sS -X POST "$TOXI/proxies/s3-${owner}" -d '{"enabled": true}' >/dev/null
  touch "$loop.stop"; wait "$looppid" 2>/dev/null
  local logs; logs=$(compose logs --no-log-prefix --since $((secs + 15))s "$owner" 2>/dev/null)
  local clock=0 n
  for n in "${NODES[@]}"; do
    clock=$(( clock + $(compose logs --since $((secs + 40))s "$n" 2>/dev/null | grep -c "clock lags the store" || true) ))
  done
  T0=$t0 OFF=$off_s LOOP=$loop SHARD=$shard CLOCK=$clock STEAL=$STEAL_MARGIN_MS TTL=$TTL_MS python3 - "$logs" <<'PY'
import os,re,sys
logs=sys.argv[1].splitlines()
def tod(line):
    m=re.match(r'(\d\d):(\d\d):(\d\d)\.(\d{3})',line.strip())
    return None if not m else ((int(m[1])*60+int(m[2]))*60+int(m[3]))*1000+int(m[4])
lapse=next((tod(l) for l in logs if 'heartbeat lapsed' in l),None)
fence=next((tod(l) for l in logs if 'fencing writes' in l and 'shard '+os.environ['SHARD']+':' in l),None)
off=int(os.environ['OFF'])*1000; t0=int(os.environ['T0'])
def vm_tod(host_ms): return ((host_ms+off)%86400000)
rows=[l.split() for l in open(os.environ['LOOP']) if l.strip()]
after=[(int(t),r) for t,r in rows if int(t)>=t0]
refused=next((vm_tod(t) for t,r in after if r=='FAIL'),None)
okafter=[vm_tod(t) for t,r in after if r=='ok']
print('RESULT partition-fence:')
print('  heartbeat lapsed (deadline)  = %s'%lapse)
print('  fencing writes (breaker)     = %s'%fence)
steal=int(os.environ['STEAL'])
good=True
if lapse is None or fence is None:
    print('  *** no lapse/fence line for the shard: the coordinator did not stay up through the cut'); good=False
else:
    gap=fence-lapse
    print('  fence - lapse                = %d ms   (expect ~%d: steal_margin; pre-#6 ~%d more)'%(gap,steal,int(os.environ['TTL'])//3))
    if abs(gap-steal)>1500: good=False
if refused is not None and fence is not None:
    print('  first refused write - fence  = %d ms   (expect >= ~0, within ~1 s of the +-1 s clock map)'%(refused-fence))
    last_ok_after_fence=[t for t in okafter if t>fence+1500]
    print('  writes ACCEPTED >1.5 s after the fence = %d   (MUST be 0)'%len(last_ok_after_fence))
    if last_ok_after_fence: good=False
else:
    print('  no refused write observed'); good=False
print('  "clock lags the store" lines across all nodes = %s   (MUST be 0: a clock step invalidates the run)'%os.environ['CLOCK'])
if os.environ['CLOCK']!='0': good=False
print('  PASS' if good else '  *** FAIL')
sys.exit(0 if good else 1)
PY
  local rc=$?; rm -f "$loop" "$loop.stop"; return $rc
}

cmd_soak() {
  local secs=${1:-120} tenants=(t1 t2 t3 t4 t5 t6) t
  require_fast_flush soak || return 1
  # `soak` revives each node it kills with `compose up -d <node>`, and compose reads
  # REPLICATION_ENABLED / SHARD_FLUSH_INTERVAL_MS from the environment of THIS invocation. Run it
  # without the variables `up` was given and every revived node comes back with shipping OFF: the
  # run then reports acked rows living only in `.forked.*` copies — a harness artifact, not an A2
  # RPO miss (2026-11-07: 3 such rows on a fleet that had been brought up replicating, 0 in three
  # runs with the variables on the soak command). Refuse the mismatch instead of measuring it.
  local want_repl=${REPLICATION_ENABLED:-false} have_repl
  have_repl=$(rpc fathom1 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())' | tr -d '[:space:]')
  if [ -n "$have_repl" ] && [ "$have_repl" != "$want_repl" ]; then
    echo "FAIL: the fleet is replicating=$have_repl but this command has REPLICATION_ENABLED=$want_repl."
    echo "  Revived nodes would come back with replication $want_repl. Re-run with the same variables as \`up\`:"
    echo "      REPLICATION_ENABLED=$have_repl SHARD_FLUSH_INTERVAL_MS=<same as up> ./chaos.sh soak"
    return 1
  fi
  # The flush half of the same trap: a revived node takes SHARD_FLUSH_INTERVAL_MS from THIS shell
  # (compose default 300000), and `require_fast_flush` above only reads the live fleet, so it would
  # pass while the revived nodes quietly change the RPO window being measured.
  local want_flush=${SHARD_FLUSH_INTERVAL_MS:-300000} have_flush
  have_flush=$(rpc fathom1 'IO.puts(Application.get_env(:fathom, :shard_flush_interval_ms))' | tr -d '[:space:]')
  case "$have_flush" in
    ''|*[!0-9]*) ;;
    *)
      if [ "$have_flush" != "$want_flush" ]; then
        echo "FAIL: the fleet's flush interval is ${have_flush} ms but this command has SHARD_FLUSH_INTERVAL_MS=${want_flush} ms."
        echo "  Revived nodes would come back at ${want_flush} ms. Re-run with the same value as \`up\`:"
        echo "      REPLICATION_ENABLED=$have_repl SHARD_FLUSH_INTERVAL_MS=$have_flush ./chaos.sh soak"
        return 1
      fi
      ;;
  esac
  local ack_dir; ack_dir=$(mktemp -d)
  echo "soak: ${secs}s of writes across ${#tenants[@]} tenants with node churn (acks in $ack_dir)"
  # seed/1 truncates, so acked (this run) and stored are directly comparable. See seed/1.
  for t in "${tenants[@]}"; do seed "$t"; : > "$ack_dir/$t"; done

  local stop_at=$(( $(now_ms) / 1000 + secs )) seq=0 churn_at=$(( $(now_ms) / 1000 + 20 ))
  while [ "$(( $(now_ms) / 1000 ))" -lt "$stop_at" ]; do
    seq=$((seq + 1))
    t=${tenants[$(( seq % ${#tenants[@]} ))]}
    if sql "$t" "INSERT INTO kv (tenant, seq) VALUES ('$t', $seq)" >/dev/null 2>&1; then
      echo "$seq" >> "$ack_dir/$t"
    fi
    if [ "$(( $(now_ms) / 1000 ))" -ge "$churn_at" ]; then
      local victim=${NODES[$((RANDOM % ${#NODES[@]}))]}
      echo "  churn: killing $victim (t=$seq)"
      "$DOCKER" kill "$(cname "$victim")" >/dev/null 2>&1
      ( sleep 8; compose up -d "$victim" >/dev/null 2>&1 ) &
      churn_at=$(( $(now_ms) / 1000 + 25 ))
    fi
  done
  wait
  echo "soak load done; letting flushes settle..."
  sleep 10

  # Wait for every tenant to be readable through the LB before the verdict. The last churn kill
  # can land seconds before the end, and a failover takes up to the lease TTL, so a tenant read
  # too early is UNREADABLE — and its live rows then count nowhere. On 2026-10-12 that printed
  # DESTROYED=1 for a tenant that served all 319/319 acked rows once the failover finished.
  local settle_deadline=$(( $(now_ms) / 1000 + ${SOAK_SETTLE_S:-90} )) pending
  while :; do
    pending=()
    for t in "${tenants[@]}"; do
      is_num "$(sql "$t" "SELECT count(*) FROM kv" | val)" || pending+=("$t")
    done
    [ ${#pending[@]} -eq 0 ] && break
    if [ "$(( $(now_ms) / 1000 ))" -ge "$settle_deadline" ]; then
      echo "  still unreadable after ${SOAK_SETTLE_S:-90}s: ${pending[*]}"
      break
    fi
    sleep 3
  done

  local total_acked=0 total_stored=0 leaks=0 unreadable=0 total_recovered=0 unverified=0 total_live_acked=0
  for t in "${tenants[@]}"; do
    local acked stored foreign recovered
    # `val` emits the literal string "null" when the response carries no row — which happens
    # here whenever a tenant's shard is mid-failover at verdict time (the churn loop kills a
    # node 8s before it restarts it, and the last kill can land right before this readback).
    # `$(( x + null ))` then treats `null` as a variable NAME, so `set -u` killed the whole
    # summary before it printed the verdict — the isolation check the soak actually asserts.
    # Retry once, then report the tenant as UNREADABLE rather than silently counting it as 0:
    # "could not read t6" is a result, not a zero.
    stored=$(sql "$t" "SELECT count(*) FROM kv WHERE seq > 0" | val)
    is_num "$stored" || { sleep 5; stored=$(sql "$t" "SELECT count(*) FROM kv WHERE seq > 0" | val); }
    foreign=$(sql "$t" "SELECT count(*) FROM kv WHERE tenant <> '$t'" | val)

    # RECOVERABLE, not lost: seqs present in the live shard OR anywhere recoverable_seqs looks.
    # A tenant unreadable live still counts those rows, which is the whole point — t6 in the
    # first 2026-08-03 run was unreadable with all 68 of its acks sitting in quarantine.
    #
    # SET intersection, not a count difference. The first version subtracted cardinalities and
    # went NEGATIVE (`DESTROYED=-8`), because a shard can hold rows that were never acked: the
    # write committed server-side and the ACK was lost when churn killed the node mid-response.
    # That is a normal distributed outcome, not a surplus — so "destroyed" has to mean
    # "acked seqs present NOWHERE", which only a set difference answers.
    local all_seqs acks_sorted live_seqs live_acked
    all_seqs=$(mktemp); acks_sorted=$(mktemp); live_seqs=$(mktemp)
    sql "$t" "SELECT seq FROM kv" | vals | grep -E '^[0-9]+$' | sort -u > "$live_seqs"
    { cat "$live_seqs"; recoverable_seqs "$t"; } | grep -E '^[0-9]+$' | sort -u > "$all_seqs"
    sort -u "$ack_dir/$t" > "$acks_sorted"
    acked=$(wc -l < "$acks_sorted" | tr -d ' ')
    recovered=$(comm -12 "$acks_sorted" "$all_seqs" | wc -l | tr -d ' ')
    # Acked rows the LIVE shard serves. Not `stored`, which also counts committed rows whose ack was
    # lost to a kill, so `acked - stored` went negative (-8 on 2026-10-12).
    live_acked=$(comm -12 "$acks_sorted" "$live_seqs" | wc -l | tr -d ' ')
    rm -f "$all_seqs" "$acks_sorted" "$live_seqs"

    if is_num "$stored" && is_num "$foreign"; then
      total_acked=$((total_acked + acked)); total_recovered=$((total_recovered + recovered))
      total_stored=$((total_stored + stored)); total_live_acked=$((total_live_acked + live_acked))
      [ "$foreign" != "0" ] && { leaks=$((leaks + 1)); echo "  *** ISOLATION LEAK in $t: $foreign foreign rows"; }
      printf "  %-4s acked=%-6s stored=%-6s recoverable=%-6s destroyed=%-4s foreign=%s\n" \
        "$t" "$acked" "$stored" "$recovered" "$((acked - recovered))" "$foreign"
    else
      # Its live rows could not be read, so its gap is UNVERIFIED, not destroyed: it stays out of
      # the totals and the run is inconclusive rather than a false DESTROYED.
      unreadable=$((unreadable + 1)); unverified=$((unverified + acked - recovered))
      printf "  %-4s acked=%-6s stored=%-6s recoverable=%-6s unverified=%-4s foreign=%-6s  *** UNREADABLE live\n" \
        "$t" "$acked" "${stored:-?}" "$recovered" "$((acked - recovered))" "${foreign:-?}"
    fi
  done

  # DESTROYED is the number that matters, and it is NOT `acked - stored`.
  #
  # The old headline was `lost=acked-stored`, counting only the LIVE shard — so it reported every
  # quarantined row as lost. The 2026-08-03 run printed `lost=498` and looked like a serious
  # regression; reconciling the acks against the `.forked.*` copies showed all 1349 acked rows
  # present, 0 destroyed. The system was doing exactly what single-writer promises and the metric
  # was lying about it, in the alarming direction (#24 was the same lesson pointing the other way:
  # a metric that reads healthy while data is gone).
  #
  # `stored` is kept because the gap IS the operator's recovery workload — rows that need a
  # `.forked.*` merge rather than being served — but it is no longer the pass/fail number.
  local destroyed=$((total_acked - total_recovered))
  echo "RESULT soak: acked=$total_acked stored=$total_stored recoverable=$total_recovered DESTROYED=$destroyed (MUST be 0), leaks=$leaks (MUST be 0), unreadable=$unreadable"
  echo "  needs-operator-recovery: $((total_recovered - total_live_acked)) acked row(s) live only in .forked.* quarantine copies (RPO: committed-but-unflushed at a kill)"
  if [ "$unreadable" -gt 0 ]; then
    echo "  INCONCLUSIVE: $unreadable tenant(s) unreadable live after the settle wait; their $unverified"
    echo "  unmatched ack(s) are unverified, not counted as destroyed. Re-run, or raise SOAK_SETTLE_S."
  fi
  [ $leaks -eq 0 ] && [ $destroyed -eq 0 ] && [ "$unreadable" -eq 0 ]
}

# -- replication: A2 quorum replication, multi-node for the first time ---------
# Two halves, and the FIRST one is the point.
#
# Until 2026-08-10 `Replication.Follower` — the listener that accepts frames — was started only by
# the test suite, never by the application. So `REPLICATION_ENABLED` on a real node shipped every
# commit into a closed port and 503'd every tenant write. The rig had no replication env at all, so
# nothing here could have caught it, despite fathom4/fathom5 having been added specifically to hold
# a full replica set.
#
# AGENTS.md's rig rule is to assert the fix's OWN observable before trusting anything else, so
# `listeners` runs first and independently: if the listeners are not up, no later number means
# anything. It needs no shipping, so it is also the check that the documented rollout order
# (listen fleet-wide, THEN ship) is actually satisfiable.
#
#   ./chaos.sh replication                              # listeners only
#   REPLICATION_ENABLED=true ./chaos.sh up && \
#     REPLICATION_ENABLED=true ./chaos.sh replication acme   # + the shipping half
cmd_replication() {
  local shard=${1:-acme}
  local n peer probe ok=0 fail=0

  echo "=== 1. every node is LISTENING (the fix's own observable) ==="
  for n in "${NODES[@]}"; do
    peer=$(other_node "$n")
    # Dial peer:9100 FROM another node, so this proves reachability over the same network path a
    # shipper uses — not just that a socket exists inside one container.
    probe=$(rpc "$n" 'IO.puts(case :gen_tcp.connect(~c"'"$peer"'", 9100, [:binary], 2000) do {:ok, s} -> :gen_tcp.close(s); "OPEN"; {:error, e} -> "FAIL #{inspect(e)}" end)')
    case "$probe" in
      *OPEN*) echo "  $n -> $peer:9100  OPEN"; ok=$((ok + 1)) ;;
      *)      echo "  $n -> $peer:9100  $probe"; fail=$((fail + 1)) ;;
    esac
  done

  if [ "$fail" -ne 0 ]; then
    echo "FAIL: $fail/$((ok + fail)) probes could not reach a follower listener."
    echo "  The image may predate the listener (./chaos.sh build), or REPLICATION_LISTEN is unset."
    return 1
  fi
  echo "  all $ok probes OPEN"

  echo
  echo "=== 2. the replica directory is reported to the disk gauge ==="
  for n in "${NODES[@]}"; do
    printf '  %s replica dir: %s\n' "$n" \
      "$(rpc "$n" 'IO.puts(Fathom.Shard.Replication.Follower.default_dir())')"
  done

  if [ "${REPLICATION_ENABLED:-}" != "true" ]; then
    echo
    echo "shipping is OFF (REPLICATION_ENABLED unset) — listeners proven, stopping here."
    echo "for the shipping half:  REPLICATION_ENABLED=true ./chaos.sh up && REPLICATION_ENABLED=true ./chaos.sh replication $shard"
    return 0
  fi

  echo
  echo "=== 3. a write reaches followers (shard=$shard) ==="
  seed "$shard"
  local home; home=$(cmd_owner "$shard") || { echo "no home found"; return 1; }
  echo "  home=$home"

  # CHECK THE WRITE. The first version of this piped both INSERTs to /dev/null with no `||`, so a
  # write rejected by the quorum passed silently and the check below still found replica files —
  # which the SEED had created. It reported PASS while every replicated write was failing
  # FILO_NO_QUORUM. A replication scenario that does not assert the commit succeeded is asserting
  # that seeding works, which is a different and much weaker claim.
  local w
  for w in 1 2; do
    sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', $w)" >/dev/null || {
      echo "FAIL: write $w to $shard was not replicated to a quorum (FILO_NO_QUORUM)"
      echo "  The followers hold bytes from the SEED, so the replica check below would still"
      echo "  pass — that is exactly why this is checked separately."
      return 1
    }
  done
  sleep 3

  local holders=0
  for n in "${NODES[@]}"; do
    [ "$n" = "$home" ] && continue
    probe=$(rpc "$n" 'IO.puts(if File.exists?(Fathom.Shard.Replication.Follower.db_path(Fathom.Shard.Replication.Follower, "'"$shard"'")), do: "HOLDS", else: "-")')
    case "$probe" in
      *HOLDS*) echo "  $n  HOLDS a replica of $shard"; holders=$((holders + 1)) ;;
      *)       echo "  $n  no replica" ;;
    esac
  done

  echo
  # Q=2 is the rig default, so at least two non-home nodes must hold bytes for the commit that
  # returned to have been legitimately acked.
  if [ "$holders" -ge 2 ]; then
    echo "PASS: $holders followers hold a replica (quorum ${REPLICATION_QUORUM:-2})"
  else
    echo "FAIL: only $holders followers hold a replica — below the quorum the commit claimed"
    return 1
  fi
}

# -- seed-rate: what one A2 seed costs, by shard size ---------------------------
#
# The number expert review 2026-09-29 #1 is waiting on. The candidate fix for #1 re-seeds a shard's
# followers on every ownership change (every idle-drop + reopen, every takeover), and a seed ships
# the WHOLE database — so whether that rule is affordable is two numbers: what one seed costs at a
# given size, and how often ownership changes. This measures the first; the second is a traffic
# property (at most one per shard per `:shard_idle_ms` of quiet), so the verdict line projects it.
#
# How it forces a seed without a code change: fill a shard to SIZE, flush it (so the `.db` holds the
# bytes and the WAL is small, the state a reopen actually sees), then `Follower.forget/2` the replica
# on every follower. The next write is refused `:unknown_shard` by all of them — the same answer the
# candidate rule would produce — and `Session` seeds them and waits for a quorum inside that write.
# So the TRIGGER write's latency is exactly the tenant-visible cost the rule would add, and the
# `replication seed ok ... bytes= ms=` lines (Session.timed_seed/6) give per-seed wall time.
#
# A trigger write that FAILS (FILO_NO_QUORUM) is a result, not an error: it means a quorum of seeds
# did not finish inside `replication_timeout_ms`, i.e. at that size the rule would fail writes.
cmd_seed_rate() {
  local sizes=(64 1024 8192 32768)
  [ $# -gt 0 ] && sizes=("$@")
  if [ "${REPLICATION_ENABLED:-}" != "true" ]; then
    echo "seed-rate needs shipping ON: REPLICATION_ENABLED=true ./chaos.sh up && REPLICATION_ENABLED=true ./chaos.sh seed-rate"
    return 1
  fi

  # THE RIG'S OWN NUMBER IS THE LOOPBACK FLOOR. Every node shares one VM, so a follower link is a
  # memory copy (~2 GB/s measured 2026-09-30) and a seed looks free. SEED_LINK_KBPS caps every
  # follower link through toxiproxy (needs `REPL_VIA_TOXI=1 ./chaos.sh up`) so the result reflects a
  # real network: 125000 ≈ 1 Gbit/s per link. Removed again on exit.
  local p
  if [ -n "${SEED_LINK_KBPS:-}" ]; then
    if [ "${REPL_VIA_TOXI:-}" != "1" ]; then
      echo "SEED_LINK_KBPS needs the fleet up with REPL_VIA_TOXI=1, or replication bypasses toxiproxy."
      return 1
    fi
    for n in "${NODES[@]}"; do
      p="repl-$n"
      curl -sS -X DELETE "$TOXI/proxies/$p/toxics/seed_bw" >/dev/null 2>&1
      curl -sS -X POST "$TOXI/proxies/$p/toxics" -d \
        '{"name":"seed_bw","type":"bandwidth","stream":"upstream","attributes":{"rate":'"$SEED_LINK_KBPS"'}}' >/dev/null
    done
    echo "follower links capped at ${SEED_LINK_KBPS} KB/s each (toxiproxy bandwidth, primary -> follower)"
    trap 'for n in "${NODES[@]}"; do curl -sS -X DELETE "$TOXI/proxies/repl-$n/toxics/seed_bw" >/dev/null 2>&1; done; trap - RETURN' RETURN
  fi

  local kib shard home n t0 t1 base_ms trig_ms trig_ok mib i since lines
  printf '%-9s %-10s %-6s %-22s %-10s %-10s %-9s %-9s %s\n' \
    size_kib db_bytes seeds "seed_ms(min/med/max)" base_ms trig_ms trig_ok MB/s_med small_p50/p99_ms
  for kib in "${sizes[@]}"; do
    shard="seedrate${kib}k"
    sql "$shard" "CREATE TABLE IF NOT EXISTS big (b BLOB)" >/dev/null || { echo "FAIL: create $shard"; return 1; }
    sql "$shard" "DELETE FROM big" >/dev/null || true
    # Fill in <= 1 MiB statements: one push carries at most `replication_max_push_bytes` (1 MiB), and
    # a single 32 MiB commit would spend the whole quorum deadline catching up, not measuring a seed.
    local out
    if [ "$kib" -le 1024 ]; then
      out=$(sql "$shard" "INSERT INTO big VALUES (randomblob($((kib * 1024))))" 2>&1) || { echo "FAIL: fill $shard: $out" | cut -c1-400; return 1; }
    else
      mib=$((kib / 1024))
      for ((i = 0; i < mib; i++)); do
        out=$(sql "$shard" "INSERT INTO big VALUES (randomblob(1048576))" 2>&1) || { echo "FAIL: fill $shard at ${i} MiB: $out" | cut -c1-400; return 1; }
      done
    fi
    # The node with a LIVE coordinator, not `cmd_owner` (which reports any node holding a `.db`, and
    # a node that idle-dropped under a fence skip keeps its local copy). Flushing through the wrong
    # node would re-open the shard there (`Shards.flush/1` reopens a kept local copy) and move it.
    home=""
    for n in "${NODES[@]}"; do
      case "$(rpc "$n" 'IO.puts(Registry.lookup(Fathom.ShardRegistry, "'"$shard"'") != [])')" in
        *true*) home=$n; break ;;
      esac
    done
    [ -n "$home" ] || { echo "FAIL: no live coordinator for $shard"; return 1; }
    rpc "$home" 'Fathom.Shards.flush("'"$shard"'")' >/dev/null

    # Baseline: an ordinary replicated write with every follower current.
    t0=$(now_ms); sql "$shard" "INSERT INTO big VALUES (x'00')" >/dev/null; t1=$(now_ms)
    base_ms=$((t1 - t0))

    for n in "${NODES[@]}"; do
      [ "$n" = "$home" ] && continue
      rpc "$n" 'Fathom.Shard.Replication.Follower.forget(Fathom.Shard.Replication.Follower, "'"$shard"'")' >/dev/null
    done

    # R4 (perf review 2026-10-14 #18): a SMALL-SHARD WRITER on the same home node, running through
    # the trigger. Seed chunks and pushes share one FIFO per follower link, so a big chunk holds
    # every other shard's commit behind it; the trigger write's own latency cannot show that. It
    # needs the same HOME node as the big shard (the link is per node pair), so candidate names are
    # tried until one is served there. Reported as small_p50/p99 ms. SEED_SMALL_WRITER=0 skips it.
    local small="" smallf="" smallpid="" cand c
    if [ "${SEED_SMALL_WRITER:-1}" = "1" ]; then
      for c in 1 2 3 4 5 6 7 8 9 10 11 12; do
        cand="seedsmall${kib}k${c}"
        sql "$cand" "CREATE TABLE IF NOT EXISTS s (b INTEGER)" >/dev/null 2>&1 || continue
        case "$(rpc "$home" 'IO.puts(Registry.lookup(Fathom.ShardRegistry, "'"$cand"'") != [])')" in
          *true*) small=$cand; break ;;
        esac
      done
      if [ -n "$small" ]; then
        smallf=$(mktemp)
        (
          while :; do
            a=$(now_ms); sql "$small" "INSERT INTO s VALUES (1)" >/dev/null 2>&1; b=$(now_ms)
            echo $((b - a)) >> "$smallf"
          done
        ) &
        smallpid=$!
      fi
    fi

    # Minus a second: docker stamps log lines with the VM's clock, which can trail the host's.
    since=$(/usr/bin/python3 -c 'import datetime as d; print((d.datetime.now(d.timezone.utc) - d.timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))')
    t0=$(now_ms)
    if sql "$shard" "INSERT INTO big VALUES (x'01')" >/dev/null 2>&1; then trig_ok=yes; else trig_ok=NO; fi
    t1=$(now_ms)
    trig_ms=$((t1 - t0))

    # Let the seeds the quorum did not wait for finish, then read every seed line for this shard.
    sleep 5
    local small_stats="-/-"
    if [ -n "$smallpid" ]; then
      kill "$smallpid" 2>/dev/null; wait "$smallpid" 2>/dev/null
      small_stats=$(/usr/bin/python3 -c '
import sys
v = sorted(int(l) for l in open(sys.argv[1]) if l.strip())
print("%d/%d" % (v[len(v)//2], v[min(len(v)-1, int(len(v)*0.99))]) if v else "-/-")
' "$smallf")
      command rm -f "$smallf"
    fi
    lines=$(compose logs --since "$since" 2>/dev/null | grep "replication seed ok for $shard " || true)
    local stats
    stats=$(printf '%s\n' "$lines" | /usr/bin/python3 -c '
import re, sys
rows = []
for l in sys.stdin:
    m = re.search(r"bytes=(\d+) ms=(\d+)", l)
    if m: rows.append((int(m.group(1)), int(m.group(2))))
if not rows: print("0 - - -"); sys.exit()
# Only the seeds of the FULL shard. The window can also catch the shard'"'"'s first-write seeds
# (an empty db + wal, ~12 KB), which would drag the median to the floor.
top = max(b for b, _ in rows)
by = [b for b, _ in rows if b == top]; ms = sorted(m for b, m in rows if b == top)
ms.sort(); med = ms[len(ms)//2]
rate = (by[0] / 1e6) / (med / 1000) if med > 0 else float("inf")
print(len(ms), "%d/%d/%d" % (ms[0], med, ms[-1]), by[0], "%.1f" % rate)
')
    local nseeds sms sbytes rate
    read -r nseeds sms sbytes rate <<< "$stats"
    printf '%-9s %-10s %-6s %-22s %-10s %-10s %-9s %-9s %s\n' \
      "$kib" "$sbytes" "$nseeds" "$sms" "$base_ms" "$trig_ms" "$trig_ok" "$rate" "$small_stats"
  done
  echo
  echo "Projection for 'seed on ownership change': seeds/s per node <= reopens/s x ${#NODES[@]}-1 followers,"
  echo "and reopens/s per node <= shards_per_node / (shard_idle_ms / 1000). trig_ms - base_ms is what the"
  echo "first write after each reopen would pay; trig_ok=NO means that size fails the write instead."
}

# -- rpo: the node-loss RPO claim, killed with NO flush in between --------------
#
# WHY `failover` COULD NOT PROVE THIS. It sleeps one flush interval before killing, so the write it
# checks is already in S3 and survives whatever recovery does. That was the right check for the
# lease/steal contract it was written for, and it is structurally blind to A2: the whole claim is
# about the writes that are NOT in the object yet.
#
# WHY THE OBVIOUS VERSION OF THIS PROVES NOTHING EITHER. Every node in this rig follows every other,
# so after a replicated write ANY survivor holds a replica and promote-on-open alone recovers the
# row. A scenario that kills the home and reads back would pass with survivor selection switched
# off — which is exactly the shape AGENTS.md warns about, a benchmark that passes with the
# optimisation disabled and therefore measures nothing.
#
# So the scenario ENGINEERS the state the rig actually measured on 2026-08-11: the node that ends up
# serving the shard holds **no replica of it**, while a peer does. It erases one follower's replica,
# kills the home, and forces that follower to take the shard over. Without survivor selection it
# cold-opens from S3 and the row is gone; with it, it asks its peers, finds the keeper, and pulls.
#
# BOTH ARMS RUN, EVERY TIME. Arm 1 (gate off) must LOSE the row and arm 2 (gate on) must KEEP it.
# A run where arm 1 also keeps it is reported as NOT DISCRIMINATING and fails, because at that point
# the pass in arm 2 is not evidence of anything.
#
# Two knobs are set through `rpc` rather than the environment, deliberately:
#
#   * the flush interval goes to 10 minutes, so "no flush in between" is a fact rather than a race
#     against a 5 s timer with three round trips to fit inside it. Durability is then forced
#     explicitly with `Fathom.Shards.flush/1` wherever the scenario genuinely wants an object.
#   * the promote/recover gates, so one `up` can run both arms. `Recovery.enabled?/0` and
#     `promote_on_open?/0` both read `Application.get_env` at call time.
#
# `REPLICATION_ENABLED` cannot be one of them — the shipping half is a supervision tree built at
# boot — so it is checked and named instead of silently producing a run that proves nothing.
cmd_rpo() {
  local shard=${1:-rpo1}
  local off on

  echo "=== preconditions ==="
  # THE VARIABLE MUST BE ON THIS COMMAND, not just on `up`. Between the two arms this scenario
  # revives the node it killed with `compose up -d <node>`, and compose reads
  # `REPLICATION_ENABLED: "${REPLICATION_ENABLED:-}"` from the environment of whoever invoked it —
  # so a revived node comes back with shipping OFF unless the variable is set here too.
  #
  # Found by running it: arm 1 passed, then arm 2 reported "only 0 follower(s) hold a replica"
  # because the revived home was no longer shipping to anyone. Checked rather than documented,
  # because the symptom points at replication being broken rather than at a missing variable.
  if [ "${REPLICATION_ENABLED:-}" != "true" ]; then
    echo "FAIL: REPLICATION_ENABLED is not set on THIS command."
    echo "  It is needed here as well as on \`up\`: arm 2 revives the node arm 1 killed, and"
    echo "  compose rebuilds that container from this shell's environment."
    echo "      REPLICATION_ENABLED=true ./chaos.sh rpo $shard"
    return 1
  fi

  if [ "$(rpc fathom1 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())')" != "true" ]; then
    echo "FAIL: shipping is off on fathom1."
    echo "  This scenario needs frames actually leaving the home node, which is a boot-time tree:"
    echo "      REPLICATION_ENABLED=true ./chaos.sh up"
    echo "      ./chaos.sh rpo $shard"
    return 1
  fi
  echo "  shipping ON, quorum ${REPLICATION_QUORUM:-2}"

  # `rpo` kills with NO flush in between, which is the whole point -- but both arms still need the
  # SHARD to have been flushed at least once before the kill, and arm 1 must be able to LOSE the
  # row to the last flushed object. At 300 s neither arm means anything.
  require_fast_flush "rpo $shard" || return 1

  # THE IMAGE CHECK, before anything expensive. `up` does not build, so a rig validating a code
  # change can be running a release from weeks ago — and "it passed" then reads as validation.
  # A node that cannot resolve the module is running a build from before survivor selection.
  if ! rpc fathom1 'IO.puts(Code.ensure_loaded?(Fathom.Shard.Replication.Recovery))' | grep -q true
  then
    echo "FAIL: this image has no Fathom.Shard.Replication.Recovery — it predates survivor selection."
    echo "      ./chaos.sh build && REPLICATION_ENABLED=true ./chaos.sh up"
    return 1
  fi
  echo "  image HAS Recovery"

  echo
  echo "=== ARM 1: survivor selection OFF (the row MUST be lost) ==="
  off=$(rpo_trial false "$shard")
  echo "$off" | sed 's/^/  /'
  off=$(echo "$off" | tail -1)

  echo
  echo "=== ARM 2: survivor selection ON (the row MUST survive) ==="
  on=$(rpo_trial true "$shard")
  echo "$on" | sed 's/^/  /'
  on=$(echo "$on" | tail -1)

  echo
  echo "RESULT rpo:"
  echo "  gate OFF -> seq=999 rows found on the survivor: $off   (must be 0)"
  echo "  gate ON  -> seq=999 rows found on the survivor: $on    (must be 1)"

  if [ "$off" = "INVALID" ] || [ "$on" = "INVALID" ]; then
    echo "  *** TRIAL INVALID — a precondition did not hold; the counts above mean nothing."
    return 1
  fi

  if [ "$off" = "0" ] && [ "$on" = "1" ]; then
    echo "  PASS: an acked write that never reached S3 survived node loss ONLY because the"
    echo "        survivor pulled it from a peer. Node-loss RPO ~0, demonstrated rather than argued."
    return 0
  fi

  if [ "$off" = "1" ]; then
    echo "  *** NOT DISCRIMINATING: the row survived with the gate OFF, so this run proves nothing"
    echo "      about survivor selection. Most likely the survivor still held a replica of its own —"
    echo "      check the 'erased' line above."
  else
    echo "  *** FAIL: the gate is on and the acked write was still lost."
  fi
  return 1
}

# One trial. Prints its narrative on stdout and the survivor's seq=999 count as the LAST line, so
# the caller can read a verdict without parsing the rest.
rpo_trial() {
  local gate=$1 shard=$2
  local n home keeper victim count holders=()

  # Every node starts from the stored object: a previous arm left the victim owning the shard, and
  # a local file surviving into the next arm would let it serve rows the object does not have —
  # which is indistinguishable from the thing being measured.
  for n in "${NODES[@]}"; do
    rpc "$n" "Fathom.Shards.stop(\"$shard\")" >/dev/null 2>&1
    rpc "$n" "Fathom.Shard.Replication.Follower.forget(Fathom.Shard.Replication.Follower, \"$shard\")" >/dev/null 2>&1
    compose exec -T "$n" sh -lc "rm -f /data/shards/$shard.db*" >/dev/null 2>&1
    # 10 minutes: long enough that no periodic flush can fire inside this trial. Read on every
    # re-arm, so it takes effect after the timer currently in flight.
    rpc "$n" 'Application.put_env(:fathom, :shard_flush_interval_ms, 600_000)' >/dev/null 2>&1
    # QUIET-ABSORB MODE (RPO_QUIET_WAIT_S > 0, tuning audit 2026-11-11 #20): the followers must absorb
    # the replica while the primary is still alive and unflushed, so the primary may not idle-drop
    # (which flushes) inside the wait, and the quiet window must fit inside it. Leaves
    # `:shard_idle_ms` at 1 h on every node: bring the rig down after.
    if [ "${RPO_QUIET_WAIT_S:-0}" -gt 0 ]; then
      rpc "$n" 'Application.put_env(:fathom, :shard_idle_ms, 3_600_000)' >/dev/null 2>&1
      rpc "$n" "Application.put_env(:fathom, :replication_quiet_absorb_ms, ${RPO_QUIET_ABSORB_MS:-5000})" >/dev/null 2>&1
    fi
  done
  sleep 7

  # A base state that IS durable, forced rather than waited for. Without it the survivor opens a
  # shard with no `kv` table and the read fails on missing SQL, which looks nothing like the loss
  # being measured but fails the trial just the same.
  seed "$shard" >/dev/null 2>&1
  local base_out
  base_out=$(sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', 1)" 2>&1) || {
    echo "base write failed: $(printf '%s' "$base_out" | head -c 400)"; echo INVALID; return; }
  for n in "${NODES[@]}"; do rpc "$n" "Fathom.Shards.flush(\"$shard\")" >/dev/null 2>&1; done

  if [ "$(rpo_object_count "$shard" fathom1 1)" != "1" ]; then
    echo "the base row is not in the stored object — durability itself is broken, not this feature"
    echo INVALID; return
  fi
  echo "base row durable in S3"

  # THE ROW THE WHOLE FEATURE IS ABOUT: acked to a quorum of replicas, never flushed.
  sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', 999)" >/dev/null || {
    echo "the seq=999 write was refused (FILO_NO_QUORUM) — nothing to recover"; echo INVALID; return; }

  count=$(rpo_object_count "$shard" fathom1 999)
  if [ "$count" != "0" ]; then
    echo "seq=999 is ALREADY in the stored object (count=$count) — a flush raced the trial, so"
    echo "surviving it would prove nothing"
    echo INVALID; return
  fi
  echo "seq=999 acked and NOT in S3 — this is the write the RPO claim is about"

  home=$(cmd_owner "$shard") || { echo "no home node"; echo INVALID; return; }

  # The backstop for the same trap the top-level check guards: it is THIS node that has to ship,
  # and it may be one revived by a previous arm.
  if [ "$(rpc "$home" 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())')" != "true" ]; then
    echo "$home holds the shard but is NOT shipping — it was revived without REPLICATION_ENABLED"
    echo INVALID; return
  fi

  for n in "${NODES[@]}"; do
    [ "$n" = "$home" ] && continue
    if rpc "$n" "IO.puts(File.exists?(Fathom.Shard.Replication.Follower.db_path(Fathom.Shard.Replication.Follower, \"$shard\")))" | grep -q true
    then holders+=("$n"); fi
  done

  if [ "${#holders[@]}" -lt 2 ]; then
    echo "only ${#holders[@]} follower(s) hold a replica — need one to keep and one to erase"
    echo INVALID; return
  fi
  keeper=${holders[0]}
  victim=${holders[1]}
  echo "home=$home keeper=$keeper victim=$victim (holders: ${holders[*]})"

  # The engineered state: the node about to take the shard over holds nothing for it, exactly as
  # when the LB's consistent hash lands on a node that was never this shard's follower.
  rpc "$victim" "Fathom.Shard.Replication.Follower.forget(Fathom.Shard.Replication.Follower, \"$shard\")" >/dev/null 2>&1
  if rpc "$victim" "IO.puts(File.exists?(Fathom.Shard.Replication.Follower.db_path(Fathom.Shard.Replication.Follower, \"$shard\")))" | grep -q true
  then echo "could not erase $victim's replica"; echo INVALID; return; fi
  echo "erased $victim's replica — it now holds NO copy of $shard"

  # THE COMPARISON'S TWO INPUTS, printed side by side at the moment they will be compared.
  #
  # Added after a run where both arms lost the row and the counts alone could not say why. An
  # object with NO position stamp is never overridable BY DESIGN, so a shard in that state makes
  # survivor selection inert and the symptom is identical to the feature being broken. Reading it
  # after the run is not the same measurement — by then the survivor has flushed its own object.
  local stamp keeper_pos
  stamp=$(rpc "$keeper" "IO.inspect(Fathom.Shard.Storage.object_position(\"$shard\"))")
  keeper_pos=$(rpc "$keeper" "IO.inspect(Fathom.Shard.Replication.Follower.state_of(Fathom.Shard.Replication.Follower, \"$shard\"))")
  echo "object stamp : $stamp"
  echo "keeper replica: $keeper_pos"

  case "$stamp" in
    *nil*)
      echo "the stored object carries NO position stamp, so nothing can ever be judged fresher than"
      echo "it — that is a stamping/durability problem, not a survivor-selection one"
      echo INVALID; return ;;
  esac

  # Quiet-absorb mode: let every follower absorb this shard's replica (the 60 s row-sweep tick, after
  # the quiet window), then check that it DID, that nothing reached S3 meanwhile, and only then kill.
  # The recovery the trial exercises is then a pull of an ABSORBED replica: a `.db` holding the row
  # and an empty `-wal`, ranked by the position record.
  if [ "${RPO_QUIET_WAIT_S:-0}" -gt 0 ]; then
    echo "quiet-absorb mode: no writes for ${RPO_QUIET_WAIT_S}s so the followers absorb $shard's replica"
    sleep "$RPO_QUIET_WAIT_S"
    keeper_pos=$(rpc "$keeper" "IO.inspect(Fathom.Shard.Replication.Follower.state_of(Fathom.Shard.Replication.Follower, \"$shard\"))")
    echo "keeper replica after the wait: $keeper_pos"
    local kwal
    kwal=$(rpc "$keeper" "IO.puts(case File.stat(Fathom.Shard.Replication.Follower.wal_path(Fathom.Shard.Replication.Follower, \"$shard\")) do {:ok, %{size: s}} -> s; _ -> 0 end)" | tail -1)
    echo "keeper -wal bytes after the wait: $kwal"
    case "$keeper_pos" in
      *"salt1: 0"*) [ "$kwal" = "0" ] || { echo "the keeper's WAL is not empty after the wait"; echo INVALID; return; } ;;
      *) echo "the keeper's replica was NOT absorbed during the wait; this run proves nothing about it"
         echo INVALID; return ;;
    esac
    count=$(rpo_object_count "$shard" fathom1 999)
    if [ "$count" != "0" ]; then
      echo "seq=999 reached the stored object during the wait (count=$count): the trial is void"
      echo INVALID; return
    fi
    echo "keeper absorbed, seq=999 still NOT in S3: the recovery below is a pull of an absorbed replica"
  fi

  rpc "$victim" 'Application.put_env(:fathom, :replication_promote_on_open, true)' >/dev/null 2>&1
  rpc "$victim" "Application.put_env(:fathom, :replication_recover_from_peers, $gate)" >/dev/null 2>&1
  echo "gates on $victim: promote_on_open=true recover_from_peers=$gate"

  silent_kill "$home"
  local wait_s=$(( (TTL_MS + STEAL_MARGIN_MS) / 1000 + 6 ))
  echo "killed $home; waiting ${wait_s}s past the lease TTL so $victim can steal"
  sleep "$wait_s"

  # Direct to the victim, not through the LB: which node nginx re-hashes to is not something this
  # scenario should be at the mercy of, and the claim under test is about a specific node that
  # holds no replica taking the shard over.
  await_steal "$victim" "$shard" || echo "  $victim did not take $shard over within the steal watch"
  count=$(sql_direct "$victim" "$shard" "SELECT count(*) FROM kv WHERE seq = 999" | val)
  echo "$victim opened $shard and reports seq=999 rows: $count"
  compose logs --since 2m "$victim" 2>/dev/null |
    grep -Ei "pulled a replica|PROMOTED|recover" | tail -3 | sed 's/^/log: /'

  revive "$home"
  sleep 10

  is_num "$count" || { echo INVALID; return; }
  echo "$count"
}

# -- quorum-loss: several followers dying at the SAME INSTANT ------------------
#
# WHY `soak` COULD NOT PROVE THIS. It kills one node at a time on a 25 s timer. Each node ships to
# its four peers and needs `REPLICATION_QUORUM` (2) acks, so one dead follower always left three
# and the quorum was reachable in every run this rig has ever done. The boundary — the loss that
# takes the quorum below what it needs — had never been crossed on real containers.
#
# The two arms are chosen from the configuration, not hardcoded: with n followers and quorum q,
# `n - q` is the largest survivable simultaneous loss and `n - q + 1` is the smallest fatal one.
# Reading them from `REPLICATION_QUORUM` means a run with a different quorum still tests the
# boundary rather than silently testing the wrong side of it.
#
# BOTH ARMS RUN, EVERY TIME, and they discriminate each other. Arm 1 must keep committing and arm 2
# must fail closed. A run where arm 2 also succeeds is reported NOT DISCRIMINATING and fails,
# because at that point arm 1's pass is not evidence of anything — the same rule `rpo` follows.
#
# ARM 2 ASSERTS LATENCY, NOT ONLY FAILURE, and that is the assertion worth having. A 503 after 5 s
# and a 503 after 50 ms are both "fail closed", but only the second one means `Quorum.settle/1`'s
# `:impossible` branch fired: `n - rejected < q` is provable the moment the rejects land, and the
# whole reason that branch exists is that a commit blocked on an unreachable quorum is an outage
# wearing latency. Reaching it needs the dead followers to reject PROMPTLY, which needs
# `tcp_closed` to arrive from a SIGKILLed container — exactly the thing no in-process test can
# stand in for. `replication_transport_test.exs` proves the mechanism against sockets we control;
# this proves it against containers we do not.
#
# The home node stays ALIVE in both arms. Killing it too would fold failover into the result, and a
# failure could then be quorum, or failover, or their interaction; `failover` and `rpo` already own
# that axis.
#
#   REPLICATION_ENABLED=true ./chaos.sh up
#   REPLICATION_ENABLED=true ./chaos.sh quorum-loss
cmd_quorum_loss() {
  local shard=${1:-ql1}
  local n victims=() followers=() home
  local q=${REPLICATION_QUORUM:-2}
  local ack_file; ack_file=$(mktemp)

  echo "=== preconditions ==="
  # Needed on THIS command and not only on `up`: the arms revive killed nodes with `compose up -d`,
  # and compose rebuilds those containers from the invoking shell's environment. A revived node
  # would otherwise come back with shipping OFF. Same trap `rpo` documents.
  if [ "${REPLICATION_ENABLED:-}" != "true" ]; then
    echo "FAIL: REPLICATION_ENABLED is not set on THIS command."
    echo "  It is needed here as well as on \`up\`: both arms revive nodes they killed, and"
    echo "  compose rebuilds those containers from this shell's environment."
    echo "      REPLICATION_ENABLED=true ./chaos.sh quorum-loss $shard"
    rm -f "$ack_file"; return 1
  fi

  if [ "$(rpc fathom1 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())')" != "true" ]; then
    echo "FAIL: shipping is off on fathom1 — a boot-time supervision tree, so it needs:"
    echo "      REPLICATION_ENABLED=true ./chaos.sh up"
    rm -f "$ack_file"; return 1
  fi

  # `up` does not build. A pass against an image that predates the code under test reads as
  # validation, which is the most expensive way to be wrong.
  if ! rpc fathom1 'IO.puts(Code.ensure_loaded?(Fathom.Shard.Replication.Quorum))' | grep -q true
  then
    echo "FAIL: this image has no Fathom.Shard.Replication.Quorum — rebuild it."
    echo "      ./chaos.sh build && REPLICATION_ENABLED=true ./chaos.sh up"
    rm -f "$ack_file"; return 1
  fi

  ensure_nodes_up || { rm -f "$ack_file"; return 1; }

  seed "$shard"
  home=$(cmd_owner "$shard") || { echo "no home found"; rm -f "$ack_file"; return 1; }
  for n in "${NODES[@]}"; do [ "$n" != "$home" ] && followers+=("$n"); done

  local nf=${#followers[@]} survivable fatal
  survivable=$(( nf - q ))
  fatal=$(( nf - q + 1 ))

  echo "  shipping ON, home=$home, followers=${followers[*]}"
  echo "  n=$nf q=$q  ->  survivable simultaneous loss = $survivable, fatal = $fatal"

  if [ "$survivable" -lt 1 ]; then
    echo "FAIL: n=$nf q=$q leaves no survivable loss to test — this scenario has nothing to say."
    rm -f "$ack_file"; return 1
  fi

  echo
  echo "=== baseline: the whole fleet up ==="
  ql_burst "$shard" 5 100 "$ack_file"
  local base_ok=$QL_OK base_ms=$QL_MAX_MS
  echo "  ok=$base_ok/5 failed=$QL_FAIL slowest=${base_ms}ms"
  if [ "$base_ok" -ne 5 ]; then
    echo "FAIL: the fleet cannot commit with every node up — nothing below would mean anything."
    rm -f "$ack_file"; return 1
  fi

  echo
  echo "=== ARM 1: $survivable follower(s) die at once — writes MUST keep committing ==="
  victims=("${followers[@]:0:$survivable}")
  ql_kill "${victims[@]}"
  ql_burst "$shard" 5 200 "$ack_file"
  local a1_ok=$QL_OK a1_fail=$QL_FAIL a1_ms=$QL_MAX_MS
  echo "  ok=$a1_ok/5 failed=$a1_fail slowest=${a1_ms}ms (baseline ${base_ms}ms)"
  ql_revive "${victims[@]}"
  # WHOLE, not merely writable. The first version of this waited for a successful write, which
  # `writable again after 0s` immediately exposed as no check at all: with two survivors and q=2
  # the shard commits happily while both victims are still booting — so arm 2 would then kill one
  # live node plus two corpses and report it as a simultaneous three-node loss. The precondition
  # arm 2 actually needs is that the HOME holds a live connection to every follower.
  ql_wait_connected "$home" "$nf" || { echo "FAIL: the fleet never came back after arm 1."; rm -f "$ack_file"; return 1; }

  echo
  echo "=== ARM 2: $fatal follower(s) die at once — writes MUST fail closed, and FAST ==="
  victims=("${followers[@]:0:$fatal}")
  ql_kill "${victims[@]}"
  ql_burst "$shard" 5 300 "$ack_file"
  local a2_ok=$QL_OK a2_fail=$QL_FAIL a2_ms=$QL_MAX_MS
  echo "  ok=$a2_ok/5 failed=$a2_fail slowest=${a2_ms}ms"
  compose logs --since 2m "$home" 2>/dev/null |
    grep -Ei "quorum IMPOSSIBLE|no_quorum|replication rejected" | tail -3 | sed 's/^/  log: /'
  ql_revive "${victims[@]}"

  echo
  echo "=== RECOVERY: the fleet is whole again ==="
  local recovered=no
  ql_wait_connected "$home" "$nf" && ql_wait_writable "$shard" && recovered=yes
  ql_burst "$shard" 5 400 "$ack_file"
  local r_ok=$QL_OK
  echo "  whole=$recovered  ok=$r_ok/5 failed=$QL_FAIL slowest=${QL_MAX_MS}ms"

  echo
  echo "=== DATA: every acked row must still exist somewhere ==="
  # Set intersection, not a count difference — a shard legitimately holds rows that were never
  # acked (the write committed and the ack was lost), so subtracting cardinalities goes negative.
  # See the note above `soak`'s verdict, which was written after a run printed DESTROYED=-8.
  local all_seqs acks_sorted acked recoverable foreign
  all_seqs=$(mktemp); acks_sorted=$(mktemp)
  { sql "$shard" "SELECT seq FROM kv" | vals; recoverable_seqs "$shard"; } \
    | grep -E '^[0-9]+$' | sort -u > "$all_seqs"
  sort -u "$ack_file" > "$acks_sorted"
  acked=$(wc -l < "$acks_sorted" | tr -d ' ')
  recoverable=$(comm -12 "$acks_sorted" "$all_seqs" | wc -l | tr -d ' ')
  foreign=$(sql "$shard" "SELECT count(*) FROM kv WHERE tenant <> '$shard'" | val)
  rm -f "$all_seqs" "$acks_sorted" "$ack_file"

  local destroyed=$(( acked - recoverable ))
  echo "  acked=$acked recoverable=$recoverable DESTROYED=$destroyed (MUST be 0) foreign=$foreign"

  echo
  echo "RESULT quorum-loss:"
  echo "  arm 1 ($survivable dead, quorum reachable):   $a1_ok ok / $a1_fail failed, slowest ${a1_ms}ms"
  echo "  arm 2 ($fatal dead, quorum unreachable):      $a2_ok ok / $a2_fail failed, slowest ${a2_ms}ms"
  echo "  recovery: $r_ok/5 ok    data: DESTROYED=$destroyed foreign=$foreign"

  local rc=0

  if [ "$a2_ok" -ne 0 ]; then
    echo "  *** NOT DISCRIMINATING: $a2_ok write(s) committed with the quorum unreachable."
    echo "      Either the loss was not simultaneous, or the commit is not counting the dead"
    echo "      followers — and arm 1's pass then proves nothing."
    rc=1
  fi

  if [ "$a1_ok" -ne 5 ]; then
    echo "  *** FAIL: losing $survivable of $nf followers at once broke a quorum of $q that was"
    echo "      still reachable. A survivable loss must not stop writes."
    rc=1
  fi

  # The design claim, not just the safety one. 5000ms is :replication_timeout_ms; a fail that took
  # that long did NOT come from Quorum's :impossible branch.
  if [ "$a2_ms" -ge 4000 ]; then
    echo "  *** FAIL: arm 2 failed closed but took ${a2_ms}ms — it burned the ship timeout instead"
    echo "      of proving the quorum unreachable. Either the dead followers never rejected (no"
    echo "      tcp_closed from a SIGKILLed container) or :impossible is not being reached."
    rc=1
  fi

  if [ "$recovered" != "yes" ] || [ "$r_ok" -ne 5 ]; then
    echo "  *** FAIL: the fleet did not return to whole-and-committing after the nodes came back."
    rc=1
  fi

  if ! is_num "$foreign" || [ "$foreign" != "0" ]; then
    echo "  *** ISOLATION LEAK: $foreign foreign row(s)."
    rc=1
  fi

  if [ "$destroyed" -ne 0 ]; then
    echo "  *** FAIL: $destroyed acked row(s) exist nowhere on the fleet."
    rc=1
  fi

  if [ "$rc" -eq 0 ]; then
    echo "  PASS: losing $survivable of $nf followers at the same instant keeps committing; losing"
    echo "        $fatal fails closed in ${a2_ms}ms — Quorum's :impossible branch, not the 5000ms ship"
    echo "        timeout — and the fleet recovered with no acked row destroyed."
  fi
  return $rc
}

# All victims in ONE `docker kill`, because simultaneity is the entire property under test — a
# loop with a shell round trip between kills is the staggered case `soak` already covers.
ql_kill() {
  local v names=()
  for v in "$@"; do names+=("$(cname "$v")"); done
  echo "  killing at once: $*"
  "$DOCKER" kill "${names[@]}" >/dev/null 2>&1
}

ql_revive() {
  local v
  echo "  reviving: $*"
  for v in "$@"; do compose up -d "$v" >/dev/null 2>&1; done
}

# Poll until the HOME holds a live connection to all `want` followers.
#
# This is the arms' real precondition and a successful write is not a substitute for it: with q=2
# of 4, the shard commits while two followers are still down, so "it wrote" cannot distinguish a
# whole fleet from a half one. Asking the primary how many of its shippers are connected does.
#
# Polling rather than sleeping: a revived node has to boot, start listening, and be reconnected to
# on the shipper's 500 ms backoff, and how long that takes is exactly what a fixed sleep gets
# wrong.
ql_wait_connected() {
  local node=$1 want=$2 tries=0 have
  while :; do
    have=$(rpc "$node" 'IO.puts(Enum.count(Fathom.Shard.Replication.Fleet.shippers(), &Fathom.Shard.Replication.Shipper.connected?/1))')
    is_num "$have" && [ "$have" -ge "$want" ] && { echo "  $node connected to $have/$want followers after ${tries}s"; return 0; }
    tries=$((tries + 1))
    [ "$tries" -gt 180 ] && { echo "  *** $node still connected to only ${have:-?}/$want followers after ${tries}s"; return 1; }
    sleep 1
  done
}

# Poll until the shard commits again — service restored, as distinct from the fleet being whole.
ql_wait_writable() {
  local shard=$1 tries=0
  until sql "$shard" "SELECT 1" >/dev/null 2>&1 &&
        sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', 0)" >/dev/null 2>&1; do
    tries=$((tries + 1))
    [ "$tries" -gt 120 ] && { echo "  still not writable after $tries tries"; return 1; }
    sleep 1
  done
  echo "  writable again after ${tries}s"
}

# `count` writes, timed, appending the seqs that were ACKED to `ack_file`. Sets QL_OK / QL_FAIL /
# QL_MAX_MS. Classification is `sql`'s, which checks the HTTP status AND the per-statement result —
# a FILO_NO_QUORUM must never be scored as a success because only one of the two was read.
ql_burst() {
  local shard=$1 count=$2 first=$3 ack_file=$4
  local i seq t0 t1 ms
  QL_OK=0; QL_FAIL=0; QL_MAX_MS=0
  for i in $(seq 0 $((count - 1))); do
    seq=$(( first + i ))
    t0=$(now_ms)
    if sql "$shard" "INSERT INTO kv (tenant, seq) VALUES ('$shard', $seq)" >/dev/null 2>&1; then
      t1=$(now_ms)
      QL_OK=$((QL_OK + 1)); echo "$seq" >> "$ack_file"
    else
      t1=$(now_ms)
      QL_FAIL=$((QL_FAIL + 1))
    fi
    ms=$(( t1 - t0 ))
    [ "$ms" -gt "$QL_MAX_MS" ] && QL_MAX_MS=$ms
  done
}

# Rows matching <seq> in the shard's DURABLE OBJECT (not any node's local file). `-1` on any
# failure to determine, so "could not read it" can never be mistaken for "the row is not there" —
# which is the answer the whole scenario turns on.
rpo_object_count() {
  local shard=$1 node=$2 seq=$3
  rpc "$node" "
    tmp = \"/tmp/rpo_probe_\" <> Integer.to_string(:erlang.unique_integer([:positive])) <> \".db\"
    out =
      case Fathom.Shard.Storage.pull(\"$shard\", tmp) do
        {:ok, _} ->
          case Fathom.Shard.Connection.open(tmp) do
            {:ok, c} ->
              r = case Fathom.Shard.Connection.query(c, \"SELECT count(*) FROM kv WHERE seq = $seq\", []) do
                    {:ok, %{rows: [[n]]}} -> n
                    _ -> -1
                  end
              Fathom.Shard.Connection.close(c)
              r
            _ -> -1
          end
        {:absent, _} -> 0
        _ -> -1
      end
    Enum.each([\"\", \"-wal\", \"-shm\"], fn s -> File.rm(tmp <> s) end)
    IO.puts(out)"
}

# -- hotspots: real-traffic hot-spot detection (Phase-2 §B) --------------------
# Drive Zipf-skewed REAL Hrana traffic (through the LB, so the subdomain hashes to a
# node exactly as in prod), then read Fathom.ShardLoad.top per node via the release
# RPC. This is the non-synthetic confirmation of `mix fathom.scale --hotspots`: does
# the shipped read API recover the hot head under real wire traffic? Needs SHARD_LOAD
# on (set in docker-compose's fathom-env).
cmd_hotspots() {
  local shards=${1:-200} secs=${2:-60} zexp=${3:-1.1} workers=${4:-24}
  echo "hotspots: ${secs}s of Zipf(s=$zexp) REAL Hrana traffic over $shards shards via $workers workers (through the LB)"

  # Reset the per-node counters so this run's rates aren't polluted by earlier traffic.
  local n
  for n in "${NODES[@]}"; do
    compose exec -T "$n" /app/bin/fathom rpc 'Fathom.ShardLoad.reset()' >/dev/null 2>&1
  done

  # A pool of Zipf-drawn shard ids (hot_1 hottest). python3 is already a dep (now_ms).
  local targets; targets=$(mktemp)
  /usr/bin/python3 - "$shards" "$zexp" > "$targets" <<'PY'
import sys, random, bisect
n=int(sys.argv[1]); s=float(sys.argv[2])
w=[1.0/(k**s) for k in range(1,n+1)]; tot=sum(w)
cum=[]; c=0.0
for x in w: c+=x/tot; cum.append(c)
for _ in range(300000):
    print(f"hot_{bisect.bisect_left(cum, random.random())+1}")
PY

  # `workers` background loops, each firing sql on every workers-th target line until
  # the deadline. Each sql is a real open->execute(SELECT 1)->close Hrana stream.
  local deadline=$(( $(now_ms) + secs * 1000 ))
  local ackdir; ackdir=$(mktemp -d)
  local w
  for w in $(seq 1 "$workers"); do
    (
      awk -v off="$w" -v step="$workers" 'NR % step == (off % step)' "$targets" | while read -r shard; do
        [ "$(now_ms)" -lt "$deadline" ] || break
        sql "$shard" "SELECT 1" >/dev/null 2>&1 && echo 1 >> "$ackdir/$w"
      done
    ) &
  done
  wait

  local total=0
  for w in $(seq 1 "$workers"); do
    [ -f "$ackdir/$w" ] && total=$(( total + $(wc -l < "$ackdir/$w") ))
  done
  local elapsed=$(( secs ))
  echo "drove ~$total successful requests (~$(( total / (elapsed>0?elapsed:1) )) req/s through the LB)"

  # Read the top shards each node saw, merge, and score recovery of the Zipf head.
  local dump; dump=$(mktemp)
  for n in "${NODES[@]}"; do
    echo "== $n =="
    compose exec -T "$n" /app/bin/fathom rpc \
      'Fathom.ShardLoad.top(20, :queries) |> Enum.map(fn m -> {m.shard_id, m.queries} end) |> inspect(limit: :infinity) |> IO.puts' \
      | tee -a "$dump"
  done

  echo "--- merged hot set + Zipf-head recovery ---"
  /usr/bin/python3 - "$dump" <<'PY'
import sys, re
pairs=[]
for line in open(sys.argv[1]):
    for sid, q in re.findall(r'\{"(hot_\d+)",\s*(\d+)\}', line):
        pairs.append((sid, int(q)))
pairs.sort(key=lambda p: -p[1])
top=pairs[:15]
print("  rank  shard      queries")
for i,(sid,q) in enumerate(top,1):
    print(f"  {i:>4}  {sid:<9}  {q}")
# Recall of the true Zipf head: of the observed top-K, how many are hot_1..hot_K.
for K in (5,10,20):
    obs={s for s,_ in pairs[:K]}
    true={f"hot_{k}" for k in range(1,K+1)}
    hit=len(obs & true)
    print(f"  top-{K} Zipf-head recall: {hit}/{K} = {hit/K:.2f}")
PY
  rm -rf "$targets" "$ackdir" "$dump"
}

# -- rebalance: the Phase-2 B1 handoff, live end to end ------------------------
# Drives load on a shard, shows the reporter detected it, then executes the safe handoff
# to another node — pin + render the exception map, RELOAD the LB (flip), drain the source
# (release the lease), and prove the shard is now served by the target. The steps are
# host-orchestrated here because a fathom container can't reach the nginx container to
# reload; in a deployment where it can (`LB_RELOAD_CMD`), the HandoffJob runs the same
# sequence itself. Ordering is the safety: flip BEFORE drain, so the source doesn't
# re-acquire (the {owner,epoch} lease blocks a double-write regardless).
cmd_rebalance() {
  local shard=${1:-acme} secs=${2:-18}
  seed "$shard" >/dev/null
  echo "rebalance: driving ${secs}s of load on '$shard', then handing it off + reloading the LB"

  local deadline=$(( $(now_ms) + secs * 1000 )) w
  for w in 1 2 3 4 5 6; do
    ( while [ "$(now_ms)" -lt "$deadline" ]; do sql "$shard" "SELECT 1" >/dev/null 2>&1; done ) &
  done
  wait

  echo "--- detection: Fathom.Rebalancer.LoadSamples (published to Postgres) ---"
  rpc fathom1 "Fathom.Rebalancer.LoadSamples.latest_per_shard(60_000) |> Enum.filter(&(&1.q_per_s > 3)) |> Enum.sort_by(&(-&1.q_per_s)) |> Enum.take(5) |> Enum.map(fn s -> {s.shard_id, s.node_key, Float.round(s.q_per_s, 1)} end) |> inspect() |> IO.puts()"

  local from; from=$(cmd_owner "$shard" || echo "?")
  local to; to=$(other_node "$from")
  echo "  '$shard' is on $from → handing off to $to"

  # 1. Pin + render the exception map (the app writes it to the shared lb-runtime dir).
  rpc fathom1 "Fathom.Rebalancer.Overrides.pin(\"$shard\", \"$to\", reason: \"demo\"); Fathom.Rebalancer.LbApply.apply!()" >/dev/null
  echo "  pinned $shard → $to; exception map rendered:"
  rpc fathom1 "Fathom.Rebalancer.LbMap.current() |> IO.puts()" | grep -E "$shard|fathom_pin_$to" | sed 's/^/    /'

  # 2. Flip: the lb-reloader sidecar reloads nginx on the map change (no host bridge);
  # give it a moment to apply before draining, so the source stops taking new traffic.
  echo "  waiting for the lb-reloader sidecar to apply the flip ..."
  sleep 3

  # 3. Drain the source so it releases the lease (flip-first means it finishes fast).
  echo "  draining $shard on $from ..."
  rpc "$from" "Fathom.Shards.drain(\"$shard\", 10_000) |> inspect() |> IO.puts()" | sed 's/^/    drain: /'

  # 4. A request now routes to the target, which acquires the freed lease and serves.
  #
  # POLLED WITH A DEADLINE, and the request's outcome is KEPT. This used to be one `sql ...
  # >/dev/null 2>&1`, a `sleep 1`, and a single `cmd_owner` read — so any slowdown in the target's
  # cold open read as a failed handoff whether or not the move landed a second later, and the one
  # fact that would tell those apart (did the request even succeed?) was discarded.
  #
  # That cost real time on 2026-08-13: two failures were attributed to the A2 promote/recover gates
  # — which do add an object HEAD, a peer-query round and possibly a pull to the target's open —
  # and the follow-up could not reproduce it in 12 further runs. "Moved late" and "never moved" have
  # to be distinguishable from the output, or the next person re-runs that investigation.
  local now_owner="?" http="" waited=0
  while [ "$waited" -lt 20 ]; do
    http=$(hrana_status "$shard" "SELECT 1")
    now_owner=$(cmd_owner "$shard" || echo "?")
    [ "$now_owner" = "$to" ] && break
    sleep 2
    waited=$(( waited + 2 ))
  done

  echo "  handoff observed after ${waited}s (last request: HTTP ${http:-none})"
  # Isolation must still hold after the move.
  local foreign; foreign=$(sql "$shard" "SELECT count(*) FROM kv WHERE tenant <> '$shard'" | val 2>/dev/null)

  echo "  '$shard' now served by: $now_owner (was $from, pinned to $to)"
  if [ "$now_owner" = "$to" ] && [ "${foreign:-0}" = "0" ]; then
    echo "rebalance: OK — $shard moved $from → $to, isolation intact"
  elif [ "$now_owner" != "$to" ]; then
    # Say WHICH failure this is. The request's status separates the two, and they want different
    # investigations: a 200 means the fleet is healthy and the shard simply is not where the pin
    # says, while a non-200 or ERR means the target could not serve at all and the handoff is a
    # symptom rather than the cause.
    echo "rebalance: owner=$now_owner (expected $to) after ${waited}s, last request HTTP ${http:-none}"

    if [ "$http" = "200" ]; then
      # A 200 does NOT mean the pin was honoured. nginx fails over passively, so a DEAD target
      # yields a healthy 200 from some other backend and the shard simply never moves — which is
      # what this branch printed when the case was first tested, while pointing at the LB map.
      # Check the target is alive BEFORE reading anything into the exception map.
      echo "  the fleet SERVED the shard, but from $now_owner rather than the pinned $to."
      if [ "$(compose ps -a --status running --services 2>/dev/null | grep -cx "$to")" = "1" ]; then
        echo "  $to is running, so the pin or the drain did not take:"
        echo "    rpc fathom1 'Fathom.Rebalancer.LbMap.current() |> IO.puts()'   + the lb-reloader"
      else
        echo "  *** $to IS NOT RUNNING — nginx failed over to $now_owner and returned 200 anyway."
        echo "      That is the whole failure; the handoff never had a target. compose logs $to"
      fi
    else
      echo "  the target never served it. Check that $to is actually running (./chaos.sh up now"
      echo "  fails on an incomplete fleet) and: compose logs --since 5m $to"
    fi

    return 1
  else
    echo "rebalance: owner=$now_owner, but ISOLATION LEAKED: foreign=$foreign"
    return 1
  fi
}

# -- tpcb / tpcc: remote-client TPC over the real network through the LB --------
# The realism layer for the TPC benchmarks (docs/tpc-benchmark-plan.md Phase 4): a real
# libSQL/Hrana client (tpc_driver.py stdlib, or the Filo.Client tpc_driver.exs via TPC_DRIVER=elixir)
# drives the workload statement-by-statement
# on held streams through the LB — the true remote-client path the in-process loopback gate
# (mix fathom.wire_bench / mix fathom.tpcc) cannot reach. Recorded-only; results go to
# docs/reviews/. NOTE: the rig is single-host, so client→LB is loopback — the realism is the real
# nginx LB hop + prod-release node (Bandit/Filo) + S3(MinIO)-backed storage, not a WAN RTT.
# Driver selection: `python` (default; dep-free stdlib) or `elixir` (the Filo.Client driver — one
# lightweight BEAM process per client instead of one python OS thread, so one box models far more
# concurrent clients). Both cover rtt / tpcb / tpcc.
TPC_DRIVER=${TPC_DRIVER:-python}

# Where the elixir driver runs: `host` (default) or `container` — in-network via `compose run
# driver`, so one driver holds far more concurrent streams than the host port-forwarder allows
# (colima's forwarder dies ~1k conns). Build the image first: `chaos.sh build-driver`. In-network
# the LB is a service name, so the container drives $LB_NET (http://lb), not the host's $LB.
TPC_NET=${TPC_NET:-host}
LB_NET=${LB_NET:-http://lb}

# Compile the elixir driver's Mix.install deps once, before any captured run (Mix.install prints
# compile logs to stdout on a cold cache — warming here keeps the captures below clean). The compile
# happens even if the LB is down, since it precedes the connect. Host-elixir only — the container
# image is prewarmed at build.
tpc_prewarm() {
  { [ "$TPC_DRIVER" = elixir ] && [ "$TPC_NET" != container ]; } || return 0
  echo "  compiling the elixir tpc driver (Mix.install, first run only) ..." >&2
  elixir tpc_driver.exs rtt --lb "$LB" --domain "$DOMAIN" --shard prewarm --samples 1 >/dev/null 2>&1 || true
}

# TPC_AUTH=required (expert review 2026-10-29 #18): the PROD auth posture on the load path. Every p99
# in docs/reviews/ was taken with HRANA_AUTH=disabled, so none included token verification, the
# revocation-floor lookup (cold on a node's first sight of a shard: the unbounded S3 read-through of
# review #20), or the per-statement version/expiry re-check. With the variable set, tpc_run mints one
# token per tenant the run will open (the real issuance path, Fathom.HranaAuth.token_for/1, on fathom1)
# and the driver sends it as the libSQL authToken. Bring the fleet up with the same variable so
# docker-compose.auth.yml puts the nodes on HRANA_AUTH=required.
#
# The preflight asserts the posture instead of trusting it: a run that sends tokens to nodes that
# ignore them measures nothing, and a run that sends none to nodes that need them fails in a way that
# reads like a fleet error. Messages go to fd 3 (the callers silence stderr).
tpc_auth_preflight() {
  local mode code
  [ "$TPC_DRIVER" = elixir ] || { echo "TPC_AUTH=required needs TPC_DRIVER=elixir (the python driver sends no token)" >&3; return 1; }
  mode=$(rpc "${NODES[0]}" 'IO.puts(Application.get_env(:fathom, :hrana_auth))' | tr -d '\r\n ')
  if [ "$mode" != required ]; then
    echo "TPC_AUTH=required, but ${NODES[0]} reports hrana_auth=${mode:-unreadable}: bring the fleet up with the same variable (TPC_AUTH=required ./chaos.sh up) so docker-compose.auth.yml applies" >&3
    return 1
  fi
  # An unauthenticated stream open through the LB must be refused. SELECT 1 opens a stream; a bare
  # `close` would not reach the authorize step.
  code=$(curl -sS -o /dev/null -w '%{http_code}' --max-time 8 -X POST "$LB/v2/pipeline" \
    -H "Host: authprobe.$DOMAIN" -H "Content-Type: application/json" \
    -d "$(pipeline_body 'SELECT 1')" 2>/dev/null || echo ERR)
  [ "$code" = 401 ] || { echo "TPC_AUTH=required, but a request with no token through the LB answered HTTP $code, not 401: auth is not enforced on this path, so the run would not exercise it" >&3; return 1; }
}

# tpc_mint_tokens <mode> [driver flags...]: mint one token per tenant shard the driver run will open,
# on the first node, into ./tpc-auth/<file> (tab-separated `<shard id>\t<token>`). The shard ids follow
# the driver's own authority rule (tpc_driver.exs `authority/2`): tpcb and rtt use `<shard>_<i>` when
# there is more than one client and the bare `<shard>` for one; oneshot-fleet always `<shard>_<i>`; rtt
# opens only tenant 0. Sets TPC_TOK_HOST (to delete after the run) and TPC_TOK_DRIVER (the same file as
# the driver sees it: /tpc-auth/... in the container, the host path otherwise). It fails unless every
# token was written.
tpc_mint_tokens() {
  local mode=$1 shard=tpc clients=8 count single=0 name expr got
  shift
  while [ $# -gt 0 ]; do
    case $1 in
      --shard) shard=${2:-$shard}; shift ;;
      --clients) clients=${2:-$clients}; shift ;;
    esac
    shift
  done
  case $mode in
    rtt) count=1; [ "$clients" -gt 1 ] || single=1 ;;
    tpcb) count=$clients; [ "$clients" -gt 1 ] || single=1 ;;
    oneshot-fleet) count=$clients ;;
    *) echo "TPC_AUTH=required: the driver mode '$mode' has no token support (rtt|tpcb|oneshot-fleet only)" >&3; return 1 ;;
  esac
  expr=$(cat <<EOF
labels = if $single == 1, do: ["$shard"], else: for(i <- 0..$((count - 1)), do: "${shard}_#{i}")
Enum.each(labels, fn l -> {:ok, t} = Fathom.HranaAuth.token_for(l); IO.puts(l <> "\t" <> t) end)
EOF
)
  mkdir -p tpc-auth
  name="t$(date +%s)-$$-$RANDOM.tsv"
  TPC_TOK_HOST="tpc-auth/$name"
  rpc "${NODES[0]}" "$expr" | grep "$(printf '\t')" > "$TPC_TOK_HOST"
  got=$(wc -l < "$TPC_TOK_HOST" | tr -d ' ')
  if [ "$got" != "$count" ]; then
    echo "TPC_AUTH=required: minted $got of $count tokens on ${NODES[0]} (Fathom.HranaAuth.token_for/1; is hrana_auth configured with a signing secret?)" >&3
    rm -f "$TPC_TOK_HOST"
    return 1
  fi
  if [ "$TPC_NET" = container ]; then TPC_TOK_DRIVER="/tpc-auth/$name"; else TPC_TOK_DRIVER="$PWD/tpc-auth/$name"; fi
}

# tpc_restart_later <node> <after_s>: `compose restart` <node> after <after_s> seconds, with wall-clock
# stamps (the same clock as the driver JSON's t0_wall_ms and per-second p99 series) so the restart
# can be lined up with the slow seconds. A graceful restart: SIGTERM, flush within -t seconds, the
# container (and its fixed address) is reused. rpc-pinned settings on that node (rebalancer off,
# idle-drop frozen) revert to the boot values, which is part of what a real restart does.
tpc_restart_later() {
  local node=$1 after_s=$2 t0 t1
  sleep "$after_s"
  t0=$(now_ms)
  echo "  [restart] $node: compose restart issued at wall_ms=$t0 (driver start +${after_s}s)" >&3
  if compose restart -t "${TPC_RESTART_GRACE_S:-30}" "$node" >/dev/null 2>&1; then
    t1=$(now_ms)
    echo "  [restart] $node: back at wall_ms=$t1 ($((t1 - t0)) ms)" >&3
  else
    echo "  [restart] $node: compose restart FAILED (is '$node' a rig node?)" >&3
  fi
}

# Dispatch one driver run. tpc_run OWNS the --lb (the host $LB, or the in-network service name for a
# containerized driver), so callers pass only the mode + workload flags. For elixir, keep only the
# final JSON line — insurance against Mix.install / compose chatter on a cold cache.
#
# Two opt-in additions, both off by default: TPC_AUTH=required (tokens, above) and TPC_RESTART_NODE
# (+ TPC_RESTART_AT_S, default 60; TPC_RESTART_GRACE_S, default 30): restart that node mid-run during
# a tpcb / oneshot-fleet driver run. Combine with TPC_TAIL_ARMS=open and one run so there is ONE
# restart: every matching driver run triggers its own.
tpc_run() { # tpc_run <mode> [flags...]
  local mode=$1 rc restart_pid="" t_start
  shift
  local tok=()
  TPC_TOK_HOST=""
  if [ "${TPC_AUTH:-}" = required ]; then
    tpc_auth_preflight && tpc_mint_tokens "$mode" "$@" || return 1
    tok=(--tokens-file "$TPC_TOK_DRIVER")
  fi
  t_start=$SECONDS
  if [ -n "${TPC_RESTART_NODE:-}" ] && { [ "$mode" = tpcb ] || [ "$mode" = oneshot-fleet ]; }; then
    # stdout to /dev/null: the caller captures this function's stdout with $(...), which would
    # otherwise wait for the background sleep to exit.
    tpc_restart_later "$TPC_RESTART_NODE" "${TPC_RESTART_AT_S:-60}" >/dev/null &
    restart_pid=$!
  fi
  if [ "$TPC_DRIVER" = elixir ]; then
    if [ "$TPC_NET" = container ]; then
      compose run --rm -T driver "$mode" --lb "$LB_NET" "$@" ${tok[@]+"${tok[@]}"} | grep -E '^\{.*\}$' | tail -1
    else
      elixir tpc_driver.exs "$mode" --lb "$LB" "$@" ${tok[@]+"${tok[@]}"} | grep -E '^\{.*\}$' | tail -1
    fi
  else
    python3 tpc_driver.py "$mode" --lb "$LB" "$@"
  fi
  rc=$?
  if [ -n "$restart_pid" ]; then
    if [ $(( SECONDS - t_start )) -lt "${TPC_RESTART_AT_S:-60}" ]; then
      # The run ended before the restart was due: a restart now would hit an idle fleet, and the run
      # would not have crossed one.
      pkill -P "$restart_pid" 2>/dev/null   # its `sleep`, or it lingers holding the terminal
      kill "$restart_pid" 2>/dev/null
      echo "  [restart] the driver run ended before TPC_RESTART_AT_S=${TPC_RESTART_AT_S:-60}; NO restart happened during it (lower TPC_RESTART_AT_S or lengthen the run)" >&3
    else
      wait "$restart_pid"
    fi
  fi
  [ -z "$TPC_TOK_HOST" ] || rm -f "$TPC_TOK_HOST"
  return $rc
}

cmd_tpcb() {
  local shards=${1:-8} txns=${2:-4000} accounts=${3:-10000}
  echo "tpcb: RTT probe + $shards tenant shards × TPC-B writes through the LB (remote client, $TPC_DRIVER driver)" >&2
  tpc_prewarm
  tpc_run rtt --domain "$DOMAIN" --shard tpcb_rtt --samples 200
  tpc_run tpcb --domain "$DOMAIN" --shard tpcb \
    --txns "$txns" --clients "$shards" --accounts "$accounts"
}

cmd_tpcc() {
  local max_w=${1:-5} threads=${2:-8} txns=${3:-2000} scale=${4:-0.02}
  echo "tpcc: W=1..$max_w sweep, $threads threads, $txns txns/W, scale $scale — remote client through the LB ($TPC_DRIVER driver)" >&2
  tpc_prewarm
  tpc_run tpcc --domain "$DOMAIN" \
    --max-w "$max_w" --threads "$threads" --txns "$txns" --scale "$scale"
}

# -- density: multi-node fleet shard density (the fathom counterpart to turso_density.sh) --
# sqld holds every namespace resident in ONE process (~17 KiB/ns, degrading create rate);
# fathom spreads shards across the fleet via the LB keyspace-partition, so each node pays
# only for its ACTIVE working set (idle shards flush to MinIO, 0 resident) and capacity is
# horizontally additive. This mints N novel shards through the LB — the consistent hash
# spreads d_1..d_N across the nodes — then reads per node the coordinators held (the
# partition) and BEAM/RSS memory (the per-shard cost), showing the fleet holds ~N total,
# ~N/nodes each, at the single-node per-shard cost with no per-node degradation.
cmd_density() {
  local shards=${1:-6000} workers=${2:-24}
  local ncount=${#NODES[@]}
  echo "density: minting $shards novel shards through the LB across $ncount nodes ($workers workers) ..."

  local n i
  # New coordinators must outlive the read: the rig idle-drop is 20s and a coordinator
  # freezes idle_ms at init (Fathom.Shard init reads it once), so raise it BEFORE minting.
  # Quiet the rebalancer so no handoff moves a shard off its hash-home node — that would blur
  # the partition-evenness we're measuring. And lift the production `max_open_shards` soft cap
  # (else a node near the cap starts LRU-evicting idle shards and we'd measure eviction churn,
  # not raw density) — set it to N so no partition skew can hit it. All restored at the end.
  for n in "${NODES[@]}"; do
    rpc "$n" "Application.put_env(:fathom, :shard_idle_ms, 900_000); Application.put_env(:fathom, :rebalancer_enabled, false); Application.put_env(:fathom, :max_open_shards, $shards)" >/dev/null
  done

  # One round-trip per node -> "coordinators beam_bytes rss_kb". GC every process first so
  # :erlang.memory(:total) reflects LIVE memory, not un-collected garbage (which otherwise
  # makes the per-shard BEAM cost lumpy across nodes by GC timing, not real variance).
  _dsample() {
    rpc "$1" 'Enum.each(Process.list(), fn p -> :erlang.garbage_collect(p) end); rss = (case File.read("/proc/self/status") do {:ok, s} -> (Regex.run(~r/VmRSS:\s+(\d+)/, s, capture: :all_but_first) || ["0"]) |> hd(); _ -> "0" end); IO.puts("#{Registry.count(Fathom.ShardRegistry)} #{:erlang.memory(:total)} #{rss}")'
  }

  local -a bc bm br   # baseline per node: coordinators, BEAM bytes, RSS kB
  i=0
  for n in "${NODES[@]}"; do
    read -r bc[$i] bm[$i] br[$i] <<< "$(_dsample "$n")"
    i=$((i + 1))
  done

  # Mint: SELECT 1 needs no table; each is a real cold-open (create the file + acquire the
  # lease in MinIO) on the node the LB hashes d_<i>.<domain> to. Workers stride the id space.
  local start_ms; start_ms=$(now_ms)
  local w
  for w in $(seq 1 "$workers"); do
    ( local j=$w; while [ "$j" -le "$shards" ]; do sql "d_$j" "SELECT 1" >/dev/null 2>&1; j=$((j + workers)); done ) &
  done
  wait
  local mint_ms=$(( $(now_ms) - start_ms )); [ "$mint_ms" -gt 0 ] || mint_ms=1
  echo "minted in ${mint_ms}ms (~$(( shards * 1000 / mint_ms )) shards/s through the LB)"
  echo ""

  # Read back: the partition (coordinators held) + the cost (BEAM/RSS delta) per node.
  printf "  %-9s %8s %11s %10s %11s\n" node held "BEAM MB" "KiB/shd" "RSS MB"
  local th=0 tbeam=0 trss=0 minh=-1 maxh=-1
  i=0
  for n in "${NODES[@]}"; do
    local ac am ar held dbeam drss perkib
    read -r ac am ar <<< "$(_dsample "$n")"
    held=$(( ac - bc[i] )); dbeam=$(( am - bm[i] )); drss=$(( ar - br[i] ))
    if [ "$held" -gt 0 ]; then perkib=$(( dbeam / 1024 / held )); else perkib=0; fi
    printf "  %-9s %8d %11s %10d %11s\n" "$n" "$held" \
      "$(awk -v x="$dbeam" 'BEGIN{printf "%.1f", x/1048576}')" "$perkib" \
      "$(awk -v x="$drss" 'BEGIN{printf "%.1f", x/1024}')"
    th=$(( th + held )); tbeam=$(( tbeam + dbeam )); trss=$(( trss + drss ))
    if [ "$minh" -lt 0 ] || [ "$held" -lt "$minh" ]; then minh=$held; fi
    if [ "$maxh" -lt 0 ] || [ "$held" -gt "$maxh" ]; then maxh=$held; fi
    i=$((i + 1))
  done

  echo ""
  local ideal=$(( shards / ncount )) avgkib=0
  [ "$th" -gt 0 ] && avgkib=$(( tbeam / 1024 / th ))
  echo "  partition:  $th shards held across $ncount nodes (minted $shards); ideal ~$ideal/node,"
  echo "              observed min $minh / max $maxh (spread $(awk -v a="$maxh" -v b="$minh" 'BEGIN{printf "%.2f", (b>0)?a/b:0}')x, 1.00 = perfect)"
  echo "  cost:       ~$avgkib KiB/shard resident (BEAM Δ); fleet RSS Δ $(awk -v x="$trss" 'BEGIN{printf "%.0f", x/1024}') MB"
  echo "  fleet:      capacity = nodes × per-node working set; idle shards flush to MinIO (0 resident)."
  echo "              vs sqld (every namespace resident in one process): fathom's resident cost tracks"
  echo "              the ACTIVE set and scales out by adding nodes, not by growing one process."

  # Restore rig defaults (already-minted coordinators keep their frozen idle and drop on
  # their own; this un-freezes future opens, re-arms the rebalancer, re-instates the cap).
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :shard_idle_ms, 20_000); Application.put_env(:fathom, :rebalancer_enabled, true); Application.put_env(:fathom, :max_open_shards, 10_000)' >/dev/null
  done
  unset -f _dsample
}

# -- served: the fd-bound SERVED ceiling — how many shards a node holds under a LIVE connection
# `density` above measures the warm-resident *floor* (idle coordinators, ~16 KiB, memory-bound).
# This measures the *served* ceiling: a held exqlite connection per shard (~1 fd, ~220 KiB — an
# order of magnitude over the idle floor), driven under a query pass. It is **fd-bound**, so the
# container nofile must be raised (docker-compose sets soft 65536; the default 1024 caps a node at
# ~940). Opens node-scoped ids *locally* per node (not via the LB — the served ceiling is a per-node
# property; the LB partition is what `density` measures). Each node holds `per` connections at once,
# concurrently, so the fleet holds `nodes × per` live connections simultaneously.
cmd_served() {
  local per=${1:-10000}
  local ncount=${#NODES[@]}
  echo "served: holding $per shards under a LIVE connection on each of $ncount nodes (fleet $(( per * ncount ))) ..."
  echo "  fd-bound: ~1 fd + ~220 KiB per held connection. Needs container nofile raised — compose sets"
  echo "  soft 65536; the default 1024 caps a node at ~940. (Idle-floor density is \`chaos.sh density\`.)"
  local n
  # Lift the cap + idle + rebalancer for the run (the held set is all busy, so the soft cap can't
  # evict to make room — it would 503; raise it above `per`). Restored at the end.
  for n in "${NODES[@]}"; do
    rpc "$n" "Application.put_env(:fathom, :max_open_shards, $(( per + 5000 ))); Application.put_env(:fathom, :shard_idle_ms, 900_000); Application.put_env(:fathom, :rebalancer_enabled, false)" >/dev/null
  done

  # Per node: open `per` node-scoped shards each holding a live connection until (op or the fd wall),
  # GC, sample RSS/fds, run one query pass over all held connections (throughput), then release. The
  # id prefix is the sanitised node name so no two nodes ever contend for the same lease.
  local expr
expr=$(cat <<'ELIXIR'
base_rss = (File.read!("/proc/self/status") |> then(fn s -> [x] = Regex.run(~r/VmRSS:\s+(\d+)/, s, capture: :all_but_first); String.to_integer(x) end)); base_fds = length(File.ls!("/proc/self/fd")); pref = "srv" <> String.replace(Atom.to_string(node()), ~r/[^a-z0-9]/, "") <> "_"; {open_us, {op, hs}} = :timer.tc(fn -> Enum.reduce_while(1..__PER__, {0, []}, fn i, {c, a} -> id = pref <> Integer.to_string(i); r = (try do (with {:ok, p, rf, pa} <- Fathom.Shards.checkout(id), {:ok, cn} <- Fathom.Shard.Connection.open(pa), {:ok, _} <- Fathom.Shard.Connection.query(cn, "SELECT 1", []), do: {:ok, {p, rf, cn}}) rescue e -> {:error, e} catch :exit, x -> {:error, x} end); case r do {:ok, h} -> {:cont, {c + 1, [h | a]}}; _ -> {:halt, {c, a}} end end) end); open_rate = if open_us > 0, do: round(op * 1_000_000 / open_us), else: 0; :erlang.garbage_collect(); rss = (File.read!("/proc/self/status") |> then(fn s -> [x] = Regex.run(~r/VmRSS:\s+(\d+)/, s, capture: :all_but_first); String.to_integer(x) end)); fds = length(File.ls!("/proc/self/fd")); {qus, _} = :timer.tc(fn -> Enum.each(hs, fn {_, _, cn} -> Fathom.Shard.Connection.query(cn, "SELECT 1", []) end) end); Enum.each(hs, fn {p, rf, cn} -> Fathom.Shard.Connection.close(cn); Fathom.Shard.checkin(p, rf) end); qps = if qus > 0, do: round(op * 1_000_000 / qus), else: 0; IO.puts("opened=#{op} open_rate=#{open_rate} rss_per_shard_kb=#{div(rss - base_rss, max(op, 1))} fds_per_shard=#{Float.round((fds - base_fds) / max(op, 1), 2)} qps=#{qps}")
ELIXIR
)
  expr=${expr//__PER__/$per}

  local tmp; tmp=$(mktemp -d)
  for n in "${NODES[@]}"; do ( rpc "$n" "$expr" > "$tmp/$n" 2>&1 ) & done
  wait

  echo ""
  printf "  %-9s %8s %10s %9s %11s\n" node held "KiB/shd" "fds/shd" "q/s pass"
  local total=0 tqps=0
  for n in "${NODES[@]}"; do
    local line held perkib fdsp qps
    line=$(cat "$tmp/$n")
    held=$(printf '%s' "$line" | grep -o 'opened=[0-9]*' | cut -d= -f2); held=${held:-0}
    perkib=$(printf '%s' "$line" | grep -o 'rss_per_shard_kb=[0-9]*' | cut -d= -f2)
    fdsp=$(printf '%s' "$line" | grep -o 'fds_per_shard=[0-9.]*' | cut -d= -f2)
    qps=$(printf '%s' "$line" | grep -o 'qps=[0-9]*' | cut -d= -f2); qps=${qps:-0}
    if [ "$held" = "0" ]; then
      printf "  %-9s %8s  %s\n" "$n" "ERR" "$line"
    else
      printf "  %-9s %8d %10s %9s %11s\n" "$n" "$held" "${perkib:-?}" "${fdsp:-?}" "${qps:-?}"
    fi
    total=$(( total + held )); tqps=$(( tqps + qps ))
  done
  echo ""
  echo "  fleet:  $total shards held under a live connection at once, ~$tqps q/s aggregate on a query pass."
  echo "          Served cost ~220 KiB/shard (vs the ~16 KiB idle floor) at 1 fd/shard — memory-cheap,"
  echo "          fd-bound: raise container nofile to lift the per-node ceiling, add nodes to multiply."

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :max_open_shards, 10_000); Application.put_env(:fathom, :shard_idle_ms, 20_000); Application.put_env(:fathom, :rebalancer_enabled, true)' >/dev/null
  done
  rm -rf "$tmp"
}

# -- served-data: the served ceiling with REAL DATA per shard (page cache + WAL cost)
# `served` holds *empty* shards under a live connection (~220 KiB, 1 fd — a read-only handle). This
# seeds each shard with `rows` × `blob` bytes and holds it under a live connection while scanning the
# data, so the cost also carries SQLite's per-connection page cache (the pages read) and the WAL's
# `-wal`/`-shm` fds materialise (a WAL-active connection is 3 fds, not 1). It measures the one axis the
# empty runs don't: a shard actively serving real tenant data. Args: per (10000), rows (256), blob (1024).
cmd_served_data() {
  local per=${1:-10000} rows=${2:-256} blob=${3:-1024}
  local ncount=${#NODES[@]}
  local kib=$(( rows * blob / 1024 ))
  echo "served-data: $per shards/node (fleet $(( per * ncount ))), each seeded ${rows}×${blob}B (~${kib} KiB) + held under a live connection scanning the rows ..."
  echo "  (data-bearing: WAL-active = 3 fds/shard, so the fd ceiling is ~nofile/3; RSS carries the page cache)"
  local n
  for n in "${NODES[@]}"; do
    rpc "$n" "Application.put_env(:fathom, :max_open_shards, $(( per + 5000 ))); Application.put_env(:fathom, :shard_idle_ms, 900_000); Application.put_env(:fathom, :rebalancer_enabled, false)" >/dev/null
  done

  # Per node: open `per` node-scoped shards, DROP+CREATE a table, seed `rows` blobs, scan (warms the
  # page cache), hold the connection; then sample RSS/fds, run a scan pass (throughput on real data),
  # release. Node-scoped id prefix so no two nodes ever contend for the same lease.
  local expr
expr=$(cat <<'ELIXIR'
base_rss = (File.read!("/proc/self/status") |> then(fn s -> [x] = Regex.run(~r/VmRSS:\s+(\d+)/, s, capture: :all_but_first); String.to_integer(x) end)); base_fds = length(File.ls!("/proc/self/fd")); pref = "srvd" <> String.replace(Atom.to_string(node()), ~r/[^a-z0-9]/, "") <> "_"; seed_ddl = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < __ROWS__) INSERT INTO t (b) SELECT randomblob(__BLOB__) FROM c"; scan = "SELECT count(*), sum(length(b)) FROM t"; {open_us, {op, hs}} = :timer.tc(fn -> Enum.reduce_while(1..__PER__, {0, []}, fn i, {c, a} -> id = pref <> Integer.to_string(i); r = (try do (with {:ok, p, rf, pa} <- Fathom.Shards.checkout(id), {:ok, cn} <- Fathom.Shard.Connection.open(pa), :ok <- Fathom.Shard.Connection.exec(cn, "DROP TABLE IF EXISTS t"), :ok <- Fathom.Shard.Connection.exec(cn, "CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB)"), :ok <- Fathom.Shard.Connection.exec(cn, seed_ddl), {:ok, _} <- Fathom.Shard.Connection.query(cn, scan, []), do: {:ok, {p, rf, cn}}) rescue e -> {:error, e} catch :exit, x -> {:error, x} end); case r do {:ok, h} -> {:cont, {c + 1, [h | a]}}; _ -> {:halt, {c, a}} end end) end); open_rate = if open_us > 0, do: round(op * 1_000_000 / open_us), else: 0; :erlang.garbage_collect(); rss = (File.read!("/proc/self/status") |> then(fn s -> [x] = Regex.run(~r/VmRSS:\s+(\d+)/, s, capture: :all_but_first); String.to_integer(x) end)); fds = length(File.ls!("/proc/self/fd")); {qus, _} = :timer.tc(fn -> Enum.each(hs, fn {_, _, cn} -> Fathom.Shard.Connection.query(cn, scan, []) end) end); Enum.each(hs, fn {p, rf, cn} -> Fathom.Shard.Connection.close(cn); Fathom.Shard.checkin(p, rf) end); qps = if qus > 0, do: round(op * 1_000_000 / qus), else: 0; IO.puts("opened=#{op} open_rate=#{open_rate} rss_per_shard_kb=#{div(rss - base_rss, max(op, 1))} fds_per_shard=#{Float.round((fds - base_fds) / max(op, 1), 2)} qps=#{qps}")
ELIXIR
)
  expr=${expr//__PER__/$per}; expr=${expr//__ROWS__/$rows}; expr=${expr//__BLOB__/$blob}

  local tmp; tmp=$(mktemp -d)
  for n in "${NODES[@]}"; do ( rpc "$n" "$expr" > "$tmp/$n" 2>&1 ) & done
  wait

  echo ""
  printf "  %-9s %8s %10s %9s %11s\n" node held "KiB/shd" "fds/shd" "q/s scan"
  local total=0 tqps=0
  for n in "${NODES[@]}"; do
    local line held perkib fdsp qps
    line=$(cat "$tmp/$n")
    held=$(printf '%s' "$line" | grep -o 'opened=[0-9]*' | cut -d= -f2); held=${held:-0}
    perkib=$(printf '%s' "$line" | grep -o 'rss_per_shard_kb=[0-9]*' | cut -d= -f2)
    fdsp=$(printf '%s' "$line" | grep -o 'fds_per_shard=[0-9.]*' | cut -d= -f2)
    qps=$(printf '%s' "$line" | grep -o 'qps=[0-9]*' | cut -d= -f2); qps=${qps:-0}
    if [ "$held" = "0" ]; then
      printf "  %-9s %8s  %s\n" "$n" "ERR" "$line"
    else
      printf "  %-9s %8d %10s %9s %11s\n" "$n" "$held" "${perkib:-?}" "${fdsp:-?}" "${qps:-?}"
    fi
    total=$(( total + held )); tqps=$(( tqps + qps ))
  done
  echo ""
  echo "  fleet:  $total data-bearing shards (~${kib} KiB each) held under a live connection at once,"
  echo "          ~$tqps q/s aggregate scanning real rows. Data-bearing served cost = the connection"
  echo "          (~220 KiB) + SQLite page cache for the pages read + the WAL fds — so both RSS and"
  echo "          fds/shard rise vs empty served; still the ACTIVE working set, not total tenants."

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :max_open_shards, 10_000); Application.put_env(:fathom, :shard_idle_ms, 20_000); Application.put_env(:fathom, :rebalancer_enabled, true)' >/dev/null
  done
  rm -rf "$tmp"
}

# -- latency-cost: what an injected S3 RTT costs the two round-trip-bound paths ----------------
# `latency <ms>` INJECTS S3 latency (a toxiproxy knob the other scenarios lean on). This MEASURES
# what that latency costs the two paths whose wall-clock is S3-round-trip-bound (docs/benchmark-plan
# "Hot paths"): a **cold-open** (coordinator start → lease acquire + pull the .db from MinIO, ~1 RTT
# overlapped) and a **flush** (checkpoint → upload the .db → release, the durability write path via
# drain/2). It times both per node with NO latency (the loopback-MinIO floor) and again under an
# injected one-way RTT, so the delta isolates the S3 cost from the local work. This is the TPC Phase-4
# follow-on carried in docs/reviews/fleet-density-2026-07-10.md's Remaining Work.
#
# Method per node (node-scoped ids, so no two nodes ever contend for one lease; driven via rpc
# LOCALLY, bypassing the LB — cold-open/flush are per-node properties, not partition ones):
#   setup  : seed `samples` small shards (rows×blob) and drain each → bytes live in MinIO, local dropped.
#   measure: for each, TIME checkout (a genuine cold pull, blocks until the open completes), then a
#            dirty write + WriteCounter.bump (so the flush is write-gated ON — a clean shard skips the
#            upload), then TIME drain (flush upload + drop + release; re-arms the next cold pull).
# Small shards by default (~64 KiB) so the number reflects the RTT, not bulk transfer — raise rows/blob
# to fold in transfer cost. Cold-open should land near ~2× one-way + a few ms (scripts/benchmark_s3_sweep.sh).
cmd_latency_cost() {
  local ms=${1:-30} samples=${2:-12} rows=${3:-64} blob=${4:-1024}
  local ncount=${#NODES[@]}
  local kib=$(( rows * blob / 1024 ))
  echo "latency-cost: cold-open (pull) + flush (upload) cost per node — baseline vs ${ms}ms injected S3 RTT"
  echo "  ($samples shards/node, ~${kib} KiB each; cold-open ≈ ~2× one-way + a few ms — scripts/benchmark_s3_sweep.sh)"

  # Freeze idle-drop + quiet the rebalancer for the run so nothing drops or moves a shard mid-measure
  # (we drain explicitly; this is belt-and-suspenders). Restored at the end. Sample count is tiny, so
  # the production max_open_shards cap is never in play — left untouched.
  local n
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :shard_idle_ms, 900_000); Application.put_env(:fathom, :rebalancer_enabled, false)' >/dev/null
  done

  # SETUP (untimed, no latency): create the MinIO object each measure round will pull.
  local setup_expr
setup_expr=$(cat <<'ELIXIR'
pref = "lat" <> String.replace(Atom.to_string(node()), ~r/[^a-z0-9]/, "") <> "_"; seed = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < __ROWS__) INSERT INTO t (b) SELECT randomblob(__BLOB__) FROM c"; Enum.each(1..__N__, fn i -> id = pref <> Integer.to_string(i); {:ok, p, rf, pa} = Fathom.Shards.checkout(id); {:ok, cn} = Fathom.Shard.Connection.open(pa); Fathom.Shard.Connection.exec(cn, "DROP TABLE IF EXISTS t"); Fathom.Shard.Connection.exec(cn, "CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB)"); Fathom.Shard.Connection.exec(cn, seed); Fathom.Shard.Connection.close(cn); Fathom.Shard.WriteCounter.bump(id); Fathom.Shard.checkin(p, rf); Fathom.Shards.drain(id, 15_000) end); IO.puts("setup_ok=__N__")
ELIXIR
)
  setup_expr=${setup_expr//__N__/$samples}; setup_expr=${setup_expr//__ROWS__/$rows}; setup_expr=${setup_expr//__BLOB__/$blob}

  # MEASURE (timed): cold pull, then a bump-dirtied write, then drain — μs; median/min/max per node.
  local measure_expr
measure_expr=$(cat <<'ELIXIR'
pref = "lat" <> String.replace(Atom.to_string(node()), ~r/[^a-z0-9]/, "") <> "_"; {opens, flushes} = Enum.reduce(1..__N__, {[], []}, fn i, {os, fs} -> id = pref <> Integer.to_string(i); {ou, res} = :timer.tc(fn -> Fathom.Shards.checkout(id) end); case res do {:ok, p, rf, pa} -> {:ok, cn} = Fathom.Shard.Connection.open(pa); Fathom.Shard.Connection.exec(cn, "INSERT INTO t (b) VALUES (randomblob(__BLOB__))"); Fathom.Shard.Connection.close(cn); Fathom.Shard.WriteCounter.bump(id); Fathom.Shard.checkin(p, rf); {fu, _} = :timer.tc(fn -> Fathom.Shards.drain(id, 15_000) end); {[ou | os], [fu | fs]}; _ -> {os, fs} end end); p50 = fn l -> case Enum.sort(l) do [] -> 0; s -> Enum.at(s, div(length(s), 2)) end end; lo = fn l -> if l == [], do: 0, else: Enum.min(l) end; hi = fn l -> if l == [], do: 0, else: Enum.max(l) end; IO.puts("samples=#{length(opens)} open_p50=#{p50.(opens)} open_min=#{lo.(opens)} open_max=#{hi.(opens)} flush_p50=#{p50.(flushes)} flush_min=#{lo.(flushes)} flush_max=#{hi.(flushes)}")
ELIXIR
)
  measure_expr=${measure_expr//__N__/$samples}; measure_expr=${measure_expr//__BLOB__/$blob}

  echo ""
  echo "  setup: seeding $samples shards/node into MinIO (untimed) ..."
  local tmp; tmp=$(mktemp -d)
  for n in "${NODES[@]}"; do ( rpc "$n" "$setup_expr" > "$tmp/setup-$n" 2>&1 ) & done
  wait

  # baseline: no injected latency (loopback-MinIO floor)
  cmd_latency clear >/dev/null
  for n in "${NODES[@]}"; do ( rpc "$n" "$measure_expr" > "$tmp/base-$n" 2>&1 ) & done
  wait

  # injected: the requested one-way S3 RTT
  cmd_latency "$ms" >/dev/null
  for n in "${NODES[@]}"; do ( rpc "$n" "$measure_expr" > "$tmp/inj-$n" 2>&1 ) & done
  wait
  cmd_latency clear >/dev/null

  _lc_field() { printf '%s' "$1" | grep -o "$2=[0-9]*" | cut -d= -f2; }
  _lc_ms()    { awk -v x="${1:-0}" 'BEGIN{printf "%.1f", x/1000}'; }
  _lc_row() { # <label-file-prefix> -> print one table row per node, echo fleet sums via globals
    local phase=$1 n line held op omin omax fp fmin fmax
    for n in "${NODES[@]}"; do
      line=$(cat "$tmp/$phase-$n")
      held=$(_lc_field "$line" samples); held=${held:-0}
      if [ "$held" = "0" ]; then printf "  %-9s %8s  %s\n" "$n" "ERR" "$line"; continue; fi
      op=$(_lc_field "$line" open_p50); omin=$(_lc_field "$line" open_min); omax=$(_lc_field "$line" open_max)
      fp=$(_lc_field "$line" flush_p50); fmin=$(_lc_field "$line" flush_min); fmax=$(_lc_field "$line" flush_max)
      printf "  %-9s %8d %10s %14s %10s %14s\n" "$n" "$held" \
        "$(_lc_ms "$op")" "$(_lc_ms "$omin")–$(_lc_ms "$omax")" \
        "$(_lc_ms "$fp")" "$(_lc_ms "$fmin")–$(_lc_ms "$fmax")"
      _LC_OP_SUM=$(( _LC_OP_SUM + op )); _LC_FP_SUM=$(( _LC_FP_SUM + fp )); _LC_CNT=$(( _LC_CNT + 1 ))
    done
  }

  echo ""
  echo "  --- baseline (no injected latency — the loopback-MinIO floor) ---"
  printf "  %-9s %8s %10s %14s %10s %14s\n" node samples "open p50" "open rng(ms)" "flush p50" "flush rng(ms)"
  _LC_OP_SUM=0 _LC_FP_SUM=0 _LC_CNT=0; _lc_row base
  local base_open=0 base_flush=0
  [ "$_LC_CNT" -gt 0 ] && { base_open=$(( _LC_OP_SUM / _LC_CNT )); base_flush=$(( _LC_FP_SUM / _LC_CNT )); }

  echo ""
  echo "  --- injected (${ms}ms each way on every node's S3 path) ---"
  printf "  %-9s %8s %10s %14s %10s %14s\n" node samples "open p50" "open rng(ms)" "flush p50" "flush rng(ms)"
  _LC_OP_SUM=0 _LC_FP_SUM=0 _LC_CNT=0; _lc_row inj
  local inj_open=0 inj_flush=0
  [ "$_LC_CNT" -gt 0 ] && { inj_open=$(( _LC_OP_SUM / _LC_CNT )); inj_flush=$(( _LC_FP_SUM / _LC_CNT )); }

  echo ""
  local dopen=$(( inj_open - base_open )) dflush=$(( inj_flush - base_flush ))
  echo "  fleet (avg of per-node p50):"
  echo "    cold-open:  baseline $(_lc_ms "$base_open") ms → injected $(_lc_ms "$inj_open") ms  (Δ $(_lc_ms "$dopen") ms ≈ $(awk -v d="$dopen" -v m="$ms" 'BEGIN{printf "%.1f", (m>0)?d/1000.0/m:0}')× the ${ms}ms one-way)"
  echo "    flush:      baseline $(_lc_ms "$base_flush") ms → injected $(_lc_ms "$inj_flush") ms  (Δ $(_lc_ms "$dflush") ms ≈ $(awk -v d="$dflush" -v m="$ms" 'BEGIN{printf "%.1f", (m>0)?d/1000.0/m:0}')× the ${ms}ms one-way)"
  echo "    both paths are round-trip-bound: a cold-open overlaps lease+pull to ~1 RTT (≈2× one-way);"
  echo "    a flush uploads the .db then releases the lease. Injected latency adds RTTs, not local work."

  unset -f _lc_field _lc_ms _lc_row
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :shard_idle_ms, 20_000); Application.put_env(:fathom, :rebalancer_enabled, true)' >/dev/null
  done
  rm -rf "$tmp"
}

# -- tpc-fleet: multi-tenant TPC-B THROUGHPUT across the fleet — the throughput-across-nodes angle ----
# The 2026-07-10 tpc-run measured the real-stack *latency shape* (per-txn cost, the single-shard write
# convoy) and flagged that *throughput* isn't a single-shard number. This is the complement: drive many
# tenant shards — **one single-writer file each** (fathom's real model, no intra-shard convoy) — through
# the real LB so they partition across the nodes, sweep the tenant count, and read back BOTH the aggregate
# txn/s (throughput vs concurrency) AND the per-node distribution (the keyspace-partition carrying the
# load). It is to throughput what `chaos.sh density` is to capacity: density proved the fleet holds ~N
# shards ~N/nodes each; this proves the *work* partitions the same way. Honest ceiling: all five nodes
# share ONE 12-vCPU colima VM, so the absolute txn/s is CPU-bound by one box — the horizontal-scaling
# claim is carried by the even per-node split (on N real machines the work is ~N× additive), not by the
# single-host aggregate. Needs SHARD_LOAD on (docker-compose sets it). Each step uses its own shard
# namespace (`tfleet<c>_*`) so no shard is re-seeded; the distribution reads the whole `tfleet` set.
cmd_tpc_fleet() {
  local clients_csv=${1:-"8,16,32,64"} per_client=${2:-400} accounts=${3:-1000}
  local ncount=${#NODES[@]}
  echo "tpc-fleet: multi-tenant TPC-B throughput across $ncount nodes (one single-writer shard per tenant)" >&2
  echo "  sweep tenants=$clients_csv, $per_client txns/tenant, $accounts accounts/tenant — aggregate txn/s + per-node split" >&2

  # Quiet the rebalancer (a mid-run handoff would move a shard off its hash-home and blur the partition we
  # read back) and freeze idle-drop (a dropped coordinator calls ShardLoad.forget, dropping its row from
  # the distribution). Reset the counters so the per-node read is this run's. All restored at the end.
  local n
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false); Application.put_env(:fathom, :shard_idle_ms, 900_000); Fathom.ShardLoad.reset()' >/dev/null
  done

  tpc_prewarm
  local hist_before; hist_before=$(mktemp); repl_hist_dump "$hist_before"

  # The cross-LB warm-read floor every statement of every txn pays (context for the per-txn numbers).
  local rtt; rtt=$(tpc_run rtt --domain "$DOMAIN" --shard rttprobe --samples 200 2>/dev/null | jq -r '.rtt_p50_us // 0')
  echo "" >&2
  echo "  cross-LB warm SELECT 1 RTT p50: $(awk -v x="$rtt" 'BEGIN{printf "%.0f", x}')µs (the per-statement network floor)"
  echo ""
  echo "  --- throughput vs tenant concurrency (one writer per tenant, no intra-shard convoy) ---"
  # `shed` is tenants the driver KILLED at its worker backstop, not transactions that failed. It is
  # a separate column because it folds into `errs` at `per_client` errors apiece, so a handful of
  # wedged clients dominates the error count and reads as a fleet problem when it is a client one.
  printf "  %-9s %9s %11s %9s %9s %9s %6s %5s\n" tenants txns "txn/s" "p50 ms" "p95 ms" "p99 ms" errs shed
  local c txns json tps p50 p95 p99 errs
  local IFS=,
  set -f; set -- $clients_csv; set +f   # split the CSV on commas (bash 3.2 safe)
  unset IFS
  for c in "$@"; do
    txns=$(( per_client * c ))
    # Per-worker wall-clock budget. MUST scale with the sweep: each worker runs `per_client` txns
    # serially, so at N tenants sharing a fixed fleet throughput the per-worker wall clock grows
    # LINEARLY with N. Leaving the driver's 300 s default in place at 2048 would shed workers that
    # were making perfectly good progress, and the run would be measuring the timeout rather than
    # the fleet. Override with TPC_WORKER_TIMEOUT (ms).
    # --boot/--excl-s/--tenant-hist: tail statistics (CI, p99 past the warm-up, per-node p99), see
    # tpc_tail_lines. They add driver CPU after the run, not during it.
    json=$(tpc_run tpcb --domain "$DOMAIN" --shard "tfleet$c" \
      --worker-timeout "${TPC_WORKER_TIMEOUT:-300000}" \
      --boot "${TPC_BOOT:-100}" --excl-s "${TPC_EXCL_S:-10}" --tenant-hist 1 \
      --txns "$txns" --clients "$c" --accounts "$accounts" 2>/dev/null)
    tps=$(printf '%s' "$json" | jq -r '.tpcb_tps // 0')
    p50=$(printf '%s' "$json" | jq -r '.tpcb_p50_us // 0')
    p95=$(printf '%s' "$json" | jq -r '.tpcb_p95_us // 0')
    p99=$(printf '%s' "$json" | jq -r '.tpcb_p99_us // 0')
    errs=$(printf '%s' "$json" | jq -r '.errors // 0')
    shed=$(printf '%s' "$json" | jq -r '.shed_tenants // 0')
    printf "  %-9s %9s %11s %9s %9s %9s %6s %5s\n" "$c" "$txns" "$tps" \
      "$(awk -v x="$p50" 'BEGIN{printf "%.2f", x/1000}')" \
      "$(awk -v x="$p95" 'BEGIN{printf "%.2f", x/1000}')" \
      "$(awk -v x="$p99" 'BEGIN{printf "%.2f", x/1000}')" "$errs" "$shed"
    # WHAT the errors were. The driver tallies them by reason, but this sweep discarded its stderr
    # and printed only the count, so a 7x error jump on 2026-10-03 could not be attributed.
    printf "  err reasons: %s\n" "$(printf '%s' "$json" | jq -c '.err_reasons // {}')"
    tpc_tail_lines "$json" "tfleet${c}_"
  done

  # Per-node distribution: how many tenant shards each node held + total query load it absorbed.
  echo ""
  echo "  --- per-node distribution (the LB keyspace-partition carrying the throughput) ---"
  printf "  %-9s %10s %12s\n" node "shards" "queries"
  local dist; dist=$(mktemp)
  local total_shards=0 total_q=0 sh q
  for n in "${NODES[@]}"; do
    read -r sh q <<< "$(rpc "$n" 'ms = Enum.filter(Fathom.ShardLoad.snapshot(), fn m -> String.starts_with?(m.shard_id, "tfleet") end); IO.puts("#{length(ms)} #{Enum.reduce(ms, 0, fn m, a -> a + m.queries end)}")')"
    sh=${sh:-0}; q=${q:-0}
    printf "  %-9s %10s %12s\n" "$n" "$sh" "$q"
    total_shards=$(( total_shards + sh )); total_q=$(( total_q + q ))
    echo "$sh" >> "$dist"
  done
  echo ""
  local minh maxh; minh=$(sort -n "$dist" | head -1); maxh=$(sort -n "$dist" | tail -1)
  echo "  fleet:  $total_shards tenant shards over $ncount nodes ($total_q queries recorded), spread $(awk -v a="$maxh" -v b="$minh" 'BEGIN{printf "%.2f", (b>0)?a/b:0}')x (1.00 = perfect)."
  echo "          Each tenant is one single-writer file on the node the LB hashed it to, so throughput"
  echo "          partitions across the fleet with no cross-tenant contention (contrast the single-shard"
  echo "          convoy in docs/reviews/tpc-run-2026-07-10.md). Absolute txn/s is CPU-bound by this one"
  echo "          12-vCPU VM; on N separate machines the partitioned work is ~N× (the 'millions' angle)."
  rm -f "$dist"

  local hist_after; hist_after=$(mktemp); repl_hist_dump "$hist_after"
  repl_hist_report "$hist_before" "$hist_after"
  rm -f "$hist_before" "$hist_after"

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, true); Application.put_env(:fathom, :shard_idle_ms, 20_000)' >/dev/null
  done
}

# -- tpc-tail helpers + arm (expert review 2026-10-20-2027 #3, #5) ------------------------------------
# repl_hist_dump <file>: the fleet-summed A2 commit / commit_stage / commit_total Prometheus series,
# one "series value" per line (every le bucket its own line - the old ad-hoc scrape truncated the
# `collect` stage and only 92 of 80k samples were visible). Cumulative since boot, so the report
# diffs two dumps. Series carry whatever tags telemetry.ex defines (outcome, stage, reset, `mode`) -
# nothing here hard-codes them. A fixed-prefix call of `scrape_dump` below (cleanliness audit
# 2026-11-13 #23: it was a copy of it).
repl_hist_dump() { scrape_dump "$1" 'fathom_replication_commit'; }

# repl_hist_report <before> <after>: every series' delta on its OWN line, then one summary line per
# histogram group (count, mean ms, p50/p99 as bucket upper bounds). Series keys contain no spaces.
repl_hist_report() {
  local before=$1 after=$2
  echo ""
  echo "  --- A2 commit histograms, fleet-summed over this run (one series per line) ---"
  awk '
    function strip_le(l) { gsub(/le="[^"]*",?/, "", l); gsub(/,\}/, "}", l); gsub(/\{,/, "{", l); return l }
    function num(s) { return (s == "+Inf") ? 1e300 : s + 0 }
    # Key on the FILE, not FNR == NR: with an empty before-dump (every fresh fleet) FNR == NR stays
    # true through the whole after-file and swallowed every line (expert review 2026-10-21 #1).
    FILENAME == ARGV[1] { b[$1] = $2; next }
    {
      d = $2 - b[$1]
      printf "  %s %.10g\n", $1, d
      name = $1; labels = ""
      p = index(name, "{")
      if (p > 0) { labels = substr(name, p); name = substr(name, 1, p - 1) }
      if (name ~ /_bucket$/) {
        base = substr(name, 1, length(name) - 7)
        le = labels; sub(/.*le="/, "", le); sub(/".*/, "", le)
        g = base strip_le(labels)
        n = ++nle[g]; lev[g, n] = num(le); lec[g, n] = d; lestr[g, n] = le
        if (!(g in seen)) { seen[g] = 1; order[++ng] = g }
      } else if (name ~ /_sum$/) { sumv[substr(name, 1, length(name) - 4) strip_le(labels)] = d }
      else if (name ~ /_count$/) { cnt[substr(name, 1, length(name) - 6) strip_le(labels)] = d }
    }
    END {
      print ""
      print "  --- per group: count, mean ms, p50/p99 (bucket upper bound, ms) ---"
      for (gi = 1; gi <= ng; gi++) {
        g = order[gi]; m = nle[g]
        # insertion sort of this group buckets by upper bound
        for (i = 2; i <= m; i++) {
          v = lev[g, i]; c = lec[g, i]; s = lestr[g, i]; j = i - 1
          while (j >= 1 && lev[g, j] > v) { lev[g, j + 1] = lev[g, j]; lec[g, j + 1] = lec[g, j]; lestr[g, j + 1] = lestr[g, j]; j-- }
          lev[g, j + 1] = v; lec[g, j + 1] = c; lestr[g, j + 1] = s
        }
        total = lec[g, m]; p50 = "-"; p99 = "-"
        for (i = 1; i <= m; i++) {
          if (p50 == "-" && lec[g, i] >= 0.5 * total) p50 = lestr[g, i]
          if (p99 == "-" && lec[g, i] >= 0.99 * total) p99 = lestr[g, i]
        }
        mean = (cnt[g] > 0) ? sumv[g] / cnt[g] : 0
        printf "  %s n=%d mean=%.2f p50<=%s p99<=%s\n", g, total, mean, p50, p99
      }
    }
  ' "$before" "$after"
}

# tpc_node_ids <prefix>: the cids of the tenant shards <prefix>* that a node currently holds, one per
# line, per node: prints "node cid" lines. A driver tenant `cid` is shard `<prefix><cid>`.
tpc_node_cids() {
  local prefix=$1 n
  for n in "${NODES[@]}"; do
    rpc "$n" "Fathom.ShardLoad.snapshot() |> Enum.filter(fn m -> String.starts_with?(m.shard_id, \"$prefix\") end) |> Enum.each(fn m -> IO.puts(String.replace_prefix(m.shard_id, \"$prefix\", \"\")) end)" \
      | awk -v n="$n" 'NF { print n, $1 }'
  done
}

# tpc_tail_lines <json> <shard_prefix>: the tail report for ONE driver run, printed as indented
# lines: p99 with its bootstrap CI, p99 past the warm-up, service-time p99 (differs from response
# only in the open-loop arm), the slowest txns and WHEN they started, the p99-by-window series, and
# per-node p99 (steady state, merged from the per-tenant histograms once we know which node holds
# which tenant).
tpc_tail_lines() {
  local json=$1 prefix=$2
  printf '%s' "$json" | jq -r '
    def ms: if . == null then "-" else (. / 100 | round / 10 | tostring) end;
    .tail as $t |
    if ($t.n // 0) == 0 then "  tail: no samples" else
    "  tail: n=\($t.n) p99=\($t.p99_us | ms) ms CI95=[\($t.p99_ci95_us[0]? | ms), \($t.p99_ci95_us[1]? | ms)]" +
    "  excl first \($t.excl_first_s)s (n=\($t.n_excl)): p99=\($t.p99_excl_us | ms) ms CI95=[\($t.p99_excl_ci95_us[0]? | ms), \($t.p99_excl_ci95_us[1]? | ms)]" +
    "  service p99=\($t.service_p99_us | ms) ms" +
    "\n  slowest: " + ([$t.slowest[] | "\(.response_us | ms) ms @\(.at_s)s"] | join(", ")) +
    "\n  p99 by window (ms, 10 s each): " + ([$t.windows[] | "\(.at_s)s=\(.p99_us | ms)"] | join(" "))
    end'
  # Per-node steady-state p99. Needs the per-tenant histograms (--tenant-hist 1) and the node map.
  if printf '%s' "$json" | jq -e '.tenant_hist != null' >/dev/null 2>&1; then
    local map n ids
    map=$(tpc_node_cids "$prefix")
    local line=""
    for n in "${NODES[@]}"; do
      ids=$(printf '%s\n' "$map" | awk -v n="$n" '$1 == n { print $2 }' | jq -R . | jq -s -c .)
      line="$line $(printf '%s' "$json" | jq -r --arg node "$n" --argjson ids "$ids" '
        .tenant_hist as $h
        | [ $ids[] | ($h[.] // [])[] ] | group_by(.[0]) | map({b: .[0][0], c: (map(.[1]) | add)}) | sort_by(.b) as $bk
        | ($bk | map(.c) | add // 0) as $tot
        | if $tot == 0 then "\($node)=- (0)" else
            ($tot * 0.99) as $target
            | (reduce $bk[] as $x ({cum: 0, hit: null}; .cum += $x.c | if .hit == null and .cum >= $target then .hit = $x.b else . end) | .hit) as $b
            | "\($node)=\((pow(1.01; $b) / 100 | round) / 10) ms (\($tot))"
          end')"
    done
    echo "  per-node steady-state p99 (txns):$line"
  fi
}

# cmd_tpc_tail [tenants per_client accounts runs]: the repeated, tail-focused sibling of tpc-fleet.
#   1. `runs` CLOSED-loop runs at one tenant count (each its own shard namespace, so no re-seeding):
#      what tpc-fleet measures, but repeated, with the full tail report per run.
#   2. `runs` OPEN-loop runs at a fixed fleet-wide arrival rate: TPC_OPEN_FRAC (0.7) x the closed-loop
#      median txn/s, or TPC_OPEN_RATE (txn/s) to pin it. A closed loop slows its own arrivals when
#      the server stalls (coordinated omission); the open loop does not, so its p99 includes the
#      queueing a real client population would see. Response time is measured from the INTENDED start.
# The round-4 "p99 +34%" came from one closed-loop run; the falsifier from the review is that two more
# base runs reach 700-800 ms. Read the per-run spread before comparing arms: p99 across runs of one arm
# is the noise floor, and a difference inside it is not a finding.
cmd_tpc_tail() {
  local tenants=${1:-256} per_client=${2:-400} accounts=${3:-1000} runs=${4:-3}
  local frac=${TPC_OPEN_FRAC:-0.7} ncount=${#NODES[@]}
  echo "tpc-tail: $tenants tenants x $per_client txns, $runs closed-loop + $runs open-loop runs across $ncount nodes" >&2

  local n
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false); Application.put_env(:fathom, :shard_idle_ms, 900_000); Fathom.ShardLoad.reset()' >/dev/null
  done
  tpc_prewarm
  local hist_before; hist_before=$(mktemp); repl_hist_dump "$hist_before"

  local txns=$(( per_client * tenants )) tps_list="" k json tps arm rate
  # TPC_TAIL_ARMS="open" (with TPC_OPEN_RATE) runs only the open loop: the rig's MinIO fills after
  # ~2 back-to-back 1024-tenant runs, so a clean A/B gives each run its own fresh fleet.
  for arm in ${TPC_TAIL_ARMS:-closed open}; do
    if [ "$arm" = open ]; then
      rate=${TPC_OPEN_RATE:-$(printf '%s\n' $tps_list | sort -n | awk -v f="$frac" '{ v[NR] = $1 } END { if (NR) printf "%d", v[int((NR + 1) / 2)] * f }')}
      if [ -z "$rate" ] || [ "$rate" -le 0 ]; then echo "  tpc-tail: no closed-loop capacity to derive the open-loop rate from" >&2; break; fi
      echo ""
      echo "  === OPEN loop: fixed arrival rate $rate txn/s fleet-wide (TPC_OPEN_FRAC=$frac of closed-loop median) ==="
    else
      echo ""
      echo "  === CLOSED loop: $tenants tenants, each issues its next txn when the last returns ==="
    fi
    printf "  %-12s %9s %9s %6s %5s\n" run "txn/s" "p50 ms" errs shed
    for k in $(seq 1 "$runs"); do
      json=$(tpc_run tpcb --domain "$DOMAIN" --shard "ttail${arm}${k}x" \
        --worker-timeout "${TPC_WORKER_TIMEOUT:-300000}" \
        --boot "${TPC_BOOT:-100}" --excl-s "${TPC_EXCL_S:-10}" --tenant-hist 1 \
        $( [ "$arm" = open ] && echo "--rate $rate" ) \
        --txns "$txns" --clients "$tenants" --accounts "$accounts" 2>/dev/null)
      # TPC_JSON_OUT=<prefix> keeps the driver's raw JSON (per-second p99 + t0_wall_ms) for lining
      # slow seconds up with samples taken in the VM.
      [ -n "${TPC_JSON_OUT:-}" ] && printf '%s\n' "$json" > "${TPC_JSON_OUT}.${arm}${k}.json"
      tps=$(printf '%s' "$json" | jq -r '.tpcb_tps // 0')
      printf "  %-12s %9s %9s %6s %5s\n" "$arm#$k" "$tps" \
        "$(printf '%s' "$json" | jq -r '(.tail.p50_us // 0) / 1000 | . * 100 | round / 100')" \
        "$(printf '%s' "$json" | jq -r '.errors // 0')" "$(printf '%s' "$json" | jq -r '.shed_tenants // 0')"
      tpc_tail_lines "$json" "ttail${arm}${k}x_"
      printf "  summary-line %s#%s p99_excl_ms=%s p99_ms=%s\n" "$arm" "$k" \
        "$(printf '%s' "$json" | jq -r '(.tail.p99_excl_us // 0) / 1000 | . * 10 | round / 10')" \
        "$(printf '%s' "$json" | jq -r '(.tail.p99_us // 0) / 1000 | . * 10 | round / 10')"
      [ "$arm" = closed ] && tps_list="$tps_list $tps"
    done
  done

  local hist_after; hist_after=$(mktemp); repl_hist_dump "$hist_after"
  repl_hist_report "$hist_before" "$hist_after"
  rm -f "$hist_before" "$hist_after"

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, true); Application.put_env(:fathom, :shard_idle_ms, 20_000)' >/dev/null
  done
  echo ""
  echo "  Read: compare p99_excl_ms ACROSS the $runs runs of an arm first - that spread is the noise floor."
  echo "  Open-loop p99 > closed-loop p99 at the same code means the closed loop was hiding queueing."
}

# Fleet-wide pool_take counters (hit miss), summed over nodes, from each node's Prometheus scrape.
# Shared by pool-fleet and tpc-sparse.
pool_takes() {
  local h=0 m=0 nh nm n
  for n in "${NODES[@]}"; do
    read -r nh nm <<< "$(rpc "$n" 's = Fathom.Telemetry.scrape(); f = fn r -> case Regex.run(~r/fathom_shard_pool_take_count\{result="#{r}"\} (\d+)/, s) do [_, v] -> v; _ -> "0" end end; IO.puts("#{f.("hit")} #{f.("miss")}")')"
    h=$(( h + ${nh:-0} )); m=$(( m + ${nm:-0} ))
  done
  echo "$h $m"
}

# -- pool-fleet: the connection pool under K concurrent one-shot streams per shard -------------------
# tpc-fleet holds ONE long-lived stream per tenant, so a stream opens once per run and the per-shard
# connection pool (Fathom.Shard.HandlePool) is never on the measured path. This arm runs `streams`
# workers per tenant shard, each sending baton-less [execute, execute, close] pipelines — a stream
# open + close per op, overlapping on the same shard — and alternates the pool's max_per_scope over
# `caps_csv` (default 1,2,1,2: ABAB on one VM so drift hits both arms). Each round gets its own shard
# namespace (`pf<round>_*`) so every coordinator starts under that round's cap. Per round it prints
# ops/s, latency, errors and the fleet-wide pool_take hit ratio (the proof the pool was exercised).
# Written for expert review 2026-10-17 #19 (max_per_scope 1 -> 2), which no other arm could measure.
cmd_pool_fleet() {
  local tenants=${1:-128} streams=${2:-2} ops=${3:-300} caps_csv=${4:-"1,2,1,2"}
  local n
  echo "pool-fleet: $tenants tenants x $streams concurrent one-shot streams x $ops ops each, caps $caps_csv ($TPC_DRIVER driver)" >&2
  [ "$TPC_DRIVER" = elixir ] || { echo "pool-fleet needs TPC_DRIVER=elixir (the python driver has no oneshot mode)" >&2; return 1; }

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false); Application.put_env(:fathom, :shard_idle_ms, 900_000)' >/dev/null
  done
  echo "  connection_pool on fathom1: $(rpc "${NODES[0]}" 'IO.puts(inspect(Application.get_env(:fathom, :connection_pool)))')" >&2

  tpc_prewarm

  printf "  %-6s %4s %8s %10s %8s %8s %6s %7s\n" round cap ops "ops/s" "p50 ms" "p99 ms" errs "hit%"
  local IFS=,
  set -f; set -- $caps_csv; set +f
  unset IFS
  local round=0 cap h0 m0 h1 m1 json tps p50 p99 errs nops hits
  # A per-invocation tag, so two pool-fleet runs on one rig never share a shard (2026-10-19: a
  # 1x32 run reused the 1x16 run's pf1_0 and its numbers could not be told apart).
  local run_tag; run_tag=$(date +%H%M%S)
  for cap in "$@"; do
    round=$(( round + 1 ))
    for n in "${NODES[@]}"; do
      rpc "$n" "Application.put_env(:fathom, :connection_pool_opts, Keyword.put(Application.get_env(:fathom, :connection_pool_opts, []), :max_per_scope, $cap))" >/dev/null
    done
    read -r h0 m0 <<< "$(pool_takes)"
    json=$(tpc_run oneshot-fleet --domain "$DOMAIN" --shard "pf${run_tag}r$round" \
      --worker-timeout "${TPC_WORKER_TIMEOUT:-300000}" --accounts 1000 \
      --clients "$tenants" --streams "$streams" --txns $(( tenants * streams * ops )) 2>/dev/null)
    read -r h1 m1 <<< "$(pool_takes)"
    tps=$(printf '%s' "$json" | jq -r '.oneshot_tps // 0')
    p50=$(printf '%s' "$json" | jq -r '.oneshot_p50_us // 0')
    p99=$(printf '%s' "$json" | jq -r '.oneshot_p99_us // 0')
    errs=$(printf '%s' "$json" | jq -r '.errors // 0')
    nops=$(printf '%s' "$json" | jq -r '.ops // 0')
    hits=$(awk -v h=$(( h1 - h0 )) -v m=$(( m1 - m0 )) 'BEGIN{printf "%.1f", (h+m>0)?100*h/(h+m):0}')
    printf "  %-6s %4s %8s %10s %8s %8s %6s %7s\n" "$round" "$cap" "$nops" "$tps" \
      "$(awk -v x="$p50" 'BEGIN{printf "%.2f", x/1000}')" \
      "$(awk -v x="$p99" 'BEGIN{printf "%.2f", x/1000}')" "$errs" "$hits"
    printf "  err reasons: %s\n" "$(printf '%s' "$json" | jq -c '.err_reasons // {}')"
  done

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, true); Application.put_env(:fathom, :shard_idle_ms, 20_000)' >/dev/null
  done
}

# -- pool-gap: the SAME-SHARD COLLAPSE reproducer (expert review 2026-10-20 #11) ---------------------
# The 2026-10-19 collapse (1,700 -> 64-170 ops/s, 288-1,822 session_down) needed run 2 to hit the
# SAME shard as run 1, after an idle gap, on a coordinator + replication Session that SURVIVED the gap.
# pool-fleet's per-invocation namespace (cbbe3066) removed that, so no arm could reproduce it. This
# one does it on purpose: every round drives the same shard(s) `pg<tag>_*`, separated by `gap_s`
# seconds of idleness -- longer than the pool's drain_grace_ms (250 ms, so the idle drain's
# close-time checkpoint runs) and far shorter than shard_idle_ms (pinned at 900 s here, so the
# coordinator and Session stay up). Per round it prints ops/s and latency, plus what the collapse
# looked like in the node logs: follower seed requests, checkpoint_during_push, session_down, the
# no_quorum catching_up storm, and the `clock lags` count that invalidates a round (AGENTS.md).
#
# The pool cap is set ONCE, before round 1: a coordinator reads :connection_pool_opts at init
# (`Fathom.Shard.init_pool/0`), so on a reused shard a per-round cap would silently not apply.
# Each round also prints whether the coordinator and Session pids are the SAME as the previous
# round's -- "NEW" means the gap outlived them and the round did not test reuse at all.
#
# Usage: TPC_DRIVER=elixir ./chaos.sh pool-gap [tenants streams_csv ops gap_s cap]
#   defaults 1 "16,32" 300 5 1 -- the 2026-10-19 shape. Expect (pre-fix image) round 2 to collapse.
cmd_pool_gap() {
  local tenants=${1:-1} streams_csv=${2:-"16,32"} ops=${3:-300} gap_s=${4:-5} cap=${5:-1}
  local n
  echo "pool-gap: $tenants tenants, streams $streams_csv, $ops ops/stream, ${gap_s}s idle gap between rounds, pool cap $cap ($TPC_DRIVER driver)" >&2
  [ "$TPC_DRIVER" = elixir ] || { echo "pool-gap needs TPC_DRIVER=elixir (the python driver has no oneshot mode)" >&2; return 1; }

  for n in "${NODES[@]}"; do
    rpc "$n" "Application.put_env(:fathom, :rebalancer_enabled, false); Application.put_env(:fathom, :shard_idle_ms, 900_000); Application.put_env(:fathom, :connection_pool_opts, Keyword.put(Application.get_env(:fathom, :connection_pool_opts, []), :max_per_scope, $cap))" >/dev/null
  done
  echo "  replicating on fathom1: $(rpc "${NODES[0]}" 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())')" >&2

  tpc_prewarm

  local run_tag; run_tag=$(date +%H%M%S)
  local shard="pg${run_tag}"

  # "<coordinator pids> | <session pids>" for this run's shards, across every node.
  owners() {
    local out="" o
    for n in "${NODES[@]}"; do
      o=$(rpc "$n" "ids = for i <- 0..($tenants - 1), do: \"${shard}_#{i}\"; f = fn reg -> Enum.flat_map(ids, fn id -> for {p, _} <- Registry.lookup(reg, id), do: inspect(p) end) end; IO.puts(Enum.join(f.(Fathom.ShardRegistry), \",\") <> \"|\" <> Enum.join(f.(Fathom.Shard.Replication.SessionRegistry), \",\"))")
      [ "$o" != "|" ] && out="$out $n:$o"
    done
    echo "${out:- none}"
  }

  printf "  %-5s %7s %8s %9s %8s %8s %6s %6s %6s %7s %8s %6s\n" round streams ops "ops/s" "p50 ms" "p99 ms" errs seeds cdp sdown catchup clock
  local IFS=,
  set -f; set -- $streams_csv; set +f
  unset IFS
  local round=0 streams json tps p50 p99 errs nops t0 secs logs seeds cdp sdown catching clock prev_owners cur_owners
  for streams in "$@"; do
    round=$(( round + 1 ))
    if [ "$round" -gt 1 ]; then
      prev_owners=$(owners)
      sleep "$gap_s"
    fi
    t0=$(date +%s)
    json=$(tpc_run oneshot-fleet --domain "$DOMAIN" --shard "$shard" \
      --worker-timeout "${TPC_WORKER_TIMEOUT:-300000}" --accounts 1000 \
      --clients "$tenants" --streams "$streams" --txns $(( tenants * streams * ops )) 2>/dev/null)
    secs=$(( $(date +%s) - t0 + 2 ))
    logs=$(compose logs --since "${secs}s" "${NODES[@]}" 2>/dev/null)
    seeds=$(printf '%s\n' "$logs" | grep -c "asking for a seed of ${shard}_" || true)
    cdp=$(printf '%s\n' "$logs" | grep -c "checkpoint_during_push" || true)
    sdown=$(printf '%s\n' "$logs" | grep -c "session_down" || true)
    catching=$(printf '%s\n' "$logs" | grep -c "catching_up" || true)
    clock=$(printf '%s\n' "$logs" | grep -c "clock lags" || true)
    tps=$(printf '%s' "$json" | jq -r '.oneshot_tps // 0')
    p50=$(printf '%s' "$json" | jq -r '.oneshot_p50_us // 0')
    p99=$(printf '%s' "$json" | jq -r '.oneshot_p99_us // 0')
    errs=$(printf '%s' "$json" | jq -r '.errors // 0')
    nops=$(printf '%s' "$json" | jq -r '.ops // 0')
    printf "  %-5s %7s %8s %9s %8s %8s %6s %6s %6s %7s %8s %6s\n" "$round" "$streams" "$nops" "$tps" \
      "$(awk -v x="$p50" 'BEGIN{printf "%.2f", x/1000}')" \
      "$(awk -v x="$p99" 'BEGIN{printf "%.2f", x/1000}')" "$errs" "$seeds" "$cdp" "$sdown" "$catching" "$clock"
    printf "  err reasons: %s\n" "$(printf '%s' "$json" | jq -c '.err_reasons // {}')"
    if [ "$round" -gt 1 ]; then
      cur_owners=$(owners)
      if [ "$cur_owners" = "$prev_owners" ]; then
        echo "  coordinator+session REUSED across the gap:$cur_owners"
      else
        echo "  NEW coordinator/session after the gap (this round did NOT test reuse): before$prev_owners after$cur_owners"
      fi
    fi
    [ "$clock" -gt 0 ] && echo "  WARNING: $clock 'clock lags' lines in this round -- colima clock step, the round is INVALID"
  done

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, true); Application.put_env(:fathom, :shard_idle_ms, 20_000)' >/dev/null
  done
}

# -- tpc-sparse: the sparse-tenant write path, replication ON (expert review 2026-10-29 #2) -----------
# Every other arm drives tenants back to back, so no shard is ever idle past the pool's drain grace
# (POOL_DRAIN_GRACE_MS, default 2000 ms since 2026-10-31, 250 before) and the idle-drain path is never measured: after the grace the
# last close runs SQLite's close-time checkpoint (WAL fsync, backfill, DB fsync, unlink of -wal/-shm),
# the next write recreates them (and, under FULL, dirsyncs the directory), and with A2 each gap starts
# a new WAL generation. The real tenant population is sparse, so that is the common request.
#
# This arm gives every tenant ONE one-shot write (UPDATE + SELECT, a stream open + close) per think_ms,
# OPEN LOOP (the driver's --think-ms: arrivals do not wait for the server, response time runs from the
# intended instant), so each gap is ~think_ms. Rounds alternate the pool's drain_grace_ms over
# graces_csv - 250 (the pre-2026-10-31 default: every gap drains) vs 5000 (a handle held across the gap: no
# close checkpoint) - ABAB on one VM so drift hits both arms. The grace is set with put_env on every
# node before the round, which is the same as booting with POOL_DRAIN_GRACE_MS=<ms> because a
# coordinator reads :connection_pool_opts at init, and each round uses its own shard namespace
# (`sp<tag>r<round>_*`) so every coordinator starts under that round's grace. Per round: ops/s against
# the offered rate, p50/p95/p99/max, errors, the fleet pool_take hit% (the proof the grace took: ~0%
# at 250 with a 1 s gap, ~100% at 5000), the `clock lags` count that invalidates a round (AGENTS.md),
# and the A2 commit histogram groups for the round.
#
# Falsifier (the review's): if p99 does not move between 250 and 5000, the close checkpoint is not the
# cost and the finding drops. Replicas on the same vs a second disk is a separate axis: bring the rig
# up with docker-compose.replicadisk.yml / RIG_DISK_CAP (see docs/runbooks/rig-arms.md) and rerun.
#
# Usage: TPC_NET=container TPC_DRIVER=elixir REPLICATION_ENABLED=true ./chaos.sh tpc-sparse [tenants ops think_ms graces_csv]
#   defaults 512 120 1000 "250,5000,250,5000" - each round is ops x think_ms (2 min) plus the seed.
cmd_tpc_sparse() {
  local tenants=${1:-512} ops=${2:-120} think_ms=${3:-1000} graces_csv=${4:-"250,5000,250,5000"}
  local n
  [ "$TPC_DRIVER" = elixir ] || { echo "tpc-sparse needs TPC_DRIVER=elixir (the python driver has no oneshot mode)" >&2; return 1; }
  [ "$think_ms" -ge 500 ] 2>/dev/null || echo "WARNING: think_ms=$think_ms leaves gaps near the 250 ms default grace; use >= 500 so every gap outlives it" >&2
  echo "tpc-sparse: $tenants tenants x $ops one-shot writes, one per ${think_ms} ms each (open loop, ~$(awk -v t="$tenants" -v m="$think_ms" 'BEGIN{printf "%.0f", t*1000/m}') ops/s fleet-wide), drain grace over $graces_csv ms ($TPC_NET $TPC_DRIVER driver)" >&2

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false); Application.put_env(:fathom, :shard_idle_ms, 900_000)' >/dev/null
  done
  local repl; repl=$(rpc "${NODES[0]}" 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())' | tr -d '\r\n ')
  echo "  replicating on ${NODES[0]}: $repl" >&2
  [ "$repl" = true ] || echo "  WARNING: replication is OFF; this arm is meant to run with it ON (REPLICATION_ENABLED=true ./chaos.sh up) - the new-WAL-generation cost is absent" >&2

  tpc_prewarm

  printf "  %-5s %6s %8s %8s %8s %8s %8s %8s %8s %6s %7s %6s\n" round grace ops "ops/s" offered "p50 ms" "p95 ms" "p99 ms" "max ms" errs "hit%" clock
  local IFS=,
  set -f; set -- $graces_csv; set +f
  unset IFS
  local round=0 grace run_tag json h0 m0 h1 m1 hits t0 secs clock hb ha
  run_tag=$(date +%H%M%S)
  for grace in "$@"; do
    round=$(( round + 1 ))
    for n in "${NODES[@]}"; do
      rpc "$n" "Application.put_env(:fathom, :connection_pool_opts, Keyword.put(Application.get_env(:fathom, :connection_pool_opts, []), :drain_grace_ms, $grace))" >/dev/null
    done
    read -r h0 m0 <<< "$(pool_takes)"
    hb=$(mktemp); repl_hist_dump "$hb"
    t0=$(date +%s)
    json=$(tpc_run oneshot-fleet --domain "$DOMAIN" --shard "sp${run_tag}r$round" \
      --worker-timeout "${TPC_WORKER_TIMEOUT:-$(( ops * think_ms + 120000 ))}" --accounts 1000 \
      --clients "$tenants" --streams 1 --think-ms "$think_ms" --txns $(( tenants * ops )) 2>/dev/null)
    secs=$(( $(date +%s) - t0 + 2 ))
    read -r h1 m1 <<< "$(pool_takes)"
    ha=$(mktemp); repl_hist_dump "$ha"
    clock=$(compose logs --since "${secs}s" "${NODES[@]}" 2>/dev/null | grep -c "clock lags" || true)
    hits=$(awk -v h=$(( h1 - h0 )) -v m=$(( m1 - m0 )) 'BEGIN{printf "%.1f", (h+m>0)?100*h/(h+m):0}')
    printf "  %-5s %6s %8s %8s %8s %8s %8s %8s %8s %6s %7s %6s\n" "$round" "$grace" \
      "$(printf '%s' "$json" | jq -r '.ops // 0')" \
      "$(printf '%s' "$json" | jq -r '.oneshot_tps // 0')" \
      "$(printf '%s' "$json" | jq -r '.offered_ops_per_s // 0 | round')" \
      "$(printf '%s' "$json" | jq -r '(.oneshot_p50_us // 0) / 1000 | . * 100 | round / 100')" \
      "$(printf '%s' "$json" | jq -r '(.oneshot_p95_us // 0) / 1000 | . * 100 | round / 100')" \
      "$(printf '%s' "$json" | jq -r '(.oneshot_p99_us // 0) / 1000 | . * 100 | round / 100')" \
      "$(printf '%s' "$json" | jq -r '(.oneshot_max_us // 0) / 1000 | . * 10 | round / 10')" \
      "$(printf '%s' "$json" | jq -r '.errors // 0')" "$hits" "$clock"
    printf "  err reasons: %s\n" "$(printf '%s' "$json" | jq -c '.err_reasons // {}')"
    repl_hist_report "$hb" "$ha" | grep -E '^  fathom_replication.* n=' | sed 's/^/    /'
    rm -f "$hb" "$ha"
    [ "$clock" -gt 0 ] && echo "  WARNING: $clock 'clock lags' lines in this round -- colima clock step, the round is INVALID"
  done

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :connection_pool_opts, Keyword.delete(Application.get_env(:fathom, :connection_pool_opts, []), :drain_grace_ms)); Application.put_env(:fathom, :rebalancer_enabled, true); Application.put_env(:fathom, :shard_idle_ms, 20_000)' >/dev/null
  done
  echo ""
  echo "  Read: p99 at grace 250 vs 5000, rounds of one grace first (their spread is the noise floor). hit% must be"
  echo "  ~0 at 250 and ~100 at 5000 or the grace did not take and the rounds are not comparable. ops/s below"
  echo "  'offered' means the fleet or the driver fell behind the schedule (p99 then includes that queueing)."
}

# -- round 9 arms (expert review 2026-11-04-003421 #7, #8, #21) -----------------------------------
# Harness only, no lib/ change. Every arm asserts its own preconditions and FAILS LOUDLY: a replication-
# OFF fleet, a flush interval other than 30 s, a tenant that never reached its size, a shard that never
# idle-dropped, or a wake that never reopened would each produce a plausible-looking number that
# measures something else.

# r9_fail <msg>: message to stderr, return 1.
r9_fail() { echo "FAIL: $*" >&2; return 1; }

# r9_require_repl: replication ON on EVERY node (Fleet.replicating?()) and SHARD_FLUSH_INTERVAL_MS=30000
# (read back with rpc, not trusted from this shell's env: it is what the node booted with).
r9_require_repl() {
  local n repl fi
  for n in "${NODES[@]}"; do
    repl=$(rpc "$n" 'IO.puts(Fathom.Shard.Replication.Fleet.replicating?())' | tr -d '\r\n ')
    [ "$repl" = true ] || { r9_fail "replication is not on at $n (replicating?=${repl:-unreadable}): REPLICATION_ENABLED=true SHARD_FLUSH_INTERVAL_MS=30000 ./chaos.sh up"; return 1; }
  done
  fi=$(rpc "${NODES[0]}" 'IO.puts(Application.get_env(:fathom, :shard_flush_interval_ms))' | tr -d '\r\n ')
  [ "$fi" = 30000 ] || { r9_fail "${NODES[0]} runs shard_flush_interval_ms=${fi:-unreadable}, not 30000: SHARD_FLUSH_INTERVAL_MS=30000 REPLICATION_ENABLED=true ./chaos.sh up"; return 1; }
}

# live_home <shard>: the node with a LIVE coordinator (Registry), "" if none. Not `owner`, which
# reports any node holding a .db (a node that idle-dropped keeps a retained copy).
live_home() {
  local n
  for n in "${NODES[@]}"; do
    case "$(rpc "$n" 'IO.puts(Registry.lookup(Fathom.ShardRegistry, "'"$1"'") != [])')" in
      *true*) echo "$n"; return 0 ;;
    esac
  done
}

# scrape_dump <file> <name-regex>: fleet-summed Prometheus series whose name matches the regex, one
# "series value" per line (the repl_hist_dump shape, generalised). Cumulative since boot: diff two.
scrape_dump() {
  local out=$1 pat=$2 n tmp; tmp=$(mktemp)
  for n in "${NODES[@]}"; do
    rpc "$n" 'Fathom.Telemetry.scrape() |> IO.iodata_to_binary() |> String.split("\n") |> Enum.filter(&String.match?(&1, ~r/^('"$pat"')/)) |> Enum.each(&IO.puts/1)' >> "$tmp"
  done
  awk '
    NF >= 2 { i = match($0, / [^ ]+$/); k = substr($0, 1, i - 1); s[k] += substr($0, i + 1) }
    END { for (k in s) printf "%s %.10g\n", k, s[k] }
  ' "$tmp" | sort > "$out"
  rm -f "$tmp"
}

# prom_delta <before> <after> <name-regex> [label-regex]: sum of (after - before) over the series
# matching both regexes. Keyed on FILENAME, not FNR == NR (an empty before-file breaks that).
prom_delta() {
  awk -v nre="$3" -v lre="${4:-}" '
    function hit(k) { return k ~ nre && (lre == "" || k ~ lre) }
    FILENAME == ARGV[1] { if (hit($1)) b += $2; next }
    { if (hit($1)) a += $2 }
    END { printf "%.0f", a - b }
  ' "$1" "$2"
}

# timed_write <shard> <sql> <max_s>: one statement through the LB; prints "<yes|NO> <ms> <http> <err>".
# yes means pipeline_ok (HTTP 200, an ok execute result, no error result).
timed_write() {
  local shard=$1 stmt=$2 max=$3 body out code t ok=NO err=""
  body=$(mktemp)
  out=$(curl -sS --max-time "$max" -o "$body" -w '%{http_code} %{time_total}' -X POST "$LB/v2/pipeline" \
    -H "Host: $shard.$DOMAIN" -H "Content-Type: application/json" \
    -d "$(pipeline_body "$stmt")" 2>/dev/null || true)
  read -r code t <<< "$out"
  code=${code:-ERR}; t=${t:-0}
  if pipeline_ok "$code" "$(cat "$body" 2>/dev/null)"; then
    ok=yes
  else
    err=$(head -c 160 "$body" 2>/dev/null | tr '\n\t' '  ')
  fi
  rm -f "$body"
  echo "$ok $(awk -v x="$t" 'BEGIN{printf "%.0f", x*1000}') $code ${err:--}"
}

# db_bytes <shard>: the shard's logical size through Hrana (page_count x page_size), "" on failure.
db_bytes() { sql "$1" "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size" 2>/dev/null | val; }

# r9_toxics: one line listing each follower proxy's latency toxics, so a record shows which links
# carried the injected latency when the number was taken.
r9_toxics() {
  local n
  for n in "${NODES[@]}"; do
    printf '%s=%s ' "$n" "$(curl -sS "$TOXI/proxies/repl-$n/toxics" 2>/dev/null | jq -r '[.[]? | select(.type=="latency") | "\(.name):\(.attributes.latency)"] | join("+") | if .=="" then "none" else . end' 2>/dev/null || echo '?')"
  done
  echo
}

# clock_lags <secs>: lines in the last <secs> of EVERY node's log that say the colima clock stepped.
# Nonzero INVALIDATES the run (AGENTS.md "Rig runs need a clock check").
clock_lags() { compose logs --since "${1}s" "${NODES[@]}" 2>/dev/null | grep -c "clock lags" || true; }

# -- wake-big <MB> (review #8): the first write after a big shard idle-drops ---------------------
# The cost the whole-DB re-seed (#13) is parked on: a tenant of <MB> megabytes is provisioned, flushed,
# left to IDLE-DROP on its own timer (not forced), then the first write after the wake is timed. The
# seed (db + wal shipped to the followers that lost their replica) is read from the node telemetry
# ([:fathom,:replication,:seed] count/bytes) and, when the debug line is present, "replication seed ok
# for <shard> ... bytes= ms=". Also the S3 GET bytes the wake pulled and the commit_total delta.
# Preconditions (each fails the run): replication on everywhere, flush interval 30 s, the tenant at
# least 95% of <MB>, a live coordinator before the drop and none anywhere after it, and a reopen seen
# in the cold-open / reopen-gap telemetry after the write.
# Usage: REPLICATION_ENABLED=true SHARD_FLUSH_INTERVAL_MS=30000 ./chaos.sh wake-big <MB> [wait_drop_s]
#   cost: fill ~1 s/MB (1 MiB statements), drop wait = the 20 s rig idle + flush, then the wake itself.
cmd_wake_big() {
  local mb=${1:?usage: wake-big <MB> [wait_drop_s]} n
  is_num "$mb" && [ "$mb" -ge 1 ] || { r9_fail "MB must be a positive integer, got '$mb'"; return 1; }
  local wait_drop=${2:-$(( 120 + mb / 2 ))} wake_max=${WAKE_MAX_S:-600}
  r9_require_repl || return 1
  local shard="wakebig${mb}m$(date +%H%M%S)" i out bytes home
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false)' >/dev/null
  done
  trap 'for n in "${NODES[@]}"; do rpc "$n" "Application.put_env(:fathom, :rebalancer_enabled, true)" >/dev/null; done; trap - RETURN' RETURN

  echo "wake-big: $shard, ${mb} MB, idle-drop wait up to ${wait_drop}s, wake budget ${wake_max}s"
  sql "$shard" "CREATE TABLE big (b BLOB)" >/dev/null || { r9_fail "create $shard"; return 1; }
  for ((i = 0; i < mb; i++)); do
    out=$(sql "$shard" "INSERT INTO big VALUES (randomblob(1048576))" 2>&1) || { r9_fail "fill $shard at ${i} MiB: $(echo "$out" | cut -c1-300)"; return 1; }
  done
  bytes=$(db_bytes "$shard")
  is_num "$bytes" && [ "$bytes" -ge $(( mb * 1048576 * 95 / 100 )) ] || { r9_fail "$shard is ${bytes:-unreadable} bytes, wanted >= 95% of $mb MiB: the tenant never reached the size"; return 1; }
  home=$(live_home "$shard")
  [ -n "$home" ] || { r9_fail "no live coordinator for $shard before the drop"; return 1; }
  out=$(rpc "$home" 'IO.inspect(Fathom.Shards.flush("'"$shard"'"))' | tr -d '\r\n ')
  [ "$out" = ":ok" ] || { r9_fail "flush of $shard on $home answered '${out:-nothing}'"; return 1; }
  echo "  provisioned: $bytes bytes, home $home, flushed"

  # Let it idle-drop on its own timer; no request touches it from here.
  local t0=$SECONDS dropped=0
  while (( SECONDS - t0 < wait_drop )); do
    [ -z "$(live_home "$shard")" ] && { dropped=1; break; }
    sleep 2
  done
  [ "$dropped" = 1 ] || { r9_fail "$shard still has a live coordinator after ${wait_drop}s: it never idle-dropped (SHARD_IDLE_MS?), the wake would not be a wake"; return 1; }
  local drop_s=$(( SECONDS - t0 )) local_db
  local_db=$(rpc "$home" 'IO.puts(File.exists?("/data/shards/'"$shard"'.db"))' | tr -d '\r\n ')
  echo "  idle-dropped after ~${drop_s}s (local .db kept on $home: ${local_db:-?}; true = retained/warm wake)"

  local sb ha hb sa since lag_secs
  sb=$(mktemp); hb=$(mktemp); ha=$(mktemp); sa=$(mktemp)
  local pat='fathom_s3_op|fathom_replication_seed|fathom_shard_reopen|fathom_shard_cold_open'
  scrape_dump "$sb" "$pat"; repl_hist_dump "$hb"
  since=$(/usr/bin/python3 -c 'import datetime as d; print((d.datetime.now(d.timezone.utc) - d.timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))')
  local t_wake=$SECONDS first second
  first=$(timed_write "$shard" "INSERT INTO big VALUES (x'01')" "$wake_max")
  second=$(timed_write "$shard" "INSERT INTO big VALUES (x'02')" 30)
  sleep 5   # seeds the quorum did not wait for finish; the telemetry is read after
  scrape_dump "$sa" "$pat"; repl_hist_dump "$ha"
  lag_secs=$(( SECONDS - t_wake + 8 ))

  local reopens seeds seedb getb getn lines clock
  reopens=$(prom_delta "$sb" "$sa" '^fathom_shard_(reopen_gap_ms|cold_open_duration)_count')
  seeds=$(prom_delta "$sb" "$sa" '^fathom_replication_seed_count')
  seedb=$(prom_delta "$sb" "$sa" '^fathom_replication_seed_bytes')
  getb=$(prom_delta "$sb" "$sa" '^fathom_s3_op_bytes' 'op="get"')
  getn=$(prom_delta "$sb" "$sa" '^fathom_s3_op_count' 'op="get"')
  lines=$(compose logs --since "$since" 2>/dev/null | grep "replication seed ok for $shard " | grep -Eo 'bytes=[0-9]+ ms=[0-9]+' | tr '\n' ' ' || true)
  clock=$(clock_lags "$lag_secs")

  echo ""
  echo "  --- wake-big $mb MB result ---"
  echo "  first write after wake : ${first%% *}, $(echo "$first" | awk '{print $2}') ms (http $(echo "$first" | awk '{print $3}')) $(echo "$first" | cut -d' ' -f4-)"
  echo "  next write (warm)      : ${second%% *}, $(echo "$second" | awk '{print $2}') ms"
  echo "  seeds sent             : $seeds  (declared bytes $seedb)   per-seed lines: ${lines:-none (debug log absent)}"
  echo "  S3 GET during wake     : $getn requests, $getb bytes"
  echo "  reopen/cold-open events: $reopens"
  echo "  A2 commit groups (delta over the wake):"
  repl_hist_report "$hb" "$ha" | grep -E '^  fathom_replication_commit.* n=' | sed 's/^/    /'
  echo "  clock lags             : $clock"
  echo "RESULT $(jq -nc --arg shard "$shard" --argjson mb "$mb" --arg first "$first" --argjson seeds "${seeds:-0}" --argjson seed_bytes "${seedb:-0}" --argjson get_bytes "${getb:-0}" --argjson drop_s "$drop_s" --arg local_db "$local_db" --argjson clock "${clock:-0}" '{arm:"wake-big",shard:$shard,mb:$mb,first_write:$first,seeds:$seeds,seed_bytes:$seed_bytes,s3_get_bytes:$get_bytes,drop_s:$drop_s,local_db_after_drop:$local_db,clock_lags:$clock}')"
  rm -f "$sb" "$hb" "$ha" "$sa"
  [ "${first%% *}" = yes ] || { r9_fail "the first write after the wake FAILED ($first)"; return 1; }
  [ "${reopens:-0}" -ge 1 ] || { r9_fail "no reopen / cold-open event was recorded after the write: the wake did not happen as measured"; return 1; }
  [ "${clock:-0}" -eq 0 ] || { r9_fail "$clock 'clock lags' lines: colima clock stepped, this run is INVALID"; return 1; }
}

# -- bulk-commit <MB> (review #8): one large single transaction ----------------------------------
# ONE statement (a recursive-CTE INSERT of 64 KiB random blobs, <MB>*16 rows) is one SQLite transaction
# and therefore one replicated commit window; the arm times it end to end and reads the A2 commit
# histogram delta (n = replicated commits observed fleet-wide) to see how many commit rounds it took.
# Run it at repl-latency 0 and at 15 ms (`./chaos.sh repl-latency 15`, fleet up with REPL_VIA_TOXI=1):
# the toxics in force are printed in the record. Review #18 falsifier: >= 150 MB/s at 0 ms.
# Preconditions: replication on, flush 30 s, the table holds >= <MB> afterwards, the statement answered ok.
# Usage: REPLICATION_ENABLED=true SHARD_FLUSH_INTERVAL_MS=30000 ./chaos.sh bulk-commit <MB>
cmd_bulk_commit() {
  local mb=${1:?usage: bulk-commit <MB>} n
  is_num "$mb" && [ "$mb" -ge 1 ] || { r9_fail "MB must be a positive integer, got '$mb'"; return 1; }
  r9_require_repl || return 1
  local shard="bulk${mb}m$(date +%H%M%S)" max=${BULK_MAX_S:-900} rows=$(( mb * 16 )) pre post bytes hb ha t0 wall_ms ms0 ms1 clock lag_secs
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false)' >/dev/null
  done
  trap 'for n in "${NODES[@]}"; do rpc "$n" "Application.put_env(:fathom, :rebalancer_enabled, true)" >/dev/null; done; trap - RETURN' RETURN

  echo "bulk-commit: $shard, ${mb} MB in ONE transaction ($rows rows x 64 KiB), budget ${max}s"
  echo "  repl latency toxics: $(r9_toxics)"
  sql "$shard" "CREATE TABLE big (b BLOB)" >/dev/null || { r9_fail "create $shard"; return 1; }
  pre=$(timed_write "$shard" "INSERT INTO big VALUES (x'00')" 30)
  [ "${pre%% *}" = yes ] || { r9_fail "baseline write failed: $pre"; return 1; }
  hb=$(mktemp); ha=$(mktemp); repl_hist_dump "$hb"
  t0=$SECONDS; ms0=$(now_ms)
  post=$(timed_write "$shard" "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i < $rows) INSERT INTO big SELECT randomblob(65536) FROM s" "$max")
  ms1=$(now_ms); wall_ms=$(( ms1 - ms0 ))
  sleep 3
  repl_hist_dump "$ha"
  lag_secs=$(( SECONDS - t0 + 8 ))
  clock=$(clock_lags "$lag_secs")
  bytes=$(db_bytes "$shard")

  echo ""
  echo "  --- bulk-commit $mb MB result ---"
  echo "  bulk statement : ${post%% *}, $(echo "$post" | awk '{print $2}') ms client wall (http $(echo "$post" | awk '{print $3}')) $(echo "$post" | cut -d' ' -f4-)"
  echo "  throughput     : $(awk -v m="$mb" -v w="$wall_ms" 'BEGIN{printf "%.1f", (w>0)? m/(w/1000):0}') MB/s"
  echo "  db size after  : ${bytes:-unreadable} bytes"
  echo "  baseline small write before: $(echo "$pre" | awk '{print $2}') ms"
  echo "  A2 commit groups (delta; n of commit_total = replicated commit rounds seen fleet-wide):"
  repl_hist_report "$hb" "$ha" | grep -E '^  fathom_replication_commit.* n=' | sed 's/^/    /'
  echo "  clock lags     : $clock"
  echo "RESULT $(jq -nc --arg shard "$shard" --argjson mb "$mb" --arg post "$post" --argjson wall_ms "$wall_ms" --arg toxics "$(r9_toxics)" --argjson clock "${clock:-0}" '{arm:"bulk-commit",shard:$shard,mb:$mb,bulk:$post,wall_ms:$wall_ms,repl_toxics:$toxics,clock_lags:$clock}')"
  rm -f "$hb" "$ha"
  [ "${post%% *}" = yes ] || { r9_fail "the bulk statement FAILED ($post)"; return 1; }
  is_num "$bytes" && [ "$bytes" -ge $(( mb * 1048576 * 95 / 100 )) ] || { r9_fail "table holds ${bytes:-unreadable} bytes, wanted >= 95% of $mb MiB: the transaction did not land in full"; return 1; }
  [ "${clock:-0}" -eq 0 ] || { r9_fail "$clock 'clock lags' lines: colima clock stepped, this run is INVALID"; return 1; }
}

# -- tpc-churn (review #7): idle -> reopen economics ----------------------------------------------
# N tenants, each ONE-SHOT writer on a LOGNORMAL gap schedule (median median_s, sigma CHURN_SIGMA=1.0; open
# loop, so a slow reopen shows up as queueing, not as a quietly longer gap) so a real share of gaps exceed
# the idle timeout and the next request is an idle -> reopen. One round per `retain_bytes:idle_ms` pair; each
# round uses its own shard namespace and pins :shard_retain_local_bytes / :shard_idle_ms on every node (read
# back to prove the pin took), restored at the end.
# Per round: overall p50/p99, FIRST-AFTER-GAP p50/p99 (ops whose preceding gap >= the round's idle_ms), the
# drawn-gap histogram, S3 GET requests and bytes per second, follower seed count/bytes, the reopen-gap and
# cold-open histograms (warm=true means a local copy was kept), and the `clock lags` count that invalidates
# the round. Replication must be ON and the flush interval 30 s.
# Usage: TPC_NET=container TPC_DRIVER=elixir REPLICATION_ENABLED=true SHARD_FLUSH_INTERVAL_MS=30000 \
#          ./chaos.sh tpc-churn [tenants duration_s median_gap_s rounds_csv]
#   defaults 256 600 90 "0:60000,268435456:60000,0:300000,268435456:300000"; CHURN_ACCOUNTS (default 100000
#   rows, ~1.5 MB/tenant) sizes each tenant, CHURN_SIGMA the lognormal shape. Runtime ~ rounds x (duration + 1 min).
cmd_tpc_churn() {
  local tenants=${1:-256} dur_s=${2:-600} median_s=${3:-90} rounds_csv=${4:-"0:60000,268435456:60000,0:300000,268435456:300000"}
  local sigma=${CHURN_SIGMA:-1.0} accounts=${CHURN_ACCOUNTS:-100000} n
  [ "$TPC_DRIVER" = elixir ] || { r9_fail "tpc-churn needs TPC_DRIVER=elixir (the python driver has no oneshot mode)"; return 1; }
  [ "$TPC_NET" = container ] || echo "WARNING: TPC_NET=$TPC_NET; the rig numbers assume TPC_NET=container" >&2
  r9_require_repl || return 1
  local median_ms=$(( median_s * 1000 )) ops
  # Mean gap of a lognormal = median x exp(sigma^2 / 2); size the op count so a tenant runs ~dur_s.
  ops=$(awk -v d="$dur_s" -v m="$median_s" -v s="$sigma" 'BEGIN{ x = d / (m * exp(s*s/2)); printf "%d", (x < 2) ? 2 : x }')
  echo "tpc-churn: $tenants tenants x $ops one-shot writes, lognormal gaps median ${median_s}s sigma $sigma (~${dur_s}s/round), accounts $accounts, rounds $rounds_csv"

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false)' >/dev/null
  done
  tpc_prewarm

  local IFS=,
  set -f; set -- $rounds_csv; set +f
  unset IFS
  local round=0 spec retain idle tag json sb sa hb ha t0 secs clock getb getn seeds seedb rb ri rc=0
  local pat='fathom_s3_op|fathom_replication_seed|fathom_shard_reopen|fathom_shard_cold_open'
  tag=$(date +%H%M%S)
  for spec in "$@"; do
    round=$(( round + 1 )); retain=${spec%%:*}; idle=${spec##*:}
    if ! { is_num "$retain" && is_num "$idle"; }; then r9_fail "round spec '$spec' is not retain_bytes:idle_ms"; rc=1; break; fi
    for n in "${NODES[@]}"; do
      rpc "$n" "Application.put_env(:fathom, :shard_retain_local_bytes, $retain); Application.put_env(:fathom, :shard_idle_ms, $idle)" >/dev/null
    done
    # Read the knobs back: a round whose pin silently did not take is not the round it is labelled.
    rb=$(rpc "${NODES[0]}" 'IO.puts(Application.get_env(:fathom, :shard_retain_local_bytes))' | tr -d '\r\n ')
    ri=$(rpc "${NODES[0]}" 'IO.puts(Application.get_env(:fathom, :shard_idle_ms))' | tr -d '\r\n ')
    if ! { [ "$rb" = "$retain" ] && [ "$ri" = "$idle" ]; }; then r9_fail "round $round: read back retain=$rb idle=$ri, wanted $retain / $idle"; rc=1; break; fi
    sb=$(mktemp); sa=$(mktemp); hb=$(mktemp); ha=$(mktemp)
    scrape_dump "$sb" "$pat"; repl_hist_dump "$hb"
    t0=$(date +%s)
    json=$(tpc_run oneshot-fleet --domain "$DOMAIN" --shard "ch${tag}r$round" \
      --worker-timeout "${TPC_WORKER_TIMEOUT:-$(( dur_s * 3000 + 180000 ))}" --accounts "$accounts" \
      --clients "$tenants" --streams 1 --think-ms "$median_ms" --think-dist lognormal --think-sigma "$sigma" \
      --gap-thresh-ms "$idle" --txns $(( tenants * ops )) 2>/dev/null)
    secs=$(( $(date +%s) - t0 + 2 ))
    scrape_dump "$sa" "$pat"; repl_hist_dump "$ha"
    clock=$(clock_lags "$secs")
    getb=$(prom_delta "$sb" "$sa" '^fathom_s3_op_bytes' 'op="get"')
    getn=$(prom_delta "$sb" "$sa" '^fathom_s3_op_count' 'op="get"')
    seeds=$(prom_delta "$sb" "$sa" '^fathom_replication_seed_count')
    seedb=$(prom_delta "$sb" "$sa" '^fathom_replication_seed_bytes')
    echo ""
    echo "  === round $round: retain=${retain}B idle=${idle}ms  (${secs}s) ==="
    if [ "$(printf '%s' "$json" | jq -r '.ops // 0' 2>/dev/null)" = 0 ]; then
      r9_fail "round $round: the driver produced no result/ops (json: $(printf '%s' "$json" | head -c 200))"; rc=1
    fi
    printf "  ops %s  errors %s  shed %s  | all p50/p99 ms %s / %s\n" \
      "$(printf '%s' "$json" | jq -r '.ops // 0')" "$(printf '%s' "$json" | jq -r '.errors // 0')" "$(printf '%s' "$json" | jq -r '.shed_tenants // 0')" \
      "$(printf '%s' "$json" | jq -r '(.oneshot_p50_us // 0) / 1000 | . * 100 | round / 100')" \
      "$(printf '%s' "$json" | jq -r '(.oneshot_p99_us // 0) / 1000 | . * 100 | round / 100')"
    printf "  FIRST-AFTER-GAP (gap >= %s ms): n %s  p50 %s ms  p95 %s ms  p99 %s ms  max %s ms\n" "$idle" \
      "$(printf '%s' "$json" | jq -r '.after_gap_ops // 0')" \
      "$(printf '%s' "$json" | jq -r '(.after_gap_p50_us // 0) / 1000 | . * 100 | round / 100')" \
      "$(printf '%s' "$json" | jq -r '(.after_gap_p95_us // 0) / 1000 | . * 100 | round / 100')" \
      "$(printf '%s' "$json" | jq -r '(.after_gap_p99_us // 0) / 1000 | . * 100 | round / 100')" \
      "$(printf '%s' "$json" | jq -r '(.after_gap_max_us // 0) / 1000 | . * 10 | round / 10')"
    printf "  drawn gap histogram (cumulative, seconds): %s\n" "$(printf '%s' "$json" | jq -c '.gap_hist_s // {}')"
    printf "  S3 GET: %s req (%s/s)  %s bytes (%s B/s)   seeds: %s  seed bytes: %s (%s B/s)\n" \
      "$getn" "$(awk -v x="$getn" -v s="$secs" 'BEGIN{printf "%.1f", x/s}')" "$getb" "$(awk -v x="$getb" -v s="$secs" 'BEGIN{printf "%.0f", x/s}')" \
      "$seeds" "$seedb" "$(awk -v x="$seedb" -v s="$secs" 'BEGIN{printf "%.0f", x/s}')"
    printf "  err reasons: %s\n" "$(printf '%s' "$json" | jq -c '.err_reasons // {}')"
    echo "  reopen-gap / cold-open histograms (count, mean ms, p50/p99 bucket bounds):"
    # repl_hist_report is generic over "series value" files, so it digests the shard series too.
    repl_hist_report "$sb" "$sa" | grep -E '^  fathom_shard_(reopen|cold_open).* n=' | sed 's/^/    /'
    echo "  A2 commit groups:"
    repl_hist_report "$hb" "$ha" | grep -E '^  fathom_replication_commit.* n=' | sed 's/^/    /'
    rm -f "$sb" "$sa" "$hb" "$ha"
    echo "  clock lags: $clock"
    if [ "${clock:-0}" -gt 0 ]; then echo "  WARNING: $clock 'clock lags' lines in round $round -- colima clock step, the round is INVALID"; rc=1; fi
    echo "RESULT $(printf '%s' "$json" | jq -c --argjson r "$round" --argjson retain "$retain" --argjson idle "$idle" --argjson gb "${getb:-0}" --argjson gn "${getn:-0}" --argjson seeds "${seeds:-0}" --argjson seedb "${seedb:-0}" --argjson clock "${clock:-0}" --argjson secs "$secs" '{arm:"tpc-churn",round:$r,retain_bytes:$retain,idle_ms:$idle,secs:$secs,ops,errors,after_gap_ops,after_gap_p50_us,after_gap_p99_us,s3_get_bytes:$gb,s3_get_reqs:$gn,seeds:$seeds,seed_bytes:$seedb,clock_lags:$clock}' 2>/dev/null || echo '{}')"
  done

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :shard_retain_local_bytes, 0); Application.put_env(:fathom, :shard_idle_ms, 20_000); Application.put_env(:fathom, :rebalancer_enabled, true)' >/dev/null
  done
  echo ""
  echo "  Read: compare FIRST-AFTER-GAP p50/p99 and S3 GET B/s across the retain=0 vs retain>0 rounds at the SAME idle_ms, and"
  echo "  idle 60000 vs 300000 at the SAME retain (their spread vs a repeated round is the noise floor). The gap histogram"
  echo "  must put a real share of gaps past idle_ms, or no reopen happened and the round measured nothing. Replication"
  echo "  ON: retention does not avoid the A2 re-seed (seed bytes), see review #13."
  return $rc
}

# -- msacc-poll [secs] [-- <chaos.sh args>] (review #21): is the poll thread busy? -------------
# `+IOt 4 +IOp 2` shipped unmeasured. This samples :msacc on EVERY node in parallel for <secs> (default 60)
# and prints the poll / scheduler / dirty busy% (busy excl. :other; spin counted apart). With
# `-- tpc-fleet 1024` the named arm runs underneath the sample; with no command, start the load yourself
# in another shell and run this beside it. Verdict (review #21): poll < 1% on every node => close with no
# A/B; else the A/B is ERL_ZFLAGS="+IOt 1 +IOp 1" (fleet up with it) against the default, ~20 min.
cmd_msacc_poll() {
  local secs=60 n out sub=() script worst=0 v
  if [ $# -gt 0 ] && [ "$1" != "--" ]; then secs=$1; shift; fi
  if [ "${1:-}" = "--" ]; then shift; sub=("$@"); fi
  is_num "$secs" || { r9_fail "secs must be an integer"; return 1; }
  out=$(mktemp -d)
  script=$(cat <<EOS
:msacc.start($((secs * 1000)))
d = :msacc.stats()
for {t, l} <- Enum.group_by(d, & &1.type), t in [:scheduler, :dirty_io_scheduler, :dirty_cpu_scheduler, :poll] do
  sum = fn k -> l |> Enum.map(fn x -> Map.get(x.counters, k, 0) end) |> Enum.sum() end
  tot = l |> Enum.map(fn x -> x.counters |> Map.values() |> Enum.sum() end) |> Enum.sum()
  pct = fn v -> if tot > 0, do: Float.round(v / tot * 100, 2), else: 0.0 end
  IO.puts("MSACC\t#{t}\t#{length(l)}\t#{pct.(tot - sum.(:sleep) - sum.(:other))}\t#{pct.(sum.(:other))}")
end
EOS
)
  echo "msacc-poll: ${secs}s on ${#NODES[@]} nodes (parallel), running ${#sub[@]} sub-command words"
  for n in "${NODES[@]}"; do
    ( rpc "$n" "$script" > "$out/$n.txt" ) &
  done
  if [ ${#sub[@]} -gt 0 ]; then "$0" "${sub[@]}" > "$out/sub.txt" 2>&1 || echo "WARNING: the sub-command exited non-zero (see its output below)"; fi
  wait
  printf '  %-9s %-20s %5s %9s %9s\n' node type "n" "busy%" "other%"
  for n in "${NODES[@]}"; do
    awk -F'\t' -v node="$n" '$1 == "MSACC" { printf "  %-9s %-20s %5s %9s %9s\n", node, $2, $3, $4, $5 }' "$out/$n.txt"
    v=$(awk -F'\t' '$1 == "MSACC" && $2 == "poll" { print $4 }' "$out/$n.txt")
    [ -n "$v" ] || { r9_fail "no poll row from $n (rpc failed or msacc unavailable)"; rm -rf "$out"; return 1; }
    worst=$(awk -v a="$worst" -v b="$v" 'BEGIN{print (b > a) ? b : a}')
  done
  if [ -f "$out/sub.txt" ]; then echo; echo "  --- sub-command output ---"; sed 's/^/  | /' "$out/sub.txt"; fi
  echo ""
  if awk -v w="$worst" 'BEGIN{exit !(w < 1.0)}'; then
    echo "  worst poll busy% = $worst  (< 1%): close review #21 without the A/B."
  else
    echo "  worst poll busy% = $worst  (>= 1%): run the +IOt 1 +IOp 1 A/B."
  fi
  rm -rf "$out"
}

# disk-cap [show|probe]: check that RIG_DISK_CAP's cap is applied where it matters (expert review
# 2026-10-29 #16). `show` (default) reads each node's cgroup `io.max` and compares the major:minor it
# names with the major:minor of the whole-disk device in the colima VM (a cap on the wrong device, or
# none, reads as OK in `compose ps` and silently measures the uncapped rig). `probe` then writes through
# the cap from inside fathom1: 4 parallel direct writers of 1 MiB blocks (bandwidth; expect about the
# cap, 125 MiB/s = ~131 MB/s as dd prints it) and of 4 KiB blocks (IOPS; expect at most the cap) on
# /data and on /data/replicas. Unthrottled, the same probe on a virtio disk reads several times higher.
# The probe writes ~1 GiB to a scratch file under /data and removes it; run it BEFORE the load, never
# during. The IOPS figure is a ceiling check, not a calibration: a device that cannot reach the cap
# at this queue depth reads below it for reasons unrelated to the cap.
cmd_disk_cap() {
  local sub=${1:-show} n dev mm iomax bad=0
  [ -n "${RIG_DISK_CAP:-}" ] || echo "disk-cap: RIG_DISK_CAP is not set on this invocation, so the cap tested below is whatever the running containers were started with; RIG_DATA_DEV / RIG_REPLICA_DEV must be exported to name the device(s) to check" >&2
  case $sub in
    show)
      [ -n "${RIG_DATA_DEV:-}" ] || { echo "disk-cap show: RIG_DATA_DEV is not set (RIG_DISK_CAP=gp3 resolves it)" >&2; return 1; }
      for dev in "$RIG_DATA_DEV" "${RIG_REPLICA_DEV:-}"; do
        [ -n "$dev" ] && echo "  VM device $dev -> major:minor $(rig_vm_majmin "$dev")"
      done
      for n in "${NODES[@]}"; do
        iomax=$(compose exec -T "$n" sh -c 'cat /sys/fs/cgroup/io.max 2>/dev/null || cat /sys/fs/cgroup/blkio/blkio.throttle.write_bps_device 2>/dev/null' | tr -d '\r' | tr '\n' ';')
        echo "  $n io.max: ${iomax:-<none: no cap applied>}"
        for dev in "$RIG_DATA_DEV" "${RIG_REPLICA_DEV:-}"; do
          [ -n "$dev" ] || continue
          mm=$(rig_vm_majmin "$dev")
          # cgroup v2 io.max: `<maj:min> rbps=N wbps=N riops=N wiops=N`; v1 write_bps_device: `<maj:min> N`.
          case "$iomax" in
            *"$mm "wbps=[0-9]*|*"$mm "[0-9]*|*"$mm "rbps=*" wbps="[0-9]*) ;;
            *) echo "    MISMATCH: $n has no write cap on $dev ($mm)"; bad=1 ;;
          esac
        done
      done
      if [ "$bad" = 0 ]; then
        echo "disk-cap: OK - every node's io.max names the capped device(s)"
      else
        echo "disk-cap: the cap is NOT applied as intended; do not trust a run on this fleet"
        return 1
      fi
      ;;
    probe)
      local d
      for d in /data /data/replicas; do
        echo "  --- fathom1:$d on $(compose exec -T fathom1 sh -c "mkdir -p $d; df -P $d | tail -1" | tr -d '\r' | tr -s ' ' | cut -d' ' -f1,6)"
        compose exec -T fathom1 sh -c "
          s=\$(date +%s%N)
          for i in 1 2 3 4; do dd if=/dev/zero of=$d/.cap-probe.\$i bs=1M count=64 oflag=direct 2>/dev/null & done; wait
          e=\$(date +%s%N)
          sz=\$(stat -c %s $d/.cap-probe.1 2>/dev/null)
          [ \"\$sz\" = 67108864 ] || echo \"  probe write FAILED (size \${sz:-none}); O_DIRECT unsupported here?\"
          echo \"  bandwidth: \$(( 256 * 1000000000 / (e - s) )) MiB/s over 4 x 64 MiB direct 1M writes (cap $((${RIG_CAP_BPS:-131072000} / 1048576)) MiB/s)\"
          s=\$(date +%s%N)
          for i in 1 2 3 4; do dd if=/dev/zero of=$d/.cap-probe.\$i bs=4k count=2000 oflag=direct 2>/dev/null & done; wait
          e=\$(date +%s%N)
          echo \"  iops:      \$(( 8000 * 1000000000 / (e - s) )) over 4 x 2000 direct 4k writes (cap ${RIG_CAP_IOPS:-3000})\"
          rm -f $d/.cap-probe.*"
      done
      ;;
    *) echo "usage: disk-cap [show|probe]" >&2; return 64 ;;
  esac
}

# tpcc-fleet: the TPC-C analog of tpc-fleet — N concurrent TENANTS, each its own shard running a
# 1-warehouse TPC-C mix (heavier: value-fed, multi-statement, held streams), swept by tenant count.
# Reads aggregate tpmC + txn/s and the per-node split, like tpc-fleet. This is the multi-tenant path
# (partition across the fleet), NOT the single-shard convoy that `tpcc` (the W-sweep) exercises.
# ELIXIR-ONLY (the python driver has no tpcc-fleet mode), so it forces TPC_DRIVER=elixir; combine
# with TPC_NET=container to drive in-network. Small default --scale keeps each tenant's seed light
# at thousands of shards.
cmd_tpcc_fleet() {
  local clients_csv=${1:-"8,16,32,64"} per_client=${2:-100} scale=${3:-0.005}
  local ncount=${#NODES[@]}
  local TPC_DRIVER=elixir
  echo "tpcc-fleet: multi-tenant TPC-C across $ncount nodes (one 1-warehouse TPC-C shard per tenant, $TPC_NET driver)" >&2
  echo "  sweep tenants=$clients_csv, $per_client txns/tenant, scale $scale — aggregate tpmC + per-node split" >&2

  local n
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, false); Application.put_env(:fathom, :shard_idle_ms, 900_000); Fathom.ShardLoad.reset()' >/dev/null
  done

  tpc_prewarm

  local rtt; rtt=$(tpc_run rtt --domain "$DOMAIN" --shard rttprobe --samples 200 2>/dev/null | jq -r '.rtt_p50_us // 0')
  echo "" >&2
  echo "  cross-LB warm SELECT 1 RTT p50: $(awk -v x="$rtt" 'BEGIN{printf "%.0f", x}')µs (the per-statement network floor)"
  echo ""
  echo "  --- TPC-C throughput vs tenant concurrency (one 1-wh TPC-C per tenant, no cross-tenant contention) ---"
  printf "  %-9s %9s %10s %10s %9s %9s %6s\n" tenants txns "tpmC" "txn/s" "p50 ms" "p99 ms" errs
  local c txns json tpmc tps p50 p99 errs
  local IFS=,
  set -f; set -- $clients_csv; set +f
  unset IFS
  for c in "$@"; do
    txns=$(( per_client * c ))
    json=$(tpc_run tpcc-fleet --domain "$DOMAIN" --shard "tcfleet$c" \
      --txns "$txns" --clients "$c" --scale "$scale" 2>/dev/null)
    tpmc=$(printf '%s' "$json" | jq -r '.tpcc_fleet_tpmc // 0')
    tps=$(printf '%s' "$json" | jq -r '.tpcc_fleet_tps // 0')
    p50=$(printf '%s' "$json" | jq -r '.tpcc_fleet_p50_us // 0')
    p99=$(printf '%s' "$json" | jq -r '.tpcc_fleet_p99_us // 0')
    errs=$(printf '%s' "$json" | jq -r '.errors // 0')
    printf "  %-9s %9s %10s %10s %9s %9s %6s\n" "$c" "$txns" "$tpmc" "$tps" \
      "$(awk -v x="$p50" 'BEGIN{printf "%.2f", x/1000}')" \
      "$(awk -v x="$p99" 'BEGIN{printf "%.2f", x/1000}')" "$errs"
  done

  echo ""
  echo "  --- per-node distribution (the LB keyspace-partition carrying the TPC-C load) ---"
  printf "  %-9s %10s %12s\n" node "shards" "queries"
  local dist; dist=$(mktemp)
  local total_shards=0 total_q=0 sh q
  for n in "${NODES[@]}"; do
    read -r sh q <<< "$(rpc "$n" 'ms = Enum.filter(Fathom.ShardLoad.snapshot(), fn m -> String.starts_with?(m.shard_id, "tcfleet") end); IO.puts("#{length(ms)} #{Enum.reduce(ms, 0, fn m, a -> a + m.queries end)}")')"
    sh=${sh:-0}; q=${q:-0}
    printf "  %-9s %10s %12s\n" "$n" "$sh" "$q"
    total_shards=$(( total_shards + sh )); total_q=$(( total_q + q ))
    echo "$sh" >> "$dist"
  done
  echo ""
  local minh maxh; minh=$(sort -n "$dist" | head -1); maxh=$(sort -n "$dist" | tail -1)
  echo "  fleet:  $total_shards TPC-C tenant shards over $ncount nodes ($total_q queries recorded), spread $(awk -v a="$maxh" -v b="$minh" 'BEGIN{printf "%.2f", (b>0)?a/b:0}')x (1.00 = perfect)."
  echo "          Each tenant is its own 1-warehouse TPC-C file on the node the LB hashed it to, so the"
  echo "          value-fed multi-statement load partitions across the fleet — the multi-tenant path, not"
  echo "          the single-shard convoy that \`tpcc\` (the W-sweep) exercises. Absolute is CPU-bound by"
  echo "          this one 12-vCPU VM; on N machines the partitioned work is ~N×."
  rm -f "$dist"

  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :rebalancer_enabled, true); Application.put_env(:fathom, :shard_idle_ms, 20_000)' >/dev/null
  done
}

# -- rollout: fleet SCHEMA-MIGRATION throughput — the second half of expert review 2026-08-01 #43.
#
# The first half put `rate_per_hour` + `eta_seconds` on `Migrator.status/0` so an operator can SEE
# the rollout move. This is the half that gives `:reconcile_batch_size` an evidence base: seed N
# tenants at v1, release v2, run the sweep, and measure what the engine actually converges at —
# shards/s wall-clock, the rate the gate reports, and which node did the work.
#
# Why this cannot be an in-process benchmark: `copy_keystone_rows_per_s` measures ONE shard's copy
# loop. Fleet rollout throughput is a different quantity — Oban's `migrations: 10` per node × 5
# nodes contending on one Postgres, each job doing its own S3 pull + replay + fenced flush + cutover.
# Only the rig has all of that at once.
#
# The per-node split is read from `[:fathom, :migrator, :shard_migrated]`, this run's other subject:
# the rig is the event's first real consumer, and summing it against the shards that actually moved
# is what proves it fires once per migration rather than once per ATTEMPT (a retry-inflated counter
# would read as throughput the fleet never had — the exact failure the telemetry half exists to
# avoid). Cross-checked against the directory, which is the independent witness.
cmd_rollout() {
  local tenants=${1:-200} limit=${2:-0} timeout_s=${3:-600}
  [ "$limit" -gt 0 ] 2>/dev/null || limit=$tenants
  local ncount=${#NODES[@]} n i t

  echo "rollout: fleet schema-migration throughput — $tenants tenants across $ncount nodes"
  echo ""

  # -- 0. Preflight: prove THIS image carries the code under test ---------------------------------
  # `./chaos.sh up` does NOT build (cmd_up is `compose up -d`), so the rig will happily run a
  # weeks-old image and report a confident number for code that is not the code under test. On
  # 2026-08-02 both `smoke` and `deploy` passed that way. Assert the change's own observable before
  # anything else: no rate_per_hour ⇒ the image predates the first half and every number below
  # would be meaningless.
  local probe
  probe=$(rpc fathom1 'IO.puts(if Map.has_key?(Fathom.Migrator.status(), :rate_per_hour), do: "yes", else: "no")' | head -1)
  if [ "$probe" != "yes" ]; then
    echo "ABORT: Migrator.status/0 has no :rate_per_hour on this image."
    echo "       That means the image predates the change under test. 'up' does not build:"
    echo "         ./chaos.sh build && ./chaos.sh up"
    return 1
  fi
  echo "preflight: status/0 carries rate_per_hour + eta_seconds on this image ✓"

  # -- 1. Quiet everything that would migrate a shard the sweep did not enqueue -------------------
  # migrate-on-touch defaults :off, but the rig is a shared box and an env var can turn it on;
  # forcing it makes this run's numbers attributable to the sweep alone. The rebalancer would move
  # a shard mid-migration (safe — the lease fences it — but it blurs the per-node split we read).
  # Idle-drop stays at rig default: a migration drains the coordinator anyway.
  for n in "${NODES[@]}"; do
    rpc "$n" 'Application.put_env(:fathom, :migrate_on_touch, :off); Application.put_env(:fathom, :rebalancer_enabled, false)' >/dev/null
  done

  # -- 1b. Clear OTHER steps' shards out of the directory -----------------------------------------
  # `Migrator.rollout/1` sweeps every active shard below HEAD, so `smoke`'s five tenants (and any
  # other step's leftovers) get enqueued alongside ours — and they have no `app_thing` table, so
  # they fail the replay and quarantine. Five bogus `migration_failed` rows in the output of a
  # throughput run is noise that reads like a real failure.
  #
  # They also never converge, which puts a permanent floor under `status/0`: the first trial run of
  # this step sat at `laggards=5` and `eta=1500s` forever, and its wall-clock "throughput" was the
  # timeout rather than the work. That is `status/0` reporting correctly on a fleet that genuinely
  # has five shards nothing will ever migrate; it is the RIG that is wrong, not the gate.
  #
  # Deleting the row is rig hygiene, the same contract as `seed()` truncating `kv`: every run starts
  # fresh. It is safe here and ONLY here — a directory row is re-created at v0 by `resolve/1` on the
  # next touch, and the shard FILE is untouched. Do not copy this into production tooling; the
  # supported way to remove a tenant is `Fathom.Tenants.delete/1`, which tombstones.
  #
  # ALL rows, including this step's own from a previous run. The first version excluded `roll%` to
  # keep "our" tenants, which was backwards: a prior run's tenants sit at ITS target, one version
  # below the new HEAD, so they are laggards too — the run started at `laggards=24` for 12 tenants
  # and the progress query could have counted them. Seeding re-registers every tenant we need.
  local cleared
  cleared=$(rpc fathom1 'IO.puts(elem(Fathom.Repo.delete_all(Fathom.Directory.Shard), 0))' | head -1)
  is_num "$cleared" || cleared=0
  echo "rig hygiene: cleared $cleared directory rows (leftovers are laggards, get swept in, and quarantine)"

  # -- 2. Per-node counter on the event under test ------------------------------------------------
  # :counters in :persistent_term, not ETS: the handler outlives the `rpc` process that attached it
  # (an ETS table owned by that process would vanish the moment rpc returns, and the run would
  # report zero migrations on every node).
  for n in "${NODES[@]}"; do
    rpc "$n" '
      :telemetry.detach("rig-rollout")
      ref = :counters.new(1, [:write_concurrency])
      :persistent_term.put(:rig_rollout_ctr, ref)
      :telemetry.attach("rig-rollout", [:fathom, :migrator, :shard_migrated],
        fn _e, _m, _meta, _c -> :counters.add(ref, 1, 1) end, nil)' >/dev/null
  done

  # -- 3. Seed N tenants at the CURRENT head ------------------------------------------------------
  # Version numbers are computed, never hardcoded: the release table is durable across rig runs, so
  # a second `release(2, ...)` collides on the unique version, HEAD stays put, and the sweep enqueues
  # nothing — a run that looks instant and measured nothing. Seed at HEAD, release HEAD+1.
  local base; base=$(rpc fathom1 'IO.puts(Fathom.Migrator.head())' | head -1)
  is_num "$base" || base=0
  local target=$(( base + 1 ))

  # Through the LB, so each tenant is born on the node the consistent hash gives it — the same
  # partition the rollout then has to work across. `PRAGMA user_version` is the shard file's own
  # stamp (one of the three the migration engine keeps in agreement); the directory's copy is set
  # by cutover below. Ids carry no underscore: `_` is a single-character wildcard in SQL LIKE, and
  # the progress query below matches on `roll%`.
  echo "seeding $tenants tenants at v$base through the LB (target v$target) ..."
  local seed_start; seed_start=$(now_ms)
  local workers=12 w
  for w in $(seq 1 "$workers"); do
    ( local j=$w
      while [ "$j" -le "$tenants" ]; do
        t="roll$j"
        sql "$t" "CREATE TABLE IF NOT EXISTS app_thing (id INTEGER PRIMARY KEY, name TEXT)" >/dev/null 2>&1
        sql "$t" "CREATE TABLE IF NOT EXISTS django_migrations (id INTEGER PRIMARY KEY, app TEXT, name TEXT, applied TEXT)" >/dev/null 2>&1
        sql "$t" "INSERT INTO django_migrations (app, name, applied) VALUES ('app', '0001', 'now')" >/dev/null 2>&1
        sql "$t" "PRAGMA user_version = $base" >/dev/null 2>&1
        j=$(( j + workers ))
      done ) &
  done
  wait
  echo "  seeded in $(( ($(now_ms) - seed_start) / 1000 ))s"

  # The migration pulls each shard's LIVE OBJECT from MinIO, not the owner's local file, so the
  # seeded bytes have to reach storage before the sweep starts. Flush on every node: the non-owners
  # no-op. Without this the copy replays onto a stale file and every shard quarantines.
  echo "flushing v$base to storage ..."
  for n in "${NODES[@]}"; do
    rpc "$n" "Enum.each(1..$tenants, fn i -> Fathom.Shards.flush(\"roll#{i}\") end)" >/dev/null 2>&1 || true
  done

  # Directory to match the file. cutover/2 is the same call the engine uses.
  rpc fathom1 "Enum.each(1..$tenants, fn i -> Fathom.Directory.cutover(\"roll#{i}\", $base) end)" >/dev/null

  # -- 4. Release HEAD+1 and take the pre-rollout reading -----------------------------------------
  # The added column is version-scoped: rerunning the step on the same rig replays a DIFFERENT
  # ALTER, so a second run cannot die on "duplicate column name".
  rpc fathom1 "Fathom.Migrator.release($target, \"rig_v$target\", [\"ALTER TABLE app_thing ADD COLUMN c_v$target TEXT\", \"INSERT INTO django_migrations (app, name, applied) VALUES ('app', 'rig_$target', 'now')\"])" >/dev/null

  # Roll-set progress, the run's own clock. Separate from status/0's fleet-wide laggards on purpose:
  # this counts only the tenants THIS run seeded, so the throughput number is the work we asked for.
  _rdone() {
    rpc fathom1 "
      import Ecto.Query
      IO.puts(Fathom.Repo.aggregate(from(s in Fathom.Directory.Shard,
        where: s.status == \"active\" and s.schema_version == $target and like(s.shard_id, \"roll%\")), :count))" | head -1
  }
  echo ""
  _rstatus() {
    rpc fathom1 's = Fathom.Migrator.status(); IO.puts("#{s.head} #{s.laggards} #{s.failed} #{s.rate_per_hour} #{s.eta_seconds || -1}")' | head -1
  }
  local h0 l0 f0 r0 e0
  read -r h0 l0 f0 r0 e0 <<< "$(_rstatus)"
  echo "  pre-rollout:  head=$h0 laggards=$l0 failed=$f0 rate=$r0/h eta=$( [ "$e0" = "-1" ] && echo null || echo "${e0}s" )"

  # -- 5. Sweep ------------------------------------------------------------------------------------
  local start_ms; start_ms=$(now_ms)
  local enq; enq=$(rpc fathom1 "{:ok, c} = Fathom.Migrator.rollout($limit); IO.puts(c)" | head -1)
  is_num "$enq" || enq=0
  echo "  enqueued $enq migration jobs (Oban migrations queue, 10/node × $ncount nodes)"
  echo ""
  printf "  %8s %10s %9s %8s %11s %10s\n" "t+s" "done/$tenants" laggards failed "rate/h" "eta"

  # `work_ms` is the clock that matters: time from the sweep to the LAST shard that actually moved,
  # not the loop's total runtime. Dividing by the loop instead turned a real 13 shards/s into a
  # reported 0.3 — one straggler (a shard with an orphaned lock, see the straggler dump below) held
  # the loop to its 900s timeout while 299 of 300 had finished in 23s. A number that bad is a broken
  # measurement just as surely as a number that good.
  local elapsed_ms=0 h l f r e d converged=0 deadline_ms=$(( timeout_s * 1000 ))
  local last_d=0 work_ms=1
  while [ "$elapsed_ms" -lt "$deadline_ms" ]; do
    sleep 3
    elapsed_ms=$(( $(now_ms) - start_ms ))
    d=$(_rdone); is_num "$d" || continue
    read -r h l f r e <<< "$(_rstatus)"
    is_num "$l" || l=0
    printf "  %8s %10s %9s %8s %11s %10s\n" "$(( elapsed_ms / 1000 ))" "$d" "$l" "$f" "$r" \
      "$( [ "$e" = "-1" ] && echo "null" || echo "${e}s" )"
    if [ "$d" -gt "$last_d" ]; then last_d=$d; work_ms=$elapsed_ms; fi
    if [ "$d" -ge "$tenants" ]; then converged=1; break; fi
  done
  local total_ms=$(( $(now_ms) - start_ms )); [ "$total_ms" -gt 0 ] || total_ms=1
  [ "$work_ms" -gt 0 ] || work_ms=1

  # -- 6. Read back: throughput, the per-node split, and the two independent witnesses -------------
  echo ""
  local migrated; migrated=$(_rdone)
  is_num "$migrated" || migrated=0

  printf "  %-9s %12s\n" node "shard_migrated"
  local dist; dist=$(mktemp)
  local evt_total=0 c
  for n in "${NODES[@]}"; do
    c=$(rpc "$n" 'IO.puts(:counters.get(:persistent_term.get(:rig_rollout_ctr), 1))' | head -1)
    is_num "$c" || c=0
    printf "  %-9s %12s\n" "$n" "$c"
    evt_total=$(( evt_total + c ))
    echo "$c" >> "$dist"
  done
  local minc maxc; minc=$(sort -n "$dist" | head -1); maxc=$(sort -n "$dist" | tail -1)
  rm -f "$dist"

  echo ""
  echo "  throughput: $migrated shards migrated in $(awk -v x="$work_ms" 'BEGIN{printf "%.1f", x/1000}')s of work"
  echo "              = $(awk -v s="$migrated" -v m="$work_ms" 'BEGIN{printf "%.1f", s*1000/m}') shards/s"
  echo "              = ~$(awk -v s="$migrated" -v m="$work_ms" 'BEGIN{printf "%.0f", s*3600000/m}') shards/hour sustained"
  echo "              (vs :reconcile_batch_size default 100/hour — the cron throttle, not the engine)"
  [ "$work_ms" -lt "$total_ms" ] && \
    echo "              [loop ran $(awk -v x="$total_ms" 'BEGIN{printf "%.0f", x/1000}')s total; the tail was idle — see stragglers]"
  # Spread only reads as a number when every node did some work. An idle node is not a broken
  # partition here: migration work is drawn from ONE Oban queue in Postgres, not routed by the LB
  # hash, so with few jobs and 10 slots per node one node can legitimately take them all. That is a
  # different distribution mechanism from `density`/`tpc-fleet`, where the LB hash IS the split.
  if [ "$minc" -gt 0 ]; then
    echo "  split:      $evt_total events across $ncount nodes, min $minc / max $maxc (spread $(awk -v a="$maxc" -v b="$minc" 'BEGIN{printf "%.2f", a/b}')x, 1.00 = perfect)"
  else
    echo "  split:      $evt_total events across $ncount nodes, min $minc / max $maxc — a node drew no jobs"
    echo "              (Oban queue draw, not LB hash: $(( 10 * ncount )) slots fleet-wide, so a small batch can land on one node)"
  fi

  # The event's contract, checked rather than assumed: one per shard that MOVED. A retry-inflated
  # counter reads as throughput the fleet never had, so evt > migrated is a real failure here.
  if [ "$evt_total" -eq "$migrated" ] && [ "$migrated" -gt 0 ]; then
    echo "  telemetry:  PASS — shard_migrated fired exactly once per migrated shard ($evt_total = $migrated)"
  else
    echo "  telemetry:  MISMATCH — $evt_total events vs $migrated shards at v2 (expected equal)"
  fi

  # -- 7. Prove the schema actually changed. The whole run is worthless if the shards did not move;
  # a directory that says v2 over a file that never got the column is precisely the silent
  # corruption the three-place version stamp exists to prevent.
  local ok=0 bad=0
  for i in 1 3 7; do
    [ "$i" -le "$tenants" ] || continue
    if sql "roll$i" "SELECT c_v$target FROM app_thing" >/dev/null 2>&1 &&
       [ "$(sql "roll$i" "PRAGMA user_version" 2>/dev/null | val)" = "$target" ]; then
      ok=$(( ok + 1 ))
    else
      bad=$(( bad + 1 ))
    fi
  done
  echo "  schema:     $ok/$(( ok + bad )) sampled shards serve the v$target column at user_version=$target"

  if [ "$converged" -eq 1 ]; then
    echo "  verdict:    CONVERGED — all $tenants tenants reached v$target, failed=${f:-0}"
  else
    echo "  verdict:    TIMEOUT after ${timeout_s}s — $migrated/$tenants at v$target, failed=${f:-?}"
    echo ""
    # Name the stragglers AND their lock holder. Without this the operator sees "1 laggard, 0
    # failed" and has nothing to go on: the job is `scheduled`, not `retryable`, because a held
    # lease returns {:retry, _} -> {:snooze, 5}, which does not burn an attempt and never surfaces
    # as an error. The 2026-08-04 run needed a hand-written Ecto query to learn that one shard's
    # lease was held by a coordinator that no longer existed — that diagnosis belongs in the tool.
    echo "  stragglers (shard, directory version, lease holder):"
    rpc fathom1 "
      import Ecto.Query
      from(s in Fathom.Directory.Shard,
        where: s.status == \"active\" and s.schema_version < $target and like(s.shard_id, \"roll%\"),
        select: {s.shard_id, s.schema_version}, limit: 10)
      |> Fathom.Repo.all()
      |> Enum.each(fn {id, v} ->
        IO.puts(\"    #{id}  v#{v}  #{inspect(Fathom.Shard.Storage.lease_holder(id))}\")
      end)"
    echo "  note: a lease held by a LIVE node's coordinator never expires (liveness is the node's"
    echo "        heartbeat), so if that coordinator is already gone the migration snoozes forever."
    echo "        A client touch on the owning node reclaims + releases it and the next retry lands."
  fi

  # -- 8. Restore rig defaults --------------------------------------------------------------------
  for n in "${NODES[@]}"; do
    rpc "$n" ':telemetry.detach("rig-rollout"); Application.put_env(:fathom, :rebalancer_enabled, true)' >/dev/null
  done
  unset -f _rstatus _rdone
  [ "$converged" -eq 1 ]
}

# cmd_deploy — the clean-shutdown (rolling-deploy) verification: the herd analog of `failover`.
# `failover` SIGKILLs a node and measures the loss window; `deploy` SIGTERMs a node holding a HIGH
# open-shard count and proves the graceful path flushes EVERY open shard (zero loss) — the property
# a node-by-node upgrade relies on (docs/runbooks/deploy.md). We hold N shards open AND dirty by
# disabling idle-drop + the periodic flush on the target, so the ONLY thing that can persist their
# writes is the graceful-terminate flush. Then `docker stop` (SIGTERM -> BEAM init:stop -> supervised
# terminate -> each coordinator flushes within :shard_shutdown_ms) and verify every committed row
# survived via a survivor's cold-open from S3 (clean shutdown also RELEASES the leases, so a survivor
# acquires immediately — no TTL wait).
cmd_deploy() {
  local shards=${1:-200} node=${2:-fathom1}
  echo "clean-shutdown (deploy) verification: hold $shards open+dirty shards on $node, then SIGTERM"

  # Keep every seeded shard open AND dirty through the run: only the graceful terminate may flush.
  rpc "$node" 'Application.put_env(:fathom, :shard_idle_ms, 3_600_000); Application.put_env(:fathom, :shard_flush_interval_ms, 3_600_000); Application.put_env(:fathom, :max_open_shards, 100_000)' >/dev/null

  echo "seeding $shards shards directly on $node (each a committed seq=999) ..."
  local i s
  for i in $(seq 1 "$shards"); do
    s="deploy_${i}"
    sql_direct "$node" "$s" "CREATE TABLE IF NOT EXISTS kv (id INTEGER PRIMARY KEY AUTOINCREMENT, seq INTEGER)" >/dev/null 2>&1
    sql_direct "$node" "$s" "INSERT INTO kv (seq) VALUES (999)" >/dev/null 2>&1
  done

  local held; held=$(rpc "$node" 'IO.puts(Registry.count(Fathom.ShardRegistry))' | tr -dc 0-9)
  echo "  $node holds $held open coordinators (idle-drop + periodic flush disabled ⇒ all dirty)"

  local t0 t1
  t0=$(now_ms)
  "$DOCKER" stop -t 120 "$(cname "$node")" >/dev/null   # -t 120 so docker never premature-SIGKILLs
  t1=$(now_ms)
  echo "RESULT clean-shutdown: $((t1 - t0)) ms to graceful stop with $held open dirty shards ($(( (t1 - t0) / (held > 0 ? held : 1) )) ms/shard)"

  echo "verifying survival of all $shards shards via a survivor cold-open from S3 ..."
  local survivor lost=0 ok=0 got
  survivor=$(other_node "$node")
  for i in $(seq 1 "$shards"); do
    s="deploy_${i}"
    got=$(sql_direct "$survivor" "$s" "SELECT seq FROM kv LIMIT 1" 2>/dev/null | val 2>/dev/null)
    if [ "$got" = "999" ]; then ok=$((ok + 1)); else lost=$((lost + 1)); fi
  done
  echo "  survived: $ok / $shards   lost: $lost"
  if [ "$lost" -eq 0 ]; then
    echo "PASS: clean shutdown flushed every open dirty shard — zero loss (contrast: failover/kill loses unflushed)"
  else
    echo "FAIL: $lost shard(s) lost committed writes on a CLEAN shutdown — investigate :shard_shutdown_ms vs flush time"
  fi

  revive "$node"
}

# cmd_failover_herd — the failover HERD at density (expert review #39). `failover` measures ONE
# shard's re-home time; a real node death re-homes ALL its tenants onto survivors at once. This seeds
# N shards on a node, kills it, then fires all N requests through the LB CONCURRENTLY and reports the
# time-to-served distribution (p50/p90/p99/max + served/N) — the herd. The floor is the lease TTL + steal margin
# (~15s here): a silent-killed owner's shards are unstealable until its heartbeat lapses.
#
# It waits 8 s for "a durable flush", so it needs a fast flush like `failover` (round-8 herd run,
# 2026-10-23: at the rig's 300 s default nothing was flushed, so it measured never-flushed shards).
# Each request gives up at HERD_DEADLINE_S (default 120) and counts as unserved: a shard that never
# comes back used to spin its retry loop forever and hang the run.
cmd_failover_herd() {
  local shards=${1:-300} node=fathom1 deadline_ms=$(( ${HERD_DEADLINE_S:-120} * 1000 ))
  echo "failover-herd: $shards shards on $node — kill it, measure time-to-served across the herd"
  require_fast_flush failover-herd || return 1

  rpc "$node" 'Application.put_env(:fathom, :shard_idle_ms, 600_000); Application.put_env(:fathom, :max_open_shards, 100_000)' >/dev/null

  echo "seeding $shards shards on $node ..."
  local i s
  for i in $(seq 1 "$shards"); do
    s="herd_${i}"
    sql_direct "$node" "$s" "CREATE TABLE IF NOT EXISTS kv (id INTEGER PRIMARY KEY AUTOINCREMENT, seq INTEGER)" >/dev/null 2>&1
    sql_direct "$node" "$s" "INSERT INTO kv (seq) VALUES (1)" >/dev/null 2>&1
  done
  echo "waiting for a durable flush (a kill must lose nothing) ..."
  sleep 8

  local tmp; tmp=$(mktemp -d)
  echo "killing $node; firing $shards concurrent requests through the LB ..."
  local t0; t0=$(now_ms)
  silent_kill "$node"

  for i in $(seq 1 "$shards"); do
    (
      s="herd_${i}"
      until sql "$s" "SELECT seq FROM kv LIMIT 1" >/dev/null 2>&1; do
        [ $(($(now_ms) - t0)) -ge "$deadline_ms" ] && exit 0
        sleep 0.05
      done
      echo $(($(now_ms) - t0)) >"$tmp/$i"
    ) &
    # Bound the fork fan-out in waves of 150 so the driver host isn't the bottleneck.
    if [ $((i % 150)) -eq 0 ]; then wait; fi
  done
  wait

  /usr/bin/python3 - "$tmp" "$shards" <<'PY'
import sys, os, glob
tmp, n = sys.argv[1], int(sys.argv[2])
vals = sorted(int(open(f).read().strip()) for f in glob.glob(os.path.join(tmp, '*')) if open(f).read().strip())
def pct(p):
    return vals[min(len(vals) - 1, int(p / 100 * len(vals)))] if vals else 0
print(f"RESULT failover-herd: served {len(vals)}/{n}  p50={pct(50)}ms  p90={pct(90)}ms  p99={pct(99)}ms  max={max(vals) if vals else 0}ms")
print("  (floor ~= lease TTL + steal margin; the spread above it is the concurrent cold-open/pool cost)")
PY
  rm -rf "$tmp"

  revive "$node"
}

# -- repl-cpu: CPU attribution for A2 replication on the saturated rig (expert review 2026-10-19 #15) ---
# The rig is CPU-saturated (~20 runnable on 12 schedulers), so p99 is queueing and an idle-box per-call
# microsecond cannot show the hop or run-queue cost. This attributes the CPU instead: while a tpc-fleet
# load runs, every node is sampled IN PARALLEL for TICKS windows of TICK_S seconds; each window takes, on
# the node, a :reductions delta per ROLE (module.function of the process's initial call: Session, Shipper,
# the follower reader / per-connection workers / per-shard tasks, ...), the summed run-queue length, an
# :msacc busy% per scheduler type (scheduler, dirty_io_scheduler, dirty_cpu_scheduler, poll), and the
# delta of replicated commits (fathom_replication_commit_duration_count{outcome="ok"}).
# Expert review 2026-10-20 #16/#26: msacc busy% now excludes :other (busy-wait spin) and prints
# :other / emulator / nif separately, `scheduler_wall_time` is added per scheduler type, the
# normal / dirty-CPU / dirty-IO run queues are sampled every 100 ms (mean, p99, nonzero fraction), and
# roles also come from Process.set_label (the follower per-shard workers and push tasks are
# spawn_opt funs, initial_call {:erlang,:apply,2}); an "unattributed" row = node-total reductions minus
# the attributed roles. Per-txn dirty job counts (trace call_count on the NIFs) are NOT implemented.
# Reductions are
# summed only over processes alive at BOTH ends of a window, so short-lived tasks that start and die
# inside one window are UNDERCOUNTED (a lower bound for those roles; the long-lived Session / Shipper /
# follower workers are exact). The driver (tpc-fleet) is launched in the background; sampling starts once
# fathom1's ShardLoad query counter moves >= REPL_CPU_MIN_QPS per second (the prewarm phase is skipped).
#   env: REPL_CPU_TICKS=12  REPL_CPU_TICK_S=5  REPL_CPU_MIN_QPS=2000  REPL_CPU_WAIT_S=900
# Run twice for the A/B the finding asks for: fleet up with REPLICATION_ENABLED=true, then false.
repl_cpu_node_script() { # args: tick_ms
  cat <<EOS
tick = $1
role = fn p ->
  lbl =
    case Process.info(p, :label) do
      {:label, l} when l != :undefined and l != nil -> l
      _ -> nil
    end

  ic =
    case Process.info(p, :dictionary) do
      {:dictionary, d} -> Keyword.get(d, :"\$initial_call")
      _ -> nil
    end

  ic =
    ic ||
      case Process.info(p, :initial_call) do
        {:initial_call, mfa} -> mfa
        _ -> nil
      end

  cond do
    lbl != nil ->
      "label=" <> inspect(lbl)

    true ->
      case ic do
        {m, f, _} ->
          ms = inspect(m)
          if String.contains?(ms, "Replication"), do: ms <> "." <> to_string(f), else: nil

        _ ->
          nil
      end
  end
end

snap = fn ->
  for p <- Process.list(), r = role.(p), r != nil, {:reductions, red} <- [Process.info(p, :reductions)], into: %{}, do: {p, {r, red}}
end

commits = fn ->
  Fathom.Telemetry.scrape()
  |> IO.iodata_to_binary()
  |> String.split("\n")
  |> Enum.filter(&(String.starts_with?(&1, "fathom_replication_commit_duration_count") and String.contains?(&1, ~s(outcome="ok")) and String.contains?(&1, ~s(mode="tenant"))))
  |> Enum.map(fn l -> l |> String.split(" ") |> List.last() |> String.trim() |> String.to_integer() end)
  |> Enum.sum()
end

queries = fn -> Fathom.ShardLoad.snapshot() |> Enum.reduce(0, fn m, a -> a + m.queries end) end

# Run-queue sampler (expert review 2026-10-20 #16): the dirty-IO queue is the LAST element of
# run_queue_lengths_all (dirty CPU is second-last, the rest are normal). Sampled every 100 ms across
# the window instead of one instantaneous end sample.
sampler =
  Task.async(fn ->
    deadline = System.monotonic_time(:millisecond) + tick

    loop = fn loop, acc ->
      if System.monotonic_time(:millisecond) >= deadline do
        acc
      else
        q = :erlang.statistics(:run_queue_lengths_all)
        {dio, rest} = List.pop_at(q, -1)
        {dcpu, normal} = List.pop_at(rest, -1)
        Process.sleep(100)
        loop.(loop, [{Enum.sum(normal), dcpu, dio} | acc])
      end
    end

    loop.(loop, [])
  end)

# scheduler_wall_time is ref-counted per process: this one process turns it on and reads both ends.
:erlang.system_flag(:scheduler_wall_time, true)
a = snap.()
red_total0 = :erlang.statistics(:reductions) |> elem(0)
c0 = commits.()
q0 = queries.()
sw0 = :erlang.statistics(:scheduler_wall_time_all) |> Enum.sort()
:msacc.start(tick)
d = :msacc.stats()
sw1 = :erlang.statistics(:scheduler_wall_time_all) |> Enum.sort()
:erlang.system_flag(:scheduler_wall_time, false)
b = snap.()
red_total1 = :erlang.statistics(:reductions) |> elem(0)
c1 = commits.()
q1 = queries.()
qs = Task.await(sampler, tick + 5_000)

roles =
  for {p, {r, red1}} <- b, {^r, red0} <- [Map.get(a, p)], reduce: %{} do
    acc -> Map.update(acc, r, {1, red1 - red0}, fn {n, s} -> {n + 1, s + (red1 - red0)} end)
  end

Enum.each(roles, fn {r, {n, s}} -> IO.puts("ROLE\t#{r}\t#{n}\t#{s}") end)
# Node-total reductions (every process, incl. ones that died inside the window) so the report can
# print an UNATTRIBUTED row (expert review 2026-10-20 #26).
IO.puts("TOTALRED\t#{red_total1 - red_total0}")
IO.puts("COMMITS\t#{c1 - c0}")
IO.puts("QUERIES\t#{q1 - q0}")

n = max(length(qs), 1)
normal_mean = Enum.sum(for {x, _, _} <- qs, do: x) / n
dcpu_mean = Enum.sum(for {_, x, _} <- qs, do: x) / n
dio = for {_, _, x} <- qs, do: x
dio_sorted = Enum.sort(dio)
dio_p99 = if dio_sorted == [], do: 0, else: Enum.at(dio_sorted, min(length(dio_sorted) - 1, trunc(0.99 * length(dio_sorted))))
dio_nz = Enum.count(dio, &(&1 > 0)) / n
IO.puts("RQ\t#{Float.round(normal_mean, 2)}\t#{Float.round(dcpu_mean, 2)}\t#{Float.round(Enum.sum(dio) / n, 2)}\t#{dio_p99}\t#{Float.round(dio_nz, 3)}\t#{length(qs)}")

# msacc: non-extended, so busy-waiting (scheduler spin) is charged to :other. Report busy EXCLUDING
# :other as the real-work figure, and :other (spin + unaccounted) separately; busy_incl is the old,
# spin-inflated number. emulator/nif/gc/check_io are the named work states.
for {t, l} <- Enum.group_by(d, & &1.type), t in [:scheduler, :dirty_io_scheduler, :dirty_cpu_scheduler, :poll] do
  sum = fn k -> l |> Enum.map(fn x -> Map.get(x.counters, k, 0) end) |> Enum.sum() end
  tot = l |> Enum.map(fn x -> x.counters |> Map.values() |> Enum.sum() end) |> Enum.sum()
  pct = fn v -> if tot > 0, do: Float.round(v / tot * 100, 1), else: 0.0 end
  other = sum.(:other)
  sleep = sum.(:sleep)
  nif = sum.(:nif)
  IO.puts("MSACC\t#{t}\t#{pct.(tot - sleep - other)}\t#{pct.(other)}\t#{pct.(sum.(:emulator))}\t#{pct.(nif)}\t#{pct.(tot - sleep)}")
end

# scheduler_wall_time (active/total per scheduler id) by type; ids past normal+dirty_cpu are dirty IO.
{ns, nc} = {:erlang.system_info(:schedulers), :erlang.system_info(:dirty_cpu_schedulers)}
ty = fn id -> cond do id <= ns -> :scheduler; id <= ns + nc -> :dirty_cpu_scheduler; true -> :dirty_io_scheduler end end

sw =
  for {{id, a1, t1}, {id, a0, t0}} <- Enum.zip(sw1, sw0), reduce: %{} do
    acc -> Map.update(acc, ty.(id), {a1 - a0, t1 - t0}, fn {x, y} -> {x + a1 - a0, y + t1 - t0} end)
  end

for {t, {act, tot}} <- sw do
  IO.puts("SWT\t#{t}\t#{if tot > 0, do: Float.round(act / tot * 100, 1), else: 0.0}")
end
EOS
}

cmd_repl_cpu() {
  local tenants=${1:-1024}
  local ticks=${REPL_CPU_TICKS:-12} tick_s=${REPL_CPU_TICK_S:-5} min_qps=${REPL_CPU_MIN_QPS:-2000}
  local wait_s=${REPL_CPU_WAIT_S:-900}
  local out; out=$(mktemp -d)
  local script; script=$(repl_cpu_node_script $(( tick_s * 1000 )))
  local qsum='IO.puts(Fathom.ShardLoad.snapshot() |> Enum.reduce(0, fn m, a -> a + m.queries end))'
  echo "repl-cpu: tpc-fleet $tenants tenants, ${ticks}x${tick_s}s windows on ${#NODES[@]} nodes (parallel)" >&2

  cmd_tpc_fleet "$tenants" >"$out/fleet.txt" 2>&1 &
  local fleet_pid=$!

  # Wait for load: fathom1's ShardLoad query counter must advance >= min_qps per second.
  local waited=0 q0 q1 rate=0
  while [ "$waited" -lt "$wait_s" ] && kill -0 "$fleet_pid" 2>/dev/null; do
    q0=$(rpc fathom1 "$qsum" | tail -1)
    sleep 2; waited=$(( waited + 2 ))
    q1=$(rpc fathom1 "$qsum" | tail -1)
    rate=$(( (${q1:-0} - ${q0:-0}) / 2 ))
    [ "$rate" -ge "$min_qps" ] && break
  done
  if [ "$rate" -lt "$min_qps" ]; then
    echo "repl-cpu: load never reached $min_qps q/s on fathom1 (last $rate/s) — nothing sampled" >&2
    wait "$fleet_pid" 2>/dev/null; cat "$out/fleet.txt"; rm -rf "$out"; return 1
  fi
  echo "  load flowing on fathom1 (~$rate q/s) — sampling" >&2

  local t n sp
  for t in $(seq 1 "$ticks"); do
    sp=()
    for n in "${NODES[@]}"; do
      rpc "$n" "$script" >"$out/$n.$t.txt" &
      sp+=($!)
    done
    wait "${sp[@]}" 2>/dev/null
  done
  wait "$fleet_pid" 2>/dev/null

  echo ""
  echo "  --- tpc-fleet result (the load the samples were taken under) ---"
  cat "$out/fleet.txt"
  echo ""
  echo "  --- replication CPU attribution (${ticks}x${tick_s}s windows, all nodes) ---"
  /usr/bin/python3 - "$out" "$tick_s" <<'PY'
import sys, glob, collections
d, tick_s = sys.argv[1], float(sys.argv[2])
red = collections.Counter(); nproc = collections.defaultdict(list)
commits = queries = nsamp = 0
totalred = 0
rq = []  # (normal_mean, dcpu_mean, dio_mean, dio_p99, dio_nonzero_frac)
msacc = collections.defaultdict(list)  # type -> [(busy_excl_other, other, emulator, nif, busy_incl)]
swt = collections.defaultdict(list)
for f in glob.glob(d + "/fathom*.txt"):
    nsamp += 1
    for line in open(f):
        p = line.rstrip("\n").split("\t")
        if p[0] == "ROLE" and len(p) == 4:
            red[p[1]] += int(p[3]); nproc[p[1]].append(int(p[2]))
        elif p[0] == "COMMITS": commits += int(p[1])
        elif p[0] == "QUERIES": queries += int(p[1])
        elif p[0] == "TOTALRED": totalred += int(p[1])
        elif p[0] == "RQ" and len(p) == 8: rq.append(tuple(float(x) for x in p[1:6]))
        elif p[0] == "MSACC" and len(p) == 7: msacc[p[1]].append(tuple(float(x) for x in p[2:7]))
        elif p[0] == "SWT" and len(p) == 3: swt[p[1]].append(float(p[2]))
if nsamp == 0:
    print("  no samples collected"); sys.exit(0)
secs = nsamp * tick_s  # node-seconds
print(f"  node-windows sampled: {nsamp}  ({secs:.0f} node-seconds)   replicated commits: {commits}   queries: {queries}")
if rq:
    m = lambda i: sum(r[i] for r in rq) / len(rq)
    print(f"  run queues, sampled every 100 ms per window (mean over node-windows):")
    print(f"    normal mean {m(0):.2f}   dirty-cpu mean {m(1):.2f}   dirty-io mean {m(2):.2f}  p99 mean {m(3):.1f} max {max(r[3] for r in rq):.0f}  nonzero-fraction {m(4):.3f}")
print("  msacc, % of scheduler time. busy_real = total - sleep - other (EXCLUDES busy-wait spin); other = spin + unaccounted;")
print("  busy_incl = total - sleep (the OLD figure; counts spin as work). Only busy_real is evidence of dirty-IO work.")
print(f"  {'type':20s} {'busy_real':>10s} {'other':>7s} {'emulator':>9s} {'nif':>6s} {'busy_incl':>10s}")
for t in sorted(msacc):
    v = msacc[t]; mm = lambda i: sum(x[i] for x in v) / len(v)
    print(f"  {t:20s} {mm(0):10.1f} {mm(1):7.1f} {mm(2):9.1f} {mm(3):6.1f} {mm(4):10.1f}   (max busy_real {max(x[0] for x in v):.1f})")
for t in sorted(swt):
    v = swt[t]; print(f"  scheduler_wall_time {t:20s} mean {sum(v)/len(v):5.1f}  max {max(v):5.1f}   (active/total)")
tot = sum(red.values())
print(f"  {'role':58s} {'procs/win':>9s} {'Mred/s':>9s} {'red/commit':>11s} {'share':>6s}")
for r, s in sorted(red.items(), key=lambda kv: -kv[1]):
    pn = sum(nproc[r]) / max(len(nproc[r]), 1)
    per = (s / commits) if commits else float("nan")
    print(f"  {r[:58]:58s} {pn:9.0f} {s / secs / 1e6:9.2f} {per:11.0f} {100 * s / totalred if totalred else 0:5.1f}%")
un = totalred - tot
per = (un / commits) if commits else float("nan")
print(f"  {'(unattributed: everything else, incl. short-lived tasks)':58s} {'':9s} {un / secs / 1e6:9.2f} {per:11.0f} {100 * un / totalred if totalred else 0:5.1f}%")
print(f"  {'(node total reductions)':58s} {'':9s} {totalred / secs / 1e6:9.2f} {(totalred / commits) if commits else float('nan'):11.0f} {100.0:5.1f}%")
print("  (share is of NODE-TOTAL reductions, not of attributed roles; reductions are not CPU time, but a role's")
print("   share of the total bounds how much of the node the replication roles can explain)")
if commits == 0:
    print("  (0 replicated commits: replication is OFF on this fleet — this is the baseline; compare Mred/s and msacc)")
PY
  rm -rf "$out"
}

case "${1:-}" in
  build)       cmd_build ;;
  build-driver) cmd_build_driver ;;
  failover-herd) shift; cmd_failover_herd "$@" ;;
  deploy)      shift; cmd_deploy "$@" ;;
  tpcb)        shift; cmd_tpcb "$@" ;;
  tpcc)        shift; cmd_tpcc "$@" ;;
  rollout)     shift; cmd_rollout "$@" ;;
  density)     shift; cmd_density "$@" ;;
  served)      shift; cmd_served "$@" ;;
  served-data) shift; cmd_served_data "$@" ;;
  latency-cost) shift; cmd_latency_cost "$@" ;;
  tpc-fleet)   shift; cmd_tpc_fleet "$@" ;;
  tpc-tail)    shift; cmd_tpc_tail "$@" ;;
  tpcc-fleet)  shift; cmd_tpcc_fleet "$@" ;;
  pool-fleet)  shift; cmd_pool_fleet "$@" ;;
  pool-gap)    shift; cmd_pool_gap "$@" ;;
  tpc-sparse)  shift; cmd_tpc_sparse "$@" ;;
  disk-cap)    shift; cmd_disk_cap "$@" ;;
  rebalance)   shift; cmd_rebalance "$@" ;;
  hotspots)    shift; cmd_hotspots "$@" ;;
  replication) shift; cmd_replication "$@" ;;
  seed-rate)   shift; cmd_seed_rate "$@" ;;
  rpo)         shift; cmd_rpo "$@" ;;
  repl-cpu)    shift; cmd_repl_cpu "$@" ;;
  quorum-loss) shift; cmd_quorum_loss "$@" ;;
  up)          cmd_up ;;
  down)        cmd_down ;;
  logs)        shift; cmd_logs "$@" ;;
  smoke)       cmd_smoke ;;
  owner)       shift; cmd_owner "$@" ;;
  latency)     shift; cmd_latency "$@" ;;
  repl-latency) shift; cmd_repl_latency "$@" ;;
  wake-big)    shift; cmd_wake_big "$@" ;;
  bulk-commit) shift; cmd_bulk_commit "$@" ;;
  tpc-churn)   shift; cmd_tpc_churn "$@" ;;
  msacc-poll)  shift; cmd_msacc_poll "$@" ;;
  failover)    shift; cmd_failover "$@" ;;
  takeover-chain) shift; cmd_takeover_chain "$@" ;;
  takeover-spare) shift; cmd_takeover_spare "$@" ;;
  pause-fence) shift; cmd_pause_fence "$@" ;;
  partition-fence) shift; cmd_partition_fence "$@" ;;
  partition)   shift; cmd_partition "$@" ;;
  soak)        shift; cmd_soak "$@" ;;
  *) awk 'NR==1{next} /^#/{print;next} {exit}' "$(basename "$0")"; exit 64 ;;
esac
