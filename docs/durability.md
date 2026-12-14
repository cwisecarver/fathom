# Fathom — durability & the loss window (how much can I lose, and when?)

> Status: **BUILT.** The answer to "if a node dies, what data survives?" — pulled into one place
> (it's otherwise scattered across [data-path](data-path.md), [single-writer](single-writer.md), and
> the competitive review). The short version: a *process* crash loses nothing; a *node* loss loses at
> most the writes since the last flush (the RPO window), and that window is a knob.

## Two layers, two failure modes

Durability in fathom is two independent layers, each covering a different failure:

| Layer | Mechanism | Survives | Loses |
|---|---|---|---|
| **Local** | WAL + `PRAGMA synchronous=FULL` (fsync the WAL every commit) | a **process crash** under any sync mode (the frames are in the page cache); a **kernel crash or power loss** only because of FULL's fsync | nothing — the WAL is durable |
| **Cross-node** | the periodic **flush** of the file to `Fathom.Shard.Storage` (S3/R2/…) | **node / disk loss** | committed-but-**unflushed** writes since the last flush = the **RPO window** |

`synchronous=FULL` is the default (measured ~free for fathom's sharded, wire-bound model —
`docs/reviews/competitive-oltp-2026-07-10.md`), so on a plain restart the coordinator re-adopts the
**present local file** (authoritative, "warm + dirty") and nothing is lost. The RPO window is
strictly about **losing the node's disk**, where only what reached the store survives.

## The flush — write-gated, two triggers

A shard is flushed only if it's **dirty**: `Fathom.Shard.WriteCounter` (bumped lock-free per write
by `ShardExecutor`) shows a write since the last flush. A clean shard **skips the upload**, so
durability PUTs track *writes*, not open-shard count. Two things trigger a flush:

1. **Idle flush.** Zero connections checked out for the idle window ⇒ checkpoint the WAL, flush the
   **whole file**, drop the local copy, stop. Safe to copy whole because there are no writers.
2. **Periodic durability flush.** A busy shard that *never* idles would otherwise accumulate an
   **unbounded** loss window, so every `:shard_flush_interval_ms` the coordinator takes a
   **consistent snapshot** of the live database (via SQLite's online backup — writers stay active)
   and uploads it, **without** dropping the local copy or releasing the lease. This is what **bounds
   the RPO** for hot shards. Set the interval to `0` for idle-only. (It's a **full-file** snapshot
   each interval. **Incremental WAL streaming — A2 — is BUILT and on by default in prod** (off in dev/test); it
   is what pushes the RPO toward zero for a continuously-hot shard. See
   [`a2-quorum-replication.md`](a2-quorum-replication.md).)

   **If A2 is on, this interval is also a throughput setting, and that is not obvious.** A
   durability flush **checkpoints the WAL**; a checkpoint **starts a new generation**; and
   `Primary.plan/3` then correctly answers `{:reset, 0, size}` — **the entire WAL, not a delta**.
   So a tight interval makes every write-active shard periodically re-ship its whole WAL. Measured
   on the chaos rig, one variable, same image, 512 tenants (2026-08-18): `SHARD_FLUSH_INTERVAL_MS`
   5,000 → 30,000 took the run from **22,599 errors to 4** and **+49% throughput** (2,241 →
   3,340 txn/s), with `:stale_wal_gen` and `:overloaded` both going to **zero**. Tightening the
   interval to buy RPO therefore *costs* a replicating fleet throughput, and there is no signal in
   the RPO numbers that says so.

So the RPO of a hot shard is `:shard_flush_interval_ms` *plus the flush's own duration* — the
watermark that clears "dirty" is captured when the flush task **starts**, and the interval timer
re-arms only after it **settles**, so the honest worst case is `interval + ~2× snapshot/upload time`
(the interval, plus the in-flight snapshot that didn't quite finish, plus the next one). On a fast
store the flush duration is small and RPO ≈ interval; on a slow/large one, size it in.

## Measured — the loss window tracks the interval

`mix fathom.rpo` (the `Fathom.Rpo` harness) quantifies the two numbers above: it drives a steady
write stream and, at points spread across the flush sawtooth, compares the acked writes against what
a survivor would cold-open — the **last flushed object** (a failover pulls exactly it, so the loss is
measured directly, without killing a node). A sweep at **200 writes/s** (dev, one-host-relative — the
window scales with write rate and interval, not with the host):

| `:shard_flush_interval_ms` | lost rows (p50 / p99) | lost window (p50 / p99) |
|---|---|---|
| 1 000 | 97 / 160 | 0.6 s / 1.0 s |
| 5 000 (library default; prod and the rig run 300 000) | 452 / 800 | 2.7 s / 4.8 s |
| 30 000 | 2 647 / 4 800 | 15.9 s / 28.9 s |
| 0 (idle-only) | 2 600 / 4 800 | 16 s / 29 s — run-bounded, **unbounded** for a never-idle shard |

Two things the table pins. The **p99 lost window ≈ the interval** (965 ms / 4.8 s / 28.9 s — a node
that dies just before a flush loses the full interval; the p50 is ~half, mid-sawtooth), confirming the
`RPO ≈ interval` formula empirically. And **lost rows ≈ rate × interval**, so the window is a knob you
set by the interval: tighten `:shard_flush_interval_ms` and the loss shrinks linearly (5 s → ~0.5 k
rows, 1 s → ~0.15 k). **Idle-only (`0`)** loses the whole busy session — only the run length bounded it
here. The **process-crash row is 0** (wrote 200, survived 200, with nothing flushed
first — survival came purely from the local WAL, which a process kill leaves in the page cache under
NORMAL as well; it does not exercise FULL's fsync), the local-durability layer proven end to end. The
boundary is pinned as deterministic invariants in `test/fathom/rpo_test.exs`; the multi-node /
real-disk complement is `deploy/chaos/chaos.sh soak`.

### Cost — the flush rate the interval buys

The loss window above is the *benefit* of a tighter interval; the *cost* is the flush **rate**.
`mix fathom.rpo --cost` drives a continuously-write-active shard for a window at each interval and
reports the flushes (each a **VACUUM INTO** snapshot + **full-object PUT**) and their per-flush
duration. At **100 writes/s** over a 60 s window (dev, Local storage — the VACUUM + local-copy cost;
real-S3 PUT cost is the `FATHOM_S3_TEST_*` / chaos-rig complement):

| `:shard_flush_interval_ms` | flushes / 60 s | flush µs (p50 / p99) | $ / M writes¹ |
|---|---|---|---|
| 5 000 (library default; prod runs 300 000) | 12 | 6.0 ms / 7.7 ms | $0.010 |
| 30 000 | 2 | 5.1 ms / 5.1 ms | $0.0017 |

¹ **Derived, not measured.** The flush *counts* are measured; the dollars are list-price arithmetic
at S3-standard **PUT ~$5.00 / M**, the same convention [deploy-cluster](deploy-cluster.md) uses to
price the other request paths. Byte transfer is free on ingress and a flush overwrites **one** key,
so a tighter interval buys RPO with **request count only** — not storage, not bandwidth. R2/Tigris
differ; re-derive against your store's price sheet.

**A flush used to be HEAD-then-PUT, not one request** (expert review 2026-08-26 #33). A PUT replaces
all of an object's user metadata, so a coordinator with no lineage of its own — which is every
coordinator when replication is off, the default — had to read back the lineage it was about to
overwrite, before every PUT of an existing shard. The coordinator now caches what the previous
flush reported and hands it back, so only the FIRST flush of its life pays that read. It was never
a bytes cost; it was a request and a serialized RTT sitting between the ownership re-check and the
write.

**Cost per write is set by writes-per-flush, not by write count.** A flush uploads the whole object
no matter how many writes accumulated behind it, so the per-write cost is purely amortization:

    $ per million writes  =  5 / (write_rate_per_s × interval_s)

That reproduces both rows above (100 w/s × 5 s ⇒ $5/500 ⇒ $0.010) and shows where the money
actually is — the **ceiling at one write per interval**, where every write pays a full PUT:
**$5.00 / M writes**, 500× the 100 w/s cell. Per *shard*, a continuously-write-active shard costs
`2.592e6 / interval_s` PUTs per month — **~$2.59/shard/month at 5 s, ~$12.96 at 1 s**. Both are
ceilings that require a write in *every* window, 24/7; a bursty tenant pays for the dirty windows
it actually touches, which is typically orders of magnitude fewer.

**What that does to the cost story vs a provisioned database.** Fathom's saving over
one-Postgres-per-tenant (or a shared instance sized for peak) comes from the **idle tail** — a quiet
tenant costs object storage and nothing else, because the flush is write-gated and a clean shard
never PUTs. The interval does not touch that; it prices only the write-active fraction. Where it
*does* bite is the continuously-hot shard: at 1 s the ~$12.96/month PUT bill lands in the same range
as a small provisioned instance, so **sub-second RPO is the point where per-shard request cost stops
being free** and wants pricing against that tenant's plan. At 5 s (the library default; prod runs 300 s, so
this column is the cost of tightening, not what a prod shard pays) it is ~$2.59/month at the
ceiling and effectively nothing for bursty tenants.

The flush **rate scales ~1/interval** (12 vs 2 — ~6× for 5 s vs 30 s) at **~constant per-flush cost**
(~5–8 ms on Local, dominated by the VACUUM INTO snapshot, which is also the long-lived reader that
holds back the passive WAL checkpoint). So a 5 s interval (the library default; prod runs 300 s) buys its ~6× smaller loss window (2.7 s vs
15.9 s p50, above) at ~6× the VACUUM/PUT rate — the tradeoff review #20 flagged, now measured on the
benefit **and** cost sides. The 6× PUT rate shares the S3 Finch pool with cold-opens, so before
tightening below 5 s price the real-S3 PUT cost + that contention with `scripts/benchmark_s3_latency.sh`.

**This bound holds only while flushes succeed.** A *persistent* flush failure — an S3 auth change, a
bucket-policy change, a credential expiry — makes the RPO **unbounded**: the shard stays dirty and
retries every interval, the oldest-unflushed-age climbs, and (before review #27) the only trace was
a per-interval `Logger.warning`. The coordinator now counts consecutive failures, emits
`[:fathom, :shard, :flush, :failed]` telemetry, and escalates to `Logger.error` past
`:flush_failure_alert_threshold` (default 3). **Alert on it** — the `FathomFlushFailing` and
`FathomUnflushedAgeHigh` rules in [`deploy/observability/alert-rules.yml`](../deploy/observability/alert-rules.yml)
turn a silent RPO blow-out into a page. Smaller `:shard_flush_interval_ms` means a tighter window
and more PUTs — the tuning dial (it's currently a fleet-global knob; a per-shard override was scoped
out as a tenant-tiering feature).

## Power loss and the Local backend's renames (expert review 2026-11-07 #27, #83)

Every object the Local backend publishes (`flush`, version/snapshot copies, position and lineage
sidecars, tombstones, token floors, locks and heartbeats rewritten in place) is written
temp → `fsync` → `rename` → **`fsync` of the directory**. Without the last step a power cut can revert
the rename, and on the drop path (flush, delete the local copy, release the lease) that loses
everything since the previous flush while the system had reported it durable. The earlier belief
that the BEAM cannot fsync a directory was wrong: `Fathom.FS.sync_dir/1` opens it with `:file.open/2`'s
`:directory` mode. Measured cost on APFS: about the same as the file fsync (~0.55 ms), i.e. `flush_p50_us`
+7 % on the Local double.

Deliberately **not** done: the directory fsync on an *install* (pulling an object into the local
working path: `Local.pull`, the S3 `promote_temp`). The source object stays in the store, and SQLite
itself fsyncs the directory when the first write creates the `-wal`, before any commit can be acked, so
a lost install is a re-pull; with it the gated `cold_open_p50_us` read +40 %. Also not done: fsyncing
the lock file's *data* when `Local` creates a lock — a power cut between the create and the next
writeback can leave a zero-length lock (`:corrupt_lock`, fails closed; `mix fathom.lock.repair`). The
process-crash version of that window is closed (the lock is `link(2)`ed into place already written).
Both are recorded with their numbers in `docs/component-notes.md`. The crash tests are
`test/fathom/shard/crash_durability_test.exs`, on the `Fathom.Test.CrashFS` fault double.

## Durability never buys split-brain

Every flush **re-checks the lease first** and **self-fences** on a lost lease — a shard that was
remapped or stolen (see [single-writer](single-writer.md)) stops *without flushing*, so it can never
clobber the new owner's newer data. The flush is also etag/epoch-conditional at the store (a `412`
⇒ superseded ⇒ self-fence). Durability and single-writer-safety are the same machinery: the flush
that makes data durable is the same one the fence gates.

## What a failover actually loses

On failover the survivor cold-opens the shard by **pulling the last flushed object** — so it sees
the data as of the source's last flush, and the source's post-flush unflushed writes are gone
(within RPO). If the dead node was only *frozen* and revives, its attempt to flush finds the object
superseded and it self-fences (drops its stale writes). This is exactly what `chaos.sh pause-fence`
demonstrates: the survivor's post-steal write survives, the zombie's unflushed write is never
resurrected. Live WAL replication ([a2-quorum-replication](a2-quorum-replication.md)) shrinks the
loss window itself: a promoted follower carries the WAL tail past the last flush, so failover need
not fall back to the last flushed object. (The removed warm-standby cache only shortened failover
*time*, never this loss window — which the flush interval alone otherwise sets.)

## Snapshots & point-in-time restore (logical-corruption recovery)

The flush window above is the RPO for **node/disk loss**. It does nothing for **logical
corruption** — a bad deploy, a mass `UPDATE`, an accidental `DELETE` — which propagates to the one
durable object within a flush interval and overwrites the last good state. That's the far more
common incident, and Postgres-on-RDS gives it to a Django shop for free (PITR). Fathom's answer
leans on the shape of the data: a tenant **is** one SQLite object, so a snapshot is a server-side
copy of that object under `<shard>@snap-<id>`, and a restore is the copy back — no WAL-replay engine
or copy-on-write page server (expert review 2026-07-14 #12).

- **Create / list / drop:** `mix fathom.snapshot create|list|drop <shard> [id|label]`, or
  `Fathom.Snapshots.create/2` / `list/1` / `drop/2` from a node console. A snapshot captures the
  shard's **last durably-flushed state** (every flush is a complete, checkpointed DB file, so a
  snapshot is always a consistent database); to snapshot the very latest writes, drain the shard or
  let it idle-flush first.
- **Restore:** `Fathom.Snapshots.restore/3` (or `mix fathom.snapshot restore`). It drains any local
  coordinator and then **refuses unless no live node owns the shard** (`Storage.lease_holder/1`), so
  the copy-back can't be clobbered by a writer elsewhere — safe regardless of where it's run.
  Restore is destructive to the current live object; take a fresh snapshot first if you might want
  to undo the undo.
- The same copy-one-object primitive is the kernel of **database forking** (copy to a *new* shard
  id) and preview/staging environments — the differentiator Turso/Neon/PlanetScale market.

Snapshots are backend-uniform (Local + S3), so the whole path is testable without a real object
store (`test/fathom/snapshots_test.exs`). Object listing (`ListObjectsV2`) refuses a page marked
`IsTruncated=true` that carries no `NextContinuationToken` (`:list_truncated_without_token`), rather
than returning a silently short listing.

### On a schedule (expert review 2026-08-01 #18)

Until 2026-08-05 the primitives above were the whole story, and **nothing ever called them on a
schedule** — which meant the paragraph you just read described a capability no fleet actually had.
For logical corruption the practical recovery capability was zero: the live object is overwritten
every flush interval, so the last good state was gone within seconds and "restore tenant acme to
09:00" had no answer. That was the largest gap between fathom and the Postgres-on-RDS baseline it
replaces.

Two fleet-singleton Oban crons now close it, **both off by default**:

- **`Fathom.Snapshots.ScheduleJob`** (hourly) snapshots up to `SNAPSHOT_SCHEDULE_SAMPLE` shards per
  run, selecting **active shards that have flushed since their last snapshot**,
  least-recently-attempted first (`Directory.sample_for_snapshot/1`, ordered by
  `last_snapshot_attempt_at`, then `last_snapshot_at`). That predicate is the design: a snapshot is a server-side object
  COPY, so cost tracks **writes**, not tenant count — a million cold tenants that have not flushed
  cost nothing. `last_snapshot_at` is stamped only on success, so a failed snapshot stays at the
  head of the rotation instead of being marked done for a full cycle. The rotation key is
  `last_snapshot_attempt_at`, stamped before each try, so a failing shard moves to the back rather
  than holding a slot forever. Cron runs are deduplicated: an overlapping tick, or a second node's
  cron, does not double the run.
- **`Fathom.Snapshots.RetentionJob`** (hourly, offset 30 min) applies a grandfather-father-son
  policy (`SNAPSHOT_RETENTION`, e.g. `24h,7d,4w`). Before this, nothing ever dropped a
  `@snap-<id>` object — `RetirementJob` expires `@<version>` objects only — so enabling snapshots
  without retention grows storage without bound. The classification is a pure function
  (`Fathom.Snapshots.Retention.plan/3`), tested exhaustively without an object store.

**The safety property to know:** retention will only ever delete snapshots the *scheduler* created.
`ScheduleJob` labels every one of its snapshots `auto`, and `plan/3` refuses to consider anything
else — so an operator's deliberate `Snapshots.create(id, label: "pre-migration")` is invisible to
the automatic policy and lives until someone drops it by hand. Automatic creation and automatic
deletion are the same set on purpose; expiring a manual snapshot on a schedule would delete exactly
the backup someone took because they were worried.

Two smaller guards worth knowing: retention counts **populated** periods rather than wall-clock
ones (so a week of downtime does not expire the history it exists to protect), and a future-dated
snapshot — reachable through clock skew between nodes — is kept rather than dropped.

**Resulting RPO for logical corruption** is the *snapshot* cadence, not the flush interval: with
the default hourly cron, up to one hour of writes for a shard that was written in that window.
Tighten it by raising the cron frequency and `SNAPSHOT_SCHEDULE_SAMPLE` together — the cron bounds
how often a snapshot *can* be taken, so a finer retention granularity than the cron cadence buys
nothing.

Rehearse a policy before enabling it:
`Fathom.Snapshots.RetentionJob.run(100, %{hourly: 24, daily: 7}, dry_run: true)` reports exactly
what it would delete and deletes nothing.

**Parked: retention ignores the restore drill's verdict (expert review 2026-10-15 #27).** `plan/3`
classifies by time alone. It does not consult whether a snapshot ever passed the restore drill, so
it can keep an unrestorable snapshot and expire the only verified one of the same period. Pinning the newest verified-ok snapshot needs a **per-snapshot verified marker** (written
by the drill, read by retention), which is a design item and not a small change. Until then the
drill's findings are the only evidence of restorability, and retention does not use them.

### Postgres PITR is not a disaster-recovery path for suspension state (expert review 2026-10-15 #24)

The directory (Postgres) holds tenant status, including suspensions, and object storage holds the
shard bytes, tombstones and token floors. A Postgres point-in-time restore rolls the directory back
and can desync it from storage. `mix fathom.directory reconcile --fix` realigns four facts
(`Fathom.Directory.Reconcile`): `schema_version` to the file's `user_version`, `token_version` to the
storage revocation floor, the deleted status to the storage tombstones, and a `retained_version`
pointer to a copy storage no longer holds.

It does **not** recover suspension state. A tenant suspended after the restore point comes back
active, and no sweep notices. A PITR is therefore not a supported DR path for suspension state
(decision D15): after a restore, re-apply any suspension made after the restore point by hand.
Storage objects with no directory row (orphans) are also not reported yet. Finding them needs a
paginated listing of every shard object in both backends, which is parked.

## Harden the bucket (defense-in-depth beneath snapshots)

One object per shard in one bucket is the durability floor, and S3's 11-nines protects against
*media* failure, not against a bucket deletion, a lifecycle misconfig, a compromised credential with
`s3:DeleteObject`, or a fat-fingered `aws s3 rm --recursive` (expert review 2026-07-14 #13). Harden
the bucket underneath the fathom-managed snapshots above:

- **An `AbortIncompleteMultipartUpload` lifecycle rule (`DaysAfterInitiation: 1`).** A large-object
  steal-touch killed mid-flight leaves an open multipart upload holding server-side copies of the
  shard; it costs storage and survives until something aborts it (expert review 2026-10-13 #21).
  See [single-writer.md](single-writer.md).
- **Versioning on** + a lifecycle policy to expire noncurrent versions — every fenced flush then
  leaves an automatic version trail at zero code cost, a second recovery path beneath the explicit
  snapshots.

  **A version is usually NOT a SQLite file as stored.** Shard objects are compressed by default
  (zstd since 2026-10-05; `:shard_object_encoding`), so `get-object --version-id` hands back a
  compressed stream and `sqlite3` reports "file is not a database" (expert review 2026-10-08 #22).
  **One command does all of it:**

  ```bash
  mix fathom.shard pull <shard> shard.db --version-id "$VID"
  sqlite3 shard.db 'PRAGMA quick_check'
  ```

  It fetches that version (`GET ?versionId=`) through the same decode + plaintext-digest check +
  atomic promote as a normal pull, so `shard.db` is the verified database or nothing is written; it
  refuses an encoded version with no `fathom-md5`, and needs the S3 backend. In a release (no Mix),
  the node-console equivalent is `Fathom.Shard.Storage.pull_object_version(shard, vid, path)`.
  With neither at hand, the object's own metadata says how to read it by hand:

  ```bash
  # 1. What the version is: Metadata.fathom-enc (zstd | zlib | absent = raw) and
  #    Metadata.fathom-md5 (the MD5 of the DECODED database).
  aws s3api head-object --bucket "$BUCKET" --key "<shard>.db" --version-id "$VID"
  aws s3api get-object  --bucket "$BUCKET" --key "<shard>.db" --version-id "$VID" v.bin

  # 2. Decode by that marker.
  zstd -d v.bin -o shard.db                                   # fathom-enc = zstd
  python3 -c 'import sys, zlib; sys.stdout.buffer.write(zlib.decompress(open(sys.argv[1], "rb").read()))' \
    v.bin > shard.db                                          # fathom-enc = zlib
  cp v.bin shard.db                                           # no fathom-enc: stored raw

  # 3. Verify before trusting it: the MD5 must equal fathom-md5, and SQLite must accept it.
  md5 -q shard.db        # macOS; `md5sum shard.db` on Linux
  sqlite3 shard.db 'PRAGMA quick_check'
  ```

  A version with `fathom-enc` but no `fathom-md5` was not written by fathom; the pull path refuses
  such an object, and so should you.
- **Versioning also bounds tenant erasure** (expert review 2026-10-10 #13). The purge deletes current
  keys only, so the noncurrent versions survive it until a noncurrent-version expiration rule removes
  them. Erasure is complete only at that expiry. See
  [tenant-lifecycle.md](tenant-lifecycle.md#erasure-is-bounded-by-noncurrent-versions).
- **Object Lock (or MFA-delete)** on the live prefix, and **cross-region/-account replication**, so
  a single bucket-level mistake or compromise can't erase every tenant at once.
- **Least-privilege node credentials (expert review 2026-11-07 #36).** The data plane needs
  `s3:GetObject`/`s3:PutObject` on `<shard>.db`, `<shard>.lock`, `@version`/`@snap-` keys and
  `heartbeats/*`, and **`s3:DeleteObject` on three kinds of key it deletes at runtime**:
  `<prefix>*.lock` (every clean idle drop, drain and lock release is a conditional DELETE of the lock —
  a 403 there leaves the lock behind a live heartbeat, so no failover, migration or rebalance can move
  that shard), `<prefix>heartbeats/*` (the heartbeat clear), and the keys of the shards it erases
  (`<shard>.*` and `<shard>@*`; tenant erasure and the retirement/retention paths). It never needs
  `DeleteObject` on `tombstones/*` (the marker is the erasure's own durable fact). Earlier text here
  said to withhold broad `DeleteObject` from the live prefix and scope it to the version/snapshot keys:
  following that literally strands every lock. The boot self-test now PUTs and DELETEs a `<node>.lock`
  key and DELETEs under `heartbeats/`, so a policy that withholds either **refuses to boot** with a
  message naming the missing permission instead of failing at the first drain after a deploy.

## Tenant engine limits and the checkpoint gate

Tenant handles (not the coordinator's own connection) carry SQLite limits from
`native/fathom_udf/src/pragma_guard.rs`: `LENGTH` 64 MiB, `SQL_LENGTH` 16 MiB, and
`LIKE_PATTERN_LENGTH` 10000. Under `:block_tenant_ddl`, the engine refuses `user_version` assignment on
non-template tenant handles. A tenant's `wal_checkpoint` is allowed only as a bare read or in PASSIVE
mode. The coordinator's flush runs `wal_checkpoint(TRUNCATE)` itself (`checkpoint_and_verify`), because
a tenant looping TRUNCATE would churn the replication link.

## The dials

- **`:fork_evidence_timeout_ms`** — bounds the overlapped fork-evidence HEAD taken during lease
  acquisition. Default 5000 ms. A timeout or any error is `:unreachable`, which fails safe.

- **`synchronous`** — `FULL` (default): per-commit fsync, local durability to a kernel crash or power
  loss (a process crash loses nothing under either mode; expert review 2026-10-21 rv6 F7).
  `NORMAL` trades that for fewer fsyncs (was the old default; FULL is ~free here, so there's little
  reason to weaken it).
- **`:shard_flush_interval_ms`** — the RPO knob for hot shards. **Library default 5 s; deployment
  default 300 s** (`config/runtime.exs`, prod-gated) ⇒ ~300 s node-loss window for busy shards.
  Smaller = tighter loss window, more PUTs. `0` = idle-only (unbounded window for a never-idle
  shard) — **never worth choosing over 300 s, which costs the same** and bounds the loss; see the
  cost section above.
  **With A2 replication on it is ALSO the biggest throughput dial**, for the checkpoint →
  generation-reset → full-WAL-reship reason spelled out under "Periodic durability flush" above:
  5,000 ms vs 30,000 ms measured as 22,599 errors vs 4, and +49% throughput, at 512 tenants. A
  boot warning (`Fathom.BootChecks.check_replication_flush_interval!/0`) names this when
  replication is enabled and the interval is tight. Do not tune it for RPO alone on a replicating
  fleet, and do not compare replication numbers taken at different intervals. **Keep the alert thresholds coupled:** `FathomUnflushedAgeHigh` (~2×) and
  `FathomManyDirtyShards` (~4×) in [`alert-rules.yml`](../deploy/observability/alert-rules.yml)
  are sized to the **deployment** interval — change one, retune the others, or a real S3 outage
  blows the intended RPO by that multiple before paging. (Both bars sat below one normal 300 s
  cadence until 2026-08-08 and would have fired continuously; the multiple dropped from 6×/12×
  because it exists to clear a flush's own ~6 ms jitter, which did not grow with the interval.)
- **write-gating is automatic** — clean shards never flush, so tightening the interval costs PUTs
  only on shards actually being written.

## One-line summary

A process crash loses nothing (the WAL; `synchronous=FULL` adds kernel-crash and power-loss
survival); a node-disk loss loses only the writes
since the last flush — and that window is bounded by a **periodic, lease-fenced, write-gated
snapshot flush** (`:shard_flush_interval_ms`) for busy shards plus an idle flush-and-drop for quiet
ones, with the flushed S3 object as the cross-node durable record the next owner pulls.
