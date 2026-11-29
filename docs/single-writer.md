# Fathom — cross-node single-writer (storage, lease, fence, heartbeat)

> Status: **BUILT.** How fathom guarantees that **at most one node ever writes a shard's file**,
> across failover, remap, and network partition — coordinating only through the object store, with
> **no BEAM cluster**. This is the mechanism reference; `docs/cluster-architecture.md` is the broader
> cluster picture, and the crash/loss contract is exercised on the rig (`chaos.sh failover` /
> `pause-fence` / `partition`).

## The problem it solves

Every shard is a single-writer SQLite file. The LB partition normally routes each shard to exactly
one home node — but during a **failover** (home died), a **remap** (rebalance moved it), or a
**partition** (a node is frozen/cut off but not dead), two nodes can each believe they own a shard.
If both write and flush, you get split-brain: one node's flush clobbers the other's, silently losing
committed data. So fathom needs a **distributed single-writer guarantee**, and it has to get it
**without nodes talking to each other** — the only shared surface is the object store (S3 / R2 /
Tigris / MinIO, or the Local filesystem backend in dev/test) and Postgres (orchestration).

## The storage layer

`Fathom.Shard.Storage` is a **behaviour** (`config :fathom, :shard_storage`): `Storage.Local` (a
filesystem object store, dev/test default) or `Storage.S3` (Req + `aws_sigv4`, no AWS SDK; works
with S3/R2/Tigris/MinIO). Beyond `pull`/`flush` it carries the coordination primitives below
(`acquire_lease`, `check_lease`, the fenced `flush`, `object_etag`, `pull_if_changed`). One rule sits
underneath everything: **a present local file is authoritative on wake** — a coordinator pulls only
on a genuine cold start, so a node that still has un-flushed writes never clobbers them by re-pulling.

## The three primitives

**1. The lease — `{owner, epoch, expires_at_ms}`, one object per shard.** `owner` is the node that
holds it; **`epoch` is a monotonic fencing token** bumped on every acquire. It's acquired by an
**optimistic conditional create** (`PUT If-None-Match: *` — succeeds only if no lock exists), *never*
an unconditional overwrite (which would silently steal a live owner). On a 412 conflict the acquirer
reads the current lock and resolves held-vs-steal (below). `check_lease/2` is the read-only "is this
still the live lock (owner + epoch)?" fence.

**2. The fence — the flush is conditional, so a stale owner can't clobber a newer one.** A coordinator
flushes only if the stored object still matches the etag it expects (`If-Match`; for a brand-new
shard, `If-None-Match: *` — write only if nothing exists yet). A **412** comes back as
`{:error, :superseded}`: someone else wrote, so this node **self-fences** — it stops **without
flushing**. The epoch orders writers: a shard remapped away has an old epoch, and its flush is
rejected, not applied. "**Never flush over a newer owner.**"

**The steal-touch — what makes the fence hold for a zombie.** A dead owner may have passed its own
fence check and be stalled *inside* its flush PUT, `If-Match: E` in hand. So a steal (S3 only —
`Storage.Local` has no cross-node zombie) also **touches the data object** before serving
(`touch_object` in `Fathom.Shard.Storage.S3`), moving it to a new etag so the zombie's late PUT
412s. The new etag must be one the key has **never had**: an earlier version alternated copy forms
(single-part ↔ one-part multipart), which for identical bytes only has two etags, so two consecutive
steals went E0 → E1 → E0 and re-armed the zombie's `If-Match: E0` (expert review 2026-10-12 N1).
The touch now picks a path by the stored object's size:

- **≥ 6 MiB — random-boundary multipart copy.** A server-side two-part `UploadPartCopy` (byte
  ranges; no data flows through fathom) split at a boundary drawn uniformly from
  `[5 MiB, size)` (part 1 must meet S3's 5 MiB minimum). A two-part etag is
  `md5(md5(p1) ‖ md5(p2))-2`, so each boundary is a distinct etag, never the single-part form a flush
  leaves. The 6 MiB floor guarantees ≥ 2²⁰ boundaries: a given later touch repeats an earlier one's
  boundary with probability ≤ 2⁻²⁰ (~10⁻⁶; ~1.7·10⁻⁸ for a 64 MiB shard). Costs nothing extra
  over the old touch.
- **< 6 MiB — a nonce in the stored bytes.** One part has one etag, so the only new etag is new
  bytes: GET the object (`If-Match` the etag being touched), append a **zstd skippable frame**
  carrying 16 random bytes (replacing the previous touch's), and PUT it back `If-Match`. Decoders
  skip the frame, so the database and its `x-amz-meta-fathom-md5` (always the *uncompressed* hash)
  are unchanged; only the etag moves. An object stored `:none`/`:zlib` is re-encoded to zstd on the
  way, after checking its plaintext against its digest (or its MD5 etag). **Cost:** a small-object
  steal now moves the object through the stealer twice (GET + PUT, up to ~6 MiB each way), which
  adds to failover latency; the old touch transferred nothing.

The large path's `CompleteMultipartUpload` carries `If-Match: <the etag being touched>`, as both
part copies carry `x-amz-copy-source-if-match`. Without it a zombie's `If-Match: E0` flush landing
after a part was read and before the Complete (E0 is still current, so the store accepts it) would
be published over by the stale parts at a new etag, erasing an acked flush (expert review
2026-10-13 #3). A 412 or 404 on the Complete re-runs the touch (it re-HEADs and re-splits against
the zombie's bytes) and the refused upload is aborted.

The boot self-test (`verify_conditional_writes!/0`) touches its probe object twice and refuses to
boot unless the three etags are distinct, which catches a store (or a regression) that cycles. It
also runs a one-part multipart self-copy on a second probe key (no 6 MiB upload: only non-last parts
need 5 MiB) and refuses to boot unless the store refuses a bogus `x-amz-copy-source-if-match` and a
bogus `If-Match` on Complete, and honours `x-amz-copy-source-range`. Verified against MinIO
(Chainguard build) on 2026-10-13; the store must keep passing it.

**An ambiguous steal (expert review 2026-11-07 #6).** The steal is two writes, the lock PUT and then
this touch, and a lock PUT whose reply is lost leaves a lock naming the stealer with no touch
behind it. The steal PUT therefore carries `touch_pending` + `prev_owner` in its own body; the
same owner's next acquire reads them as "my steal never finished" and redoes the touch, returning
the lease a completed steal returns (`took_over`, `prev_owner`, the touch's etags), so promote-on-open
and the recovery floor exclusion run. A rollback to `{dead owner, epoch + 2}` runs on an ambiguous
PUT as a belt (never a delete, never back to `epoch`), and a failed touch's rollback re-keys the
steal watch instead of restarting it, so the retry is not made to wait a second window
(`component-notes.md`).

**Lock PUT statuses (expert review 2026-11-07 #11).** A conditional PUT against a lock that was
deleted is 404 `NoSuchKey` on AWS (412 on MinIO), and a conflicting concurrent request is 409. The
first means "not the lock you fenced on" (a renew is `:superseded`, so a deposed owner self-fences);
the second is retryable. A 404 is only the first when the error document says `NoSuchKey` — a
`NoSuchBucket` must not mass-self-fence — and the same rule applies to the data flush's fenced PUT.

**A failed acquire may have written the lock (expert review 2026-11-07 #26).** After a cold open's
acquire fails, `Storage.release_if_owned/2` gives back a plain first-create lock naming this
incarnation (and turns a lock with a pending steal into a released marker), so a lost reply on the
create does not leave the shard behind a live node's lock. Anything else is left alone, and a warm
open does not reconcile: such a lock may be what keeps peers out of unflushed local writes.

**Incomplete multipart uploads.** A node killed between the touch's create and complete leaves an
open upload holding server-side copies of up to a whole shard, invisible to ListObjectsV2. Two
backstops (expert review 2026-10-13 #21):

- `purge_shard` lists the shard's uploads (ListMultipartUploads on its data key) and aborts them, so
  tenant erasure covers them. It fails closed if it cannot list. The data-plane credential needs
  `s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload` for this.
- **Boot checklist:** the shard bucket needs an `AbortIncompleteMultipartUpload` lifecycle rule
  (`DaysAfterInitiation: 1`), which reaps uploads of shards that are never purged. A touch that fails
  while the node is alive aborts its own upload and logs a warning if the abort fails.

**3. The heartbeat — liveness that's O(nodes), not O(shards).** The naive design renews every
shard's lease on a timer — millions of PUTs (the "F1 storm"). Instead, each **node** renews **one**
`heartbeat/<node>` object every `ttl/3` (`Fathom.Shard.Heartbeat`), and a shard's owner is **live iff
its node's heartbeat is fresh** — with one qualification, the steal rule below: the lock's own TTL
also counts. Liveness cost is O(nodes), and it's read lock-free from an ETS status row
`{generation, deadline, margin}`.

**The steal rule (the one place the liveness decision lives).** `Fathom.Shard.Storage.S3` and
`Storage.Local` both compute the instant a held lease becomes stealable in `stealable_at/4`
(`lib/fathom/shard/storage/s3.ex`, `lib/fathom/shard/storage/local.ex`); `owner_live?` and
`lease_stealable_at/1` both read that one value, so a caller predicting a steal cannot disagree
with the code performing it. The cases, as the code has them:

- **Heartbeat present for the owner:** stealable at `max(heartbeat.expires_at_ms, lock.expires_at_ms)
  + steal_margin_ms`. A lapsed heartbeat alone does not make the owner dead (`s3.ex` `stealable_at`,
  the `max(exp, lock_expires_at_ms) + margin` clause; the Local backend has the same clause).
- **Heartbeat present but its body names another owner:** stealable at `lock.expires_at_ms +
  steal_margin_ms`, the same as a missing heartbeat.
- **Heartbeat missing:** stealable at `lock.expires_at_ms + steal_margin_ms`, the lock-TTL fallback
  for owners that run no heartbeat (legacy mode, or a cleared object). The one exception is a
  **proven-dead previous incarnation of this node**: `Storage.fast_steal_ok?/4` (`storage.ex`)
  requires both that the owner is in the proven-dead set (`mark_incarnation_dead/1`, written by
  `Heartbeat`'s restart recheck, `heartbeat.ex` `judge_previous` / `recheck_previous_incarnation`,
  which clears the heartbeat only once it is stale past `steal_margin_ms` and frozen) **and** that
  its lock expiry has not moved across a probe window (`lease_quiescence_probe_ms`, default
  `ttl/2`). Only then is it stealable immediately.

**On S3, a clock-free watch gates every case except that last one** (Jepsen finding 3,
2026-10-24, `docs/reviews/jepsen-2026-10-24.md`). The instants above compare S3's `Date` with an
expiry the owner stamped from its own wall clock, so they are only as safe as those clocks agree; a
35 s clock step on the rig made every live owner look dead and two nodes acked writes for one shard.
So a hold is ALSO live until this node has itself seen the lock and the heartbeat unchanged for
`Storage.steal_watch_window_ms/0` (`:steal_watch_ms`, default `ttl + steal_margin`) on its own
monotonic clock (`Storage.steal_watch_remaining_ms/2`, wired in `s3.ex` `stealable_at/5`). A live
owner renews every `ttl/3`, which restarts the watch, so no clock disagreement can make it
stealable. The watch is an AND, so an owner whose clock runs ahead still gets the later instant.
`Storage.Local` (one host, one clock) does not apply it, and the test suite turns it off
(`config/test.exs`) except in `steal_watch_test.exs`.

**The lock TTL is not renewed in heartbeat mode.** A coordinator that acquired its lease with a
live heartbeat arms no per-shard renew timer (`shard.ex`, `if acquire_gen == nil, do:
schedule_renew/1`), and `Heartbeat` documents that per-shard locks are "never renewed in heartbeat
mode" (`heartbeat.ex`, `terminate/2` and the recheck notes). So in heartbeat mode the lock's
`expires_at_ms` is `acquire + ttl` and stays there. Two consequences follow from the rule:

- **Deleting a heartbeat object is a steal lever, not a safe tool.** Once a live owner's heartbeat
  object is absent, every shard it holds whose lock TTL has long lapsed is stealable at once (the
  `:not_found` clause, with no fast path for a foreign owner). The owner re-PUTs within `ttl/3`,
  and the heartbeat read cache (`hb_cache_ttl_ms`, at most 1 s) bounds how stale a verdict can be,
  but in that window a contender steals and the owner self-fences on its next flush, losing the
  writes it had not flushed. Do not clear a live node's heartbeat to "force" a failover.
- **The fallback is what keeps a legacy-mode owner alive.** A `heartbeat_server: false` owner
  renews its own lock per shard, so its `expires_at_ms` moves and the TTL fallback holds it.

## Cold-open — acquire and pull, overlapped

On a cold start `Fathom.Shard.init` **overlaps** the lease acquire with the data pull (independent
objects — the `.lock` and the `.db`), so cold-open is ~1 S3 round-trip, not two serial ones. The
pull lands in a **temp file promoted to the real path only once the lease confirms** — a lost lease
race never leaves a stale local copy, and the shard is only *served* after the lease is held. On an
acquire conflict, the acquirer applies the steal rule above: not yet stealable ⇒ `{:error,
{:held, owner, steal_instant}}` (back off, the owner is alive); stealable ⇒ **steal** with a bumped
epoch. A fresh heartbeat keeps its owner live whatever the lock's age. A lapsed or missing heartbeat
does not make the owner dead on its own: the lock TTL must have lapsed too (the steal rule above). The coordinator records the heartbeat **generation** at acquire time, which gates its
flush fence.

## Steady-state — the fence with no per-shard I/O

Once it owns a shard, a coordinator does **no per-shard lease renewal** (that's the F1 storm it
avoids). Before a flush it calls `Heartbeat.valid_for_write?(acquire_gen)`:

- **`:ok`** — the node's heartbeat is valid *with margin* **and** hasn't lapsed since this shard was
  acquired ⇒ the heartbeat vouches for liveness, so **write with no per-shard I/O**.
- **`:revalidate`** — the heartbeat is valid now but **lapsed** at some point since acquire (a GC
  pause or partition let it expire, during which another node *could* have stolen the shard) ⇒
  re-check the lock via `Storage.check_lease/2` and **self-fence** if it's been superseded, so a
  remapped shard never double-writes.
- If the **heartbeat process is down** entirely, the coordinator degrades to the **legacy per-shard
  renew fence** (renew the lease on a timer, self-fence on `:superseded`).
  That degradation is for a coordinator that is ALREADY open. The mode is fixed at open, so a node
  configured for the heartbeat (`:heartbeat_server`, the default) refuses an open while the heartbeat
  cannot answer (a retryable 503 `{:heartbeat_unavailable, _}`, nothing acquired) rather than latching
  legacy liveness for the coordinator's life; and a legacy coordinator's failing renewal starts the
  write-fence clock like a heartbeat lapse does (expert review 2026-11-07 #59).
- **A lapse that lands while a flush is in flight is re-armed when that flush ends.** The proactive
  lapse revalidation (`:revalidate_lapse`) never runs concurrently with a flush — it would race the
  flush task's lease merge (a stale lock etag merged over a fresh one reads as a steal) — so it skips
  while `flush_task != nil`. A lapse that landed after the flush's own fence ran leaves the flush
  merging its start-of-flush `acquire_gen`, so the flush's completion (success, failure or crash)
  re-arms the revalidation when `Heartbeat.valid_for_write?(acquire_gen)` still reads `:revalidate`
  (expert review 2026-11-07 #12). Without it every commit answered `:ownership_unconfirmed` until the
  next flush's fence — up to a whole flush interval — on a shard that never lost ownership.

The idle flush also re-checks the lease first and self-fences on a lost lease — so a lease lost
between the last check and idle never produces a clobbering write.

## Two directions of the same lease

- **Involuntary steal (crash path).** A survivor cold-opens a dead node's shard, finds the steal rule
  satisfied (the heartbeat and the lock TTL both lapsed past the margin), and steals the lease with a
  bumped epoch. If the dead node was only *frozen*
  (a zombie) and revives, its next flush finds the object superseded (old epoch / etag mismatch) and
  it **self-fences — drops without flushing**. Its un-flushed writes are lost (within RPO); the
  survivor's write stands. This is what `chaos.sh pause-fence` proves (seq=400 survives, the zombie's
  seq=300 is never resurrected).
- **Voluntary drain (rebalance path).** The source node *releases* the lease so a target can acquire
  it — the same primitive in its cooperative direction (see `docs/rebalancing.md`). Because the lease
  blocks double-writes regardless, a healthy node can't be *stolen* from; a move is always a
  voluntary drain.
  The release is a conditional DELETE (or released-marker PUT) of the lock. It is retried on a
  50/200/800 ms ladder inside a bounded slice of the shutdown budget; if it still fails the
  coordinator logs an error, emits `[:fathom, :shard, :release, :failed]` and `Shards.drain/2`
  answers `{:error, {:release_failed, _}}` — the lock then still names this node, which its live
  heartbeat keeps unstealable (expert review 2026-11-07 #13).

## Failover RTO — the recovery-time floor (audit #21)

The involuntary steal is **lazy and per-shard**: nothing proactively re-homes a dead node's shards.
Each one is taken over only when the *next request* for it touches a survivor — and until the dead
node's heartbeat ages past `ttl + steal_margin`, that survivor's `acquire_lease` returns `{:held}`.
So after a **hard crash** (heartbeat not cleared), the dead node's whole keyspace slice has an **RTO
floor ≈ `ttl + steal_margin`** (default `30s + 5s = 35s`), paid per shard, driven only by tenant
traffic. On S3 the clock-free watch above counts that window from the survivor's FIRST look at the
hold rather than from the dead owner's last renewal, so the floor is up to one more TTL when the
first request arrives soon after the crash. Each tail shard re-pays its own steal + pull when first touched.

**`:shard_lease_ttl_ms` is the RTO knob.** Lowering it shortens the failover window — at the cost of
**pause-tolerance**: a GC/VM/hypervisor pause *longer than the TTL* makes a still-alive owner look
dead, so a peer steals it and the paused node self-fences its un-flushed writes on resume (a pause →
data-loss event). So the TTL trades failover speed against how long a node may freeze without being
wrongly stolen; tune it to your infra's worst-case pause, not below. `steal_margin_ms` is the
clock-skew guard on top (see `docs/single-writer.md` steady-state fence and audit #13).

**A clock that lags the store.** By default an owner whose clock lags the store past
`ttl - renew - steal_margin` self-lapses (the write fence arms) because, by the store-clock rule alone, a
peer would see its lease as stealable. A steal also needs the stealer to have seen the owner's heartbeat
unchanged for a whole steal-watch window, which a renewing owner prevents every cycle, so with the watch
on everywhere that self-lapse only costs the node its writes for as long as the lag lasts. Setting
`SKEW_DEFER_TO_STEAL_WATCH=true` replaces it with an alarm (`clock lags the store`, once per episode).
It is opt-in because one node cannot see the other nodes' watch width: a fleet where any node has the
watch off or narrower than `ttl + steal_margin` can steal from a lagging owner that is still writing.
The same holds for a fleet whose `SHARD_LEASE_TTL_MS` or steal margin differs between nodes: each stealer
sizes its watch from its own values, so a peer with a shorter TTL steals before the lagging owner's writes
stop (audit 2026-11-28 #7). The boot check cannot see that, so it only warns; keep both uniform, and roll a
TTL change out with the setting off. (The robust fix, carrying the owner's TTL in the heartbeat body so a
stealer waits `max(own window, owner_ttl + steal_margin)`, crosses a mixed-version fleet and is not built.)

**What softens it today.** `Fathom.Shards.checkout` **holds + retries** a `{:held}` from a *crashed*
owner (heartbeat frozen and aging out within the budget) for `:crash_failover_hold_ms` (default `5s`,
0 disables), converting the **tail** of the TTL window into latency instead of client `503`s
(`fathom.shards.crash_wait`). It's a tail conversion, not a fix: a request landing early in the
window (its steal further out than the budget) still errors, and a *live* owner is never held (its
heartbeat keeps advancing past the budget). A2 replication pre-positions the shard's data on a
follower, but that **cannot** shorten the TTL wait either — the wait is the lease/fence lapsing, not
the byte transfer.

**The real fix (follow-up).** A **dead-node takeover sweeper** — a fleet-singleton (Oban, like
`RebalanceJob`) that watches `heartbeat/<owner>` objects and, on confirmed death, enumerates the
victim's recently-active shards and issues `warm`/open commands to survivors — would pay the
`ttl + margin` window **once, at detection**, then fan out, instead of O(active) lazy per-request
steals. It needs an ownership signal the directory doesn't record today (which node owns each shard
lives in the S3 lock, not Postgres), so it's scoped separately (audit #21 lever 2).

## Durability / loss contract

Durability is WAL crash-consistency + a **periodic, write-gated flush** to the store (a clean shard
skips the upload, so PUTs track writes, not open-shard count). A **node crash** loses
**committed-but-unflushed** writes — bounded by the flush interval, which *is* the RPO window.
`synchronous=FULL` (now the default) makes each commit locally durable to a node crash; the flushed
object is the cross-node durable record, and the lease guarantees only one writer ever produces it.

**The one-sided partition — where the flush-interval bound would otherwise break (audit #3).** The
bound above holds for node *death*. It does **not** hold, on its own, for a node still reachable by
its clients but **cut from object storage**: its heartbeat renewals fail, so every flush skips
(`:fence_skip`) — but the checkout/execute path does not consult heartbeat validity, so absent a
brake the coordinator keeps **accepting and ACKing writes**. After `ttl + steal_margin` a peer
legitimately steals the shard; on partition-heal the cut node self-fences and quarantines **every
write it ACKed since its last successful flush** — a loss window equal to the *partition duration*,
not the flush interval. The **write circuit-breaker** closes this: once a coordinator's heartbeat has
been not-valid for longer than `ttl + steal_margin` (it is *provably stealable*), it publishes the
shard to `Fathom.Shard.WriteFence`, and `Fathom.ShardExecutor` refuses further **writes** with
**503 `FILO_STALE_LEASE`** — while **reads keep serving** from the local copy — until a fence
reconfirms ownership. This collapses the loss window back to ~`ttl + steal_margin` and removes the
client-visible double-serve window. Gated by `:fence_writes_when_stealable` (**default on in prod**,
off in dev/test); with it off the pre-brake behavior (ACK-then-quarantine) stands. So the honest RPO
is: **flush interval on a crash; ~`ttl + steal_margin` on a one-sided storage partition** (with the
gate on).

## Safety invariant + proof

**At most one node writes a shard's file at any time.** It's enforced at four points: the conditional
lease *acquire*, the etag/epoch-conditional *flush* (a superseded write is rejected, not applied), the
*heartbeat* deciding held-vs-steal past a clock-skew margin, and *self-fencing* on a lapse. The
in-process cluster suite (`test/fathom/cluster/`) pins the safety contract; the rig
(`chaos.sh failover` / `pause-fence` / `partition`) measures the failover window and demonstrates the
zombie self-fence live.

## One-line summary

Each shard has an S3 lease `{owner, epoch}` acquired by conditional-create and fenced on flush by
etag (a superseded write self-fences instead of clobbering), while one per-node heartbeat provides
O(nodes) liveness that decides steal-vs-held — so exactly one node ever writes a shard's file, across
crash, remap, and partition, with no BEAM cluster and coordination only through the object store.
