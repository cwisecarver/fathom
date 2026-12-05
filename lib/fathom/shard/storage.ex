defmodule Fathom.Shard.Storage do
  @moduledoc """
  Durable, bottomless storage for shard database files. The `Fathom.Shard`
  coordinator **pulls** a shard's SQLite file from storage when it wakes and
  **flushes** it back (then drops the local copy) when the shard goes idle, so a
  node only holds the working set on local disk.

  This is a behaviour with a pluggable backend, selected by config:

      config :fathom, :shard_storage, Fathom.Shard.Storage.Local   # default

  `Fathom.Shard.Storage.Local` (a filesystem object store, the default) is what
  dev and tests use; `Fathom.Shard.Storage.S3` is the production backend.

  Both callbacks key by `shard_id`. `pull/2` writes the remote object to
  `local_path`; if the shard has no object yet (a brand-new shard) it returns
  `:ok` without creating a file. `flush/2` uploads `local_path` to the object for
  `shard_id`.

  ## Cross-node single-writer leasing

  A shard's file is one durable object, but SQLite/WAL only serializes writers on
  one shared file on one machine — nothing in `pull`/`flush` stops two nodes from
  each pulling their own copy, accepting writes, and flushing, with the last flush
  silently clobbering the other's. So storage also owns a per-shard **lease**: the
  `Fathom.Shard` coordinator acquires it before pulling, renews it for the shard's
  lifetime, and releases it on flush. A monotonic **epoch** stamped on the lease is
  the fencing token — a node that loses its lease (GC pause, partition) self-fences
  and never flushes over a newer owner.

  The lease is a `t:lease/0` (`owner`, `epoch`, `expires_at_ms`). `acquire_lease/3`
  returns `{:error, {:held, owner, stealable_at_ms | nil}}` when another owner holds a live lease;
  `renew_lease/3` returns `{:error, :superseded}` once the lease has been taken
  over. Backends MUST enforce mutual exclusion with a conditional/atomic write
  (the `Local` backend uses an `O_EXCL` lock file; `S3` uses conditional PUTs) and
  MUST **fail closed** on a transient lookup error — never fall back to an
  unconditional overwrite, which silently steals a live owner's lease.

  ## Node heartbeat (liveness, separate from ownership)

  Renewing every shard's lock individually is `active_shards / (ttl/3)` writes per
  second per node — a PUT storm at scale (millions of shards ⇒ ~100k PUT/s/node,
  see `mix fathom.scale --lease-rps`). So **liveness is a single per-node object**,
  not per-shard: a node renews one `t:heartbeat/0` at `heartbeat/<owner>` via
  `renew_heartbeat/2` (driven by `Fathom.Shard.Heartbeat`), and a shard lock no
  longer carries a meaningful per-lock TTL — its owner is *live* iff that owner's
  heartbeat is fresh. So `acquire_lease/3`'s steal decision reads the current
  owner's heartbeat (not `lock.expires_at_ms`): steal only if the heartbeat is
  missing or expired **past `steal_margin_ms/0`** (a clock-skew guard — see that
  function), and **fail closed** on a heartbeat read error (don't steal on
  uncertainty). `check_lease/2` is the read-only fence the coordinator uses before
  a flush to confirm it still owns the shard (it pairs with the holder's
  locally-confirmed heartbeat validity — see `Fathom.Shard.Heartbeat`). The lock's
  `expires_at_ms` is retained for wire/decode compatibility and debugging, but is
  no longer the liveness signal.
  """

  @typedoc """
  A shard lease. `owner` identifies the holding node, `epoch` is the monotonic
  fencing token (bumped each time an expired lease is stolen), and `expires_at_ms`
  is the wall-clock expiry in `System.system_time(:millisecond)`.

  `lock_etag` is **optional and backend-carried**: the S3 backend stamps every lease it returns
  with the etag of the lock object it just wrote (`put_lock_etag/2`), because release is a
  conditional `DELETE … If-Match: <that etag>` and `resolve_stale_release/4` — which lives here
  rather than in a backend precisely so every etag-carrying backend decides identically — reads it.
  `Storage.Local` does not set it.

  It was **missing from this type entirely** until 2026-08-14, which made the declaration a CLOSED
  three-key map that every lease from the production backend violated: dialyzer reported the call
  into `resolve_stale_release/4` as one that "breaks the contract" and `S3.resolve_412_release/2`
  as a function that can never return. Nothing was broken at runtime — the maps carry the key
  regardless — but the declared shape omitted the fencing token that the 2026-08-04 stuck-lease fix
  is built on, so the type was actively misleading about the one field that matters most on the
  release path.
  """
  @type lease :: %{
          :owner => String.t(),
          :epoch => non_neg_integer(),
          :expires_at_ms => integer(),
          optional(:lock_etag) => String.t(),
          # The owner string this lease was stolen FROM (set with `took_over`; expert review
          # 2026-10-13 #14), so recovery does not count that node toward its responder floor.
          optional(:prev_owner) => String.t(),
          # THE LAST FEW OWNERS THIS LOCK REPLACED, persisted in the lock body (expert audit
          # 2026-12-01 #6): `prev_owner` lives only in the coordinator's memory and in the steal's own
          # body, and any later rewrite (a legacy renew, a lapse revalidation, a same-owner reclaim)
          # drops it, so after A -> B -> C a recovery under C excluded B alone and counted A's
          # "I hold nothing" toward the responder floor. Bounded by `@took_from_max`. See
          # `stolen_took_from/2` and `floor_owners/1`.
          optional(:took_from) => [String.t()],
          # The LINEAGE this owner claimed, written into the lock body so a successor can go
          # strictly above it (expert review 2026-09-29 #3) — see `takeover_claim/2`. Present only
          # on a lock taken over from an EXISTING one (a steal, or a reclaim of our own stale lock)
          # while replicating; a fresh create carries none. `:unknown` is no longer produced: an
          # unreadable claim fails the acquire closed instead (`with_takeover_claim/3`, expert review
          # 2026-10-12 #21).
          optional(:claim) => pos_integer() | :unknown,
          # TOUCH PROVENANCE on a released marker (expert review 2026-10-12 #10): the stored object
          # at `touched_to` holds exactly the bytes the object had at etag `touched_from`, and no
          # owner wrote in between. See `with_clean_touch/1`.
          optional(:touched_from) => String.t(),
          optional(:touched_to) => String.t(),
          # A released marker left by a DIRTY release (expert review 2026-10-13 #7): the releaser
          # kept a local copy holding acked-but-unflushed writes. See `with_dirty_release/1`.
          optional(:dirty) => true,
          # The request for that marker, set on the lease by `with_dirty_release/1` and turned
          # into `:dirty` when the release writes its marker.
          optional(:dirty_release) => true,
          # On a released marker: the owner whose answer the next opener's recovery floor must not
          # count (Jepsen 2026-10-28 power-loss run). See `released_marker/2`. On a lease stolen from
          # a marker, the same value copied off it, so `floor_owner/1` can name that holder.
          optional(:released_by) => String.t(),
          # Set by `with_clean_touch/1`: this holder wrote nothing, so its marker names the holder
          # before it as `released_by`. Client-side only, never serialized.
          optional(:clean_release) => true,
          # A fresh create that followed a 412 on a lock which then vanished (S3 `acquire_existing/4`
          # `:not_found`): a holder released mid-acquire, so the open re-checks its pre-lease pull
          # (expert review 2026-10-17 #1). Client-side only, never serialized.
          optional(:recreated) => true,
          # An INTERRUPTED STEAL, written in the same single PUT as the steal itself (expert review
          # 2026-11-07 #6): this lock was taken from `:prev_owner` and its steal-touch has not been
          # confirmed. Serialized with `:prev_owner` (see `pending_steal/3`); anything that
          # rewrites the body without carrying it (a renew) clears it. The same owner's next
          # acquire reads it as "my steal never completed" and redoes the touch.
          optional(:touch_pending) => true
        }

  @typedoc """
  How much of a shard's history a copy of it contains — Phase 2 A2.

  Ordered lexicographically by `{epoch, wal_gen, offset}`: `wal_gen` increases on every checkpoint
  and `offset` advances within a generation.

  Exists so a failover can order a node's local **replica** against the **stored object**, which
  nothing else can do — an etag is a content hash with no ordering, the lock carries the holder's
  epoch rather than the object's, and comparing wall-clock across nodes is unsound. The two are
  independent lineages of the same shard, and picking the older one silently loses acknowledged
  writes.

  ## `epoch` IS NOT MONOTONIC ACROSS A RELEASE, and this doc used to claim it was

  This said "the lease `epoch` increases monotonically per shard (it is already the fencing
  token)". That is false, and expert review 2026-08-20 #8 traced two live consequences to it. The
  epoch is a **lock generation**, meaningful only while the lock object exists: `release_lease`
  DELETES that object, and the next `acquire_lease` takes the optimistic `create_lock` path, which
  starts at **1**. So the epoch climbs on crash-steals and falls back to 1 on the next clean
  idle-drop, drain or rebalance handoff.

  What that breaks, given two consumers read it as a shard-history counter spanning a release:

    * `FollowerLog.decide/2` rejects `pushed < epoch` as `:stale_epoch` — permanently, because
      that reason is in `Session`'s `@settled_rejects` and `start_seeds/3` only seeds on
      `:unknown_shard`. Steal to epoch 2, idle out, re-open at epoch 1, and every follower refuses
      every push for that tenant until its `Follower` process restarts.
    * `Promote.fresher?/2` can pick a replica stranded at a HIGHER epoch from a previous ownership
      generation over an object flushed under a lower post-reset one — the older lineage.

  **Worked around, not "fixed in place."** The `epoch` field is still a lock generation and still
  resets on a clean release — that did not change. What changed is that A2 no longer reads `epoch`
  as history: a separate monotonic `lineage` counter (`Fathom.Shard.lineage/1`, seeded by
  `next_lineage/1`, carried on `flush/5` and every replication push) is the shard-history number
  now, and `FollowerLog.decide/2` / `Promote.fresher?/2` rank on it. So the rule below still holds:
  treat `epoch` as ordering-within-one-ownership-generation only, and route any new consumer that
  needs a shard's history to `lineage`, never to `epoch`.
  """
  @type position :: %{
          :epoch => non_neg_integer(),
          :wal_gen => non_neg_integer(),
          :offset => non_neg_integer(),
          # The WAL's PLACE IN THE ORDER, and the field `Promote.fresher?/2` actually ranks on
          # (expert review 2026-08-26 #2). `wal_gen` alone is NOT an ordering — it is SQLite's
          # `ckpt_seq`, which restarts at 0 whenever SQLite recreates the `-wal`, i.e. after every
          # Hrana stream on a quiet shard. This is assigned by the shard coordinator
          # (`Fathom.Shard.wal_ordinal/2`) and only ever increases within a lineage, so a recreated
          # WAL sorts ABOVE the generation it replaced.
          #
          # Optional, and ABSENT MEANS UNKNOWN: a stamp written before this review, or one whose
          # WAL could not be read, or — the case worth knowing about — one whose salt the
          # coordinator has not seen, so it cannot state an ordinal the replicas were also pushed.
          # `fresher?/2` refuses to rank against an unknown rather than guessing, which leaves the
          # stored object authoritative.
          optional(:wal_ordinal) => non_neg_integer(),
          # The WAL's IDENTITY, alongside the ordinal that names its place. Diagnostic rather than
          # load-bearing: it is what lets a later reader confirm an ordinal belongs to the WAL it
          # claims. Absent when the WAL is gone at stamp time — `position_after_checkpoint/2` has
          # an ordinal to over-claim but no current salt to name — which is exactly why the ordinal
          # takes the fourth encoded slot and this the fifth.
          optional(:salt1) => non_neg_integer()
        }

  @typedoc """
  A node's liveness heartbeat. `owner` identifies the node, `expires_at_ms` is the
  wall-clock expiry in `System.system_time(:millisecond)`. A shard whose lock names
  `owner` is live iff `owner`'s heartbeat is fresh.
  """
  @type heartbeat :: %{owner: String.t(), expires_at_ms: integer()}

  # Pull the stored object to `local_path`.
  #
  #   * `{:ok, etag}`     — BYTES WERE WRITTEN to `local_path`; `etag` fences the first flush.
  #   * `{:absent, etag}` — NOTHING was written (no object, or only a steal sentinel). `etag`
  #     is still the fence for a first flush (nil when there is no object at all).
  #
  # The two are separated because a caller cannot tell them apart from the return value
  # otherwise, and `{:ok, _}` invites `Connection.open/1` on a path that does not exist —
  # which CREATES a valid, quick_check-clean, EMPTY database and hands it back as if it were
  # the tenant's data (expert review 2026-08-01 #24).
  #
  # That is not theoretical: on the chaos rig it left three tenants serving an empty database
  # with `no such table`, their real rows preserved only in `.forked.*` quarantine files. The
  # S3 backend previously collapsed its steal sentinel to `{:ok, etag}` while writing no file,
  # so every "pull to a temp, then open it" consumer — reconcile, snapshots, export, the
  # restore drill, `mix fathom.shard` — fabricated an empty database from it.
  #
  # A backend must NEVER return `{:ok, _}` without having written bytes.
  @callback pull(shard_id :: String.t(), local_path :: Path.t()) ::
              {:ok, String.t()} | {:absent, String.t() | nil} | {:error, term()}

  # Unconditional write of `local_path` to the shard's object. For callers that don't fence
  # the live object (migration version copies, benchmarks); the coordinator uses `flush/3`.
  @callback flush(shard_id :: String.t(), local_path :: Path.t()) :: :ok | {:error, term()}

  # Fenced flush: write `local_path` only if the stored object still matches `expected_etag`
  # (`If-Match`), or — for a brand-new shard (`expected_etag == nil`) — only if no object
  # exists yet (`If-None-Match: *`). `{:error, :superseded}` (a 412) means the object changed
  # under us (a stealer flushed) → the caller must self-fence and NOT clobber. On success
  # returns the new object etag so the caller can fence its next flush. Puts the fencing token
  # on the data write itself, closing the check-then-PUT window (finding #15).
  #
  # THE THIRD ELEMENT IS THE LINEAGE THE OBJECT NOW CARRIES (expert review 2026-08-26 #33) — an
  # integer, `:none` for "it carries none", or `:unknown` for a backend that does not report it.
  # The caller caches it and hands it back as the `lineage` argument's `{:carried, _}` shape, which
  # is what lets `Storage.S3` skip the `object_head` it otherwise pays on EVERY flush of an
  # existing shard when replication is off (the default). `:unknown` must not be cached.
  @callback flush(
              shard_id :: String.t(),
              local_path :: Path.t(),
              expected_etag :: String.t() | nil
            ) ::
              {:ok, String.t(), carried_lineage()}
              | {:error, :superseded}
              | {:error, term()}

  @typedoc """
  What a fenced flush reports about the object's lineage metadata after the write.

  `:none` is a statement ("it carries no lineage"); `:unknown` is a refusal to state one and must
  never be cached. See `Fathom.Shard`'s `carried_lineage` for the cache and its two invalidations.
  """
  @type carried_lineage :: non_neg_integer() | :none | :unknown

  # Fenced flush that also records HOW MUCH of the shard's history these bytes contain, so a
  # replica can be ordered against the stored object (Phase 2 A2 promote-on-open). `nil` writes no
  # stamp, which is what every caller outside the coordinator's flush paths wants.
  #
  # A backend must carry the stamp WITHOUT a second request — on S3 it is user metadata on the
  # same PUT. PUT *count* is the S3 bill (ingress bytes are free), so a stamp that cost an extra
  # request would make durability more expensive to buy a failover-only benefit.
  @callback flush(
              shard_id :: String.t(),
              local_path :: Path.t(),
              expected_etag :: String.t() | nil,
              position :: position() | nil
            ) ::
              {:ok, String.t(), carried_lineage()}
              | {:error, :superseded}
              | {:error, term()}

  # As `c:flush/4`, plus the shard's LINEAGE counter (expert review 2026-08-20 #8).
  #
  # The lineage is what the position stamp's `epoch` field carries. It exists because the LOCK
  # epoch — which used to fill that slot — is not monotonic: `release_lease` deletes the lock, so
  # the next `acquire_lease` takes the optimistic create path and starts again at 1. The number
  # therefore climbed on crash-steals and RESET on every clean idle-drop, drain and rebalance
  # handoff, while two consumers treated it as the high-order component of a total order.
  #
  # It is a SEPARATE metadata key rather than being read back out of the position stamp, and that
  # is load-bearing: `position_after_checkpoint/2` deliberately answers `nil` when the WAL is empty
  # both before and after a flush, which is the ordinary graceful-drop path. Deriving the lineage
  # from the stamp would therefore find nothing exactly where it is needed most and fall back to
  # the resetting lock epoch — the same bug, one layer down.
  #
  # `nil` writes no lineage, for the same reason `nil` writes no position: a caller outside the
  # coordinator's flush paths has no ownership history to claim.
  @callback flush(
              shard_id :: String.t(),
              local_path :: Path.t(),
              expected_etag :: String.t() | nil,
              position :: position() | nil,
              lineage :: non_neg_integer() | {:carried, non_neg_integer() | :none} | nil
            ) ::
              {:ok, String.t(), carried_lineage()}
              | {:error, :superseded}
              | {:error, term()}

  # As `c:flush/5`, plus `opts`. The one option today is `:pre_put` — a 1-arity fun the backend calls
  # with the plaintext MD5 (lowercase hex) of the bytes it is ABOUT to PUT, just before the PUT, and
  # whose `:ok` it waits for. The coordinator uses it to record the flush intent durably BEFORE the
  # object can change (expert review 2026-10-10 #6), reusing the hash the backend computes anyway
  # instead of reading the snapshot a second time. Optional: a backend without it simply never calls
  # the fun, which leaves the pre-existing (louder, quarantining) behaviour.
  @callback flush(
              shard_id :: String.t(),
              local_path :: Path.t(),
              expected_etag :: String.t() | nil,
              position :: position() | nil,
              lineage :: non_neg_integer() | {:carried, non_neg_integer() | :none} | nil,
              opts :: keyword()
            ) ::
              {:ok, String.t(), carried_lineage()}
              | {:error, :superseded}
              | {:error, term()}

  # The stored object's position stamp, or `nil` when it has none — an object flushed before
  # stamping existed, or by a caller that passed `nil`. `nil` must be read as "unknown", never as
  # "empty": an unknown stamp means the object can NEVER be overridden by a replica.
  @callback object_position(shard_id :: String.t()) :: {:ok, position() | nil} | {:error, term()}

  # The stored object's current etag WITHOUT transferring the body (an S3 HEAD; the Local
  # double hashes the file). `{:ok, nil}` when no object exists. Used on a warm restart — where
  # the coordinator kept its local copy and skipped the pull — to learn the etag its first
  # fenced flush must match.
  @callback object_etag(shard_id :: String.t()) :: {:ok, String.t() | nil} | {:error, term()}

  # BOTH of the above, from ONE read — the object's identity and its claim, as of a single moment.
  #
  # Not a convenience wrapper. A2's peer recovery compares a replica against the object's position
  # and then publishes fenced on the object's etag, and those two facts have to describe the SAME
  # version of the object or the comparison is not about the thing being overwritten. Read
  # separately they are two requests with a window in between, and the window is on the far side of
  # a multi-second peer query and a whole-database transfer.
  #
  # Note especially that an etag CANNOT stand in for the position on S3: the etag hashes the BODY
  # and the stamp is user metadata, so a re-flush of byte-identical bytes carrying an advanced
  # position keeps the same etag. Comparing etags alone would call that "unchanged".
  #
  # `{:ok, nil}` when no object exists — distinct from `{:ok, %{etag: nil, position: nil}}`, which
  # no backend returns; absence is one answer, not a head full of nils.
  @callback object_head(shard_id :: String.t()) ::
              {:ok,
               %{
                 etag: String.t() | nil,
                 position: position() | nil,
                 lineage: non_neg_integer() | nil,
                 # Plaintext md5 (hex) the object was written with: `fathom-md5` metadata on S3, a
                 # file hash on Local; `nil` when the object carries none (expert review 2026-10-10 #6).
                 md5: String.t() | nil
               }
               | nil}
              | {:error, term()}

  # The stored database's `PRAGMA user_version`, read from its 100-byte header WITHOUT pulling the
  # object (expert review 2026-10-10 R3-5). S3 objects are zstd/zlib-encoded, so the header is not
  # at a raw byte offset: the S3 backend does a ranged GET of the first bytes and stream-decodes
  # just enough to reach it. `{:error, {:header_unreachable, _}}` means the prefix did not decode
  # to 100 bytes (the caller falls back to a full pull); `{:absent, nil}` is no object.
  @callback object_user_version(shard_id :: String.t()) ::
              {:ok, integer()} | {:absent, nil} | {:error, term()}

  @callback acquire_lease(shard_id :: String.t(), owner :: String.t(), ttl_ms :: pos_integer()) ::
              {:ok, lease()}
              | {:error, {:held, String.t() | :unknown, integer() | nil}}
              | {:error, term()}
  @callback renew_lease(shard_id :: String.t(), lease :: lease(), ttl_ms :: pos_integer()) ::
              {:ok, lease()} | {:error, :superseded} | {:error, term()}
  @callback release_lease(shard_id :: String.t(), lease :: lease()) :: :ok | {:error, term()}

  # Release `lease` WITHOUT forgetting the lineage its holder may have shipped under (expert review
  # 2026-10-12 #3): instead of deleting the lock, conditionally overwrite it — only while it is still
  # ours, exactly as `release_lease/2` deletes only while ours — with `released_marker(lease, claim)`.
  # See `release_lease/3` for why, and for why the marker needs no new reader anywhere.
  @callback release_lease_keeping_claim(
              shard_id :: String.t(),
              lease :: lease(),
              claim :: pos_integer() | nil
            ) :: :ok | {:error, term()}

  # Give back a lock that names `owner` when the acquire that may have written it FAILED, so there is
  # no lease in hand to release (expert review 2026-11-07 #26). The write's reply was lost, or a
  # later step of the acquire (the steal-touch) failed: the lock now names this live node, and every
  # peer reads `{:held, us}` until this node happens to open the shard again. Reads the lock, and
  # only if it names exactly `owner` (an incarnation-qualified string, so no other node wrote it)
  # conditionally removes it, replaces it with a released marker, or leaves it — see
  # `release_if_owned/2` for which and why. `:ok` when there is nothing of ours to give back.
  @callback release_if_owned(shard_id :: String.t(), owner :: String.t()) ::
              :ok | {:error, term()}

  # Read-only fence: confirm `lease` is still the live lock for `shard_id` (owner +
  # epoch unchanged) without writing. `:superseded` once another owner/epoch holds it.
  @callback check_lease(shard_id :: String.t(), lease :: lease()) ::
              :ok | {:error, :superseded} | {:error, term()}

  # Read-only ownership probe: is `shard_id` currently owned by a LIVE node (its lock's
  # owner has a fresh heartbeat, per the same `owner_live?` rule `acquire_lease` uses)?
  # `{:held, owner}` = a live owner holds it; `:free` = no lock or the owner is dead
  # (stealable). Does NOT mutate anything (unlike `acquire_lease`). The rebalancer's
  # dead-node reconciler uses this as the authoritative data-plane liveness check before
  # unpinning — the reporter beat is only a cheap prefilter.
  @callback lease_holder(shard_id :: String.t()) ::
              {:held, String.t()} | :free | {:error, term()}

  # Same read as `lease_holder/1`, but returns WHEN the hold becomes stealable rather than only
  # whether it already is: `{:held, owner, stealable_at_ms}` on this caller's clock.
  #
  # Exists so a caller that wants to WAIT for an imminent steal can ask the backend that owns the
  # liveness rule instead of re-deriving it. `Shards.holder_stealable_soon?/2` did re-derive it,
  # from the heartbeat alone, and #12 then made `acquire_lease` require BOTH the heartbeat and the
  # lock TTL to lapse — so the predictor and the performer disagreed, and a checkout could hold and
  # retry its whole crash-failover budget waiting for a steal that could not happen yet. Both
  # backends derive this and `owner_live?/3` from one function, so they cannot drift apart again.
  @callback lease_stealable_at(shard_id :: String.t()) ::
              {:held, String.t(), integer()} | :free | {:error, term()}

  # Per-node liveness heartbeat (one object per node, not per shard).
  @callback renew_heartbeat(owner :: String.t(), ttl_ms :: pos_integer()) ::
              {:ok, heartbeat()} | {:error, term()}
  @callback read_heartbeat(owner :: String.t()) ::
              {:ok, heartbeat()} | :not_found | {:error, term()}
  @callback clear_heartbeat(owner :: String.t()) :: :ok | {:error, term()}

  # Same, with a per-attempt budget (expert review 2026-08-26 #14). `opts[:budget_ms]` bounds ONE
  # attempt's wire time — for an HTTP backend, its `receive_timeout` and `pool_timeout`.
  #
  # Why the heartbeat needs it and other ops do not: `Fathom.Shard.Heartbeat` renews every
  # `ttl/3`, and the S3 request had `connect_timeout` set but neither `receive_timeout` (Req
  # default 15 000 ms) nor `pool_timeout` (Finch default 5 000 ms), so ONE stalled attempt could
  # occupy ~23 s against a 10 s cadence and a 30 s TTL. Two missed renewals put
  # `valid_for_write?/1` at `:not_valid`, which stops every durability flush on the node and
  # eventually 503s its writes — reachable from ordinary pool contention, no partition required.
  #
  # A backend that does no I/O (Local) ignores it.
  # The third success element is the STORE's clock (S3's `Date`, or the local now for a single-clock
  # backend), for owner-clock skew detection (expert review 2026-09-05 #16); `nil` when the store
  # did not state one. Only /3 carries it — /2's callers (test setup) keep the two-element shape.
  @callback renew_heartbeat(
              owner :: String.t(),
              ttl_ms :: pos_integer(),
              opts :: keyword()
            ) :: {:ok, heartbeat(), integer() | nil} | {:error, term()}

  # Versioned copies for blue/green migration: the live object stays
  # `<shard_id>`, and the migrator keeps prior versions under `<shard_id>@<version>`
  # for the retention window so a revert is a copy-back.
  @callback retain(shard_id :: String.t(), version :: non_neg_integer()) ::
              :ok | {:error, term()}
  @callback restore(shard_id :: String.t(), version :: non_neg_integer()) ::
              :ok | {:error, term()}

  # Best-effort presence probe (a HEAD, not a read) for a retained `<shard>@<version>` object.
  # Used to warn at release time that the `template@HEAD` fork source has not been refreshed for
  # the new head (expert review 2026-08-31 #11). Best-effort: any error/absence reads as false, so
  # the warning never itself fails a release.
  @callback version_present?(shard_id :: String.t(), version :: non_neg_integer()) :: boolean()

  # The same HEAD as `version_present?/2`, but with the failure kept: a DR reconcile must tell "the
  # retained copy is gone" (clear the directory's pointer) from "the store did not answer" (leave it).
  @callback version_state(shard_id :: String.t(), version :: non_neg_integer()) ::
              :present | :absent | {:error, term()}

  # Fenced restore (expert review 2026-07-14 #4): copy the shard's `version` object back over
  # live only if the live object still matches `expected_etag` (`If-Match`) — the revert
  # counterpart of the fenced `flush/3`. A revert's read-only `check_lease` fence proves the lock
  # is ours only at THAT instant; the migrator can then stall while a coordinator steals + flushes
  # new bytes, so an UNCONDITIONAL restore would clobber those acknowledged writes with the
  # reverted lineage (and the stealer's next flush would 412 and self-fence away its own writes,
  # since `check_lease` still sees our lock — the restore touched the DATA object, not the lock).
  # A 412 / etag mismatch is `{:error, :superseded}` — the caller aborts and does NOT clobber.
  @callback restore(
              shard_id :: String.t(),
              version :: non_neg_integer(),
              expected_etag :: String.t() | nil
            ) :: :ok | {:error, :superseded} | {:error, term()}

  @callback drop_version(shard_id :: String.t(), version :: non_neg_integer()) ::
              :ok | {:error, term()}

  # Fork-from-template (finding #10): copy the retained snapshot at
  # `<template_id>@<version>` to the LIVE object of `dst_shard_id` — the new-tenant
  # bootstrap. The caller (`Fathom.Migrator.fork_from_template/1`) holds the dst
  # shard's lease and stamps the copied object's `user_version` afterward; this is
  # just the byte copy. A missing snapshot object is an ordinary `{:error, term}`
  # (Local: `:enoent`; S3: a 404 copy status) the caller classifies.
  @callback fork_from(
              template_id :: String.t(),
              version :: non_neg_integer(),
              dst_shard_id :: String.t()
            ) :: :ok | {:error, term()}

  # Delete `shard_id`'s LIVE object (idempotent). The fork path's cleanup: a fork
  # that fails before stamping must leave the dst with NO live object, so the shard
  # simply cold-opens empty next time instead of carrying an unstamped schema copy
  # a later rollout would corrupt (replaying DDL over already-present tables).
  @callback drop_live(shard_id :: String.t()) :: :ok | {:error, term()}

  # Fork a LIVE shard to a NEW shard id (expert review #14): copy `<src_id>`'s live object to
  # `<dst_id>`'s live object — the database-forking / tenant-clone kernel (a fork is one object
  # copy). Refuses `{:error, :dst_exists}` if `dst_id` already has a stored object (never clobber a
  # tenant) and `{:error, :no_source}` if `src_id` has none. Reflects `src`'s last durably-flushed
  # state (like a snapshot); the caller (`Fathom.Tenants.fork/2`) registers the dst directory row +
  # token. Distinct from `fork_from/3`, which copies a retained `@<version>` template snapshot.
  @callback fork_shard(src_id :: String.t(), dst_id :: String.t()) ::
              :ok | {:error, :dst_exists | :no_source | term()}

  @typedoc "A stored point-in-time snapshot: its `id` and the object's byte size."
  @type snapshot :: %{id: String.t(), bytes: non_neg_integer()}

  # Point-in-time snapshots (expert review 2026-07-14 #12): fathom-managed, time-labeled copies
  # of a shard's live object, kept under `<shard_id>@snap-<snapshot_id>` — a namespace distinct
  # from the integer-`@<version>` migration copies above (and excluded from `stored_usage`, which
  # already skips any `@`-keyed object). Backend-uniform (Local + S3), so the whole snapshot/
  # restore path is testable without a real object store; S3 bucket versioning
  # (`docs/durability.md`) layers underneath as defense-in-depth. `snapshot/2` copies live →
  # snapshot; `pull_snapshot/3` downloads one; restore promotes downloaded bytes through the FENCED
  # `restore_snapshot_from_file/3` below, which If-Match's the live etag so a write racing in after
  # `Fathom.Snapshots.restore/3`'s drain can't be silently clobbered (expert review 2026-07-18 #2):
  # a mismatch is `{:error, :superseded}`, no overwrite. (The by-id `restore_snapshot/2,3` that
  # preceded it had no production caller once restore moved to the file form, and were removed
  # 2026-10-01.)
  @callback snapshot(shard_id :: String.t(), snapshot_id :: String.t()) :: :ok | {:error, term()}
  @callback list_snapshots(shard_id :: String.t()) :: {:ok, [snapshot()]} | {:error, term()}
  @callback drop_snapshot(shard_id :: String.t(), snapshot_id :: String.t()) ::
              :ok | {:error, term()}

  # Fenced restore of ALREADY-DOWNLOADED snapshot bytes (expert review 2026-08-26 #25) — the only
  # snapshot restore primitive.
  #
  # This exists so `Fathom.Snapshots.restore/3` downloads a snapshot ONCE. It used to pull the
  # snapshot to a temp purely to read four bytes at file offset 60 (`PRAGMA user_version`, the
  # schema-boundary guard), delete that temp, and then have `restore_snapshot/3` download the
  # IDENTICAL key again to promote it. Beyond the doubled GET and the doubled shard-sized temp
  # write, the version that GATED the restore was read from download #1 while download #2's bytes
  # became the live object — a gap no code closed. One download makes the verified bytes and the
  # promoted bytes the same bytes.
  #
  # The caller owns `local_path` and is responsible for deleting it; a backend must not consume it.
  @callback restore_snapshot_from_file(
              shard_id :: String.t(),
              local_path :: Path.t(),
              expected_etag :: String.t() | nil
            ) :: :ok | {:error, :superseded} | {:error, term()}

  # Downloads a snapshot's bytes to `local_path` (`{:ok, etag}`, or `{:ok, nil}` if the snapshot is
  # absent) — the read counterpart of `pull` for the `@snap-<id>` namespace. `Fathom.Snapshots.restore`
  # uses it to read a snapshot's `PRAGMA user_version` and refuse a cross-schema-version restore
  # before the destructive copy-back (expert review #7).
  @callback pull_snapshot(
              shard_id :: String.t(),
              snapshot_id :: String.t(),
              local_path :: Path.t()
            ) ::
              {:ok, String.t() | nil} | {:absent, String.t() | nil} | {:error, term()}

  # Full tenant erasure (expert review 2026-07-14 #15): delete EVERY stored object
  # belonging to `shard_id` — the live `.db`, the `.lock`, every retained
  # `@<version>` copy, and every `@snap-<snapshot_id>` — in one sweep, since a
  # per-object caller (`drop_live`/`drop_version`/`drop_snapshot`) would first have
  # to enumerate versions/snapshots the deleting node may not know. Idempotent (a
  # shard with no objects is `:ok`). Matching is EXACT on the id delimiter — the
  # character after the id must be `.` (live/lock) or `@` (a version/snapshot copy)
  # — so purging `acme` can never touch `acme2`. The per-node `heartbeats/<owner>`
  # object is not a shard object and is never matched. Caller must have drained the
  # shard and confirmed no live node holds the lease (`Fathom.Tenants.DeleteJob`).
  @callback purge_shard(shard_id :: String.t()) :: :ok | {:error, term()}

  # True if ANY stored object still belongs to `shard_id` (live `.db`, `.lock`, `@<version>`,
  # `@snap-<id>`), by the same delimiter rule as `purge_shard`. The DeleteJob re-drive's leftover
  # test: a `.db` HEAD misses a partially purged tenant whose `.db` is gone but whose snapshots and
  # versions remain (expert review 2026-10-12 #7).
  @callback any_shard_object?(shard_id :: String.t()) :: {:ok, boolean()} | {:error, term()}

  # Aggregate storage footprint for observability — `{object_count, total_bytes}` of the live
  # shard objects. Optional: a backend that can't cheaply enumerate simply omits it, and the
  # dispatcher returns `{:error, :unsupported}`. Potentially expensive (an S3 LIST), so callers
  # poll it slowly + cache; at fleet scale prefer S3 Inventory / CloudWatch over a live LIST.
  @callback stored_usage() :: {non_neg_integer(), non_neg_integer()} | {:error, term()}
  # Does the lock hold a released marker left by a DIRTY release (expert review 2026-10-13 #7)? A
  # marker reads as `lease_holder/1 == :free`, so that answer alone cannot tell "nobody is writing,
  # the object is current" from "the last holder kept acked writes it never flushed". Optional: a
  # backend that cannot say is treated as clean by `Storage.released_dirty?/1`.
  @callback released_dirty?(shard_id :: String.t()) :: boolean() | {:error, term()}

  # Rotate the data object's etag AGAIN, but only if it is still `expected_etag` (expert review
  # 2026-10-13 #17): a flush of byte-identical content can recreate the pre-steal-touch etag, which
  # is exactly the one a zombie's late `If-Match` PUT carries. `{:ok, new_etag}` on success;
  # `{:error, :moved}` when the object is no longer `expected_etag` (a write landed, so the etag is
  # already not the zombie's, and rotating THOSE bytes would launder them). Optional: a backend with
  # no steal-time touch (`Local`) has no zombie-etag to recreate, and `Storage.retouch/2` answers
  # `{:ok, expected_etag}` for it.
  @callback retouch(shard_id :: String.t(), expected_etag :: String.t()) ::
              {:ok, String.t()} | {:error, term()}
  @optional_callbacks stored_usage: 0, flush: 6, released_dirty?: 1, retouch: 2

  # The cross-store DR backstop (expert review #6): a deleted tenant's re-mint guard is the Postgres
  # directory (loaded into the Tombstones ETS), but a Postgres point-in-time restore rolls the
  # directory back and can resurrect a deleted tenant. Storage is NOT rolled back, so a tiny tombstone
  # marker here — under a `tombstones/<shard_id>` key that `purge_shard` never touches (a distinct
  # namespace, not a `<shard>@…` object) — survives the restore. `put_tombstone/1` is written on
  # delete; `tombstoned_ids/0` is the boot-time union scan that repopulates the ETS despite a rollback.
  @callback put_tombstone(shard_id :: String.t()) :: :ok | {:error, term()}
  @callback tombstoned_ids() :: {:ok, [String.t()]} | {:error, term()}
  # One id's marker, for the open path's resurrection guard (`PromoteOnOpen`): a takeover that finds
  # no object may promote a peer's replica, and must not do it for a tenant whose purge already ran.
  @callback tombstone_present?(shard_id :: String.t()) :: {:ok, boolean()} | {:error, term()}

  # The durable token-revocation floor (expert review #6, DR backstop). Token revocation bumps a
  # per-shard `token_version` in the Postgres directory; a directory point-in-time restore rolls it
  # back and revoked tokens verify again. This mirrors the floor (a monotonic high-water mark) to
  # storage under a `tokenfloors/<shard_id>` key so `HranaAuth.Revocations` can union it on a cold
  # read and never drop below it — keeping a revocation durable across a directory restore.
  #
  # `put_token_floor/2` is a MONOTONIC write (expert review 2026-11-07 #30): it stores
  # `max(stored, version)`, never lowers, and answers `:ok` when the stored value is already
  # at/above `version`. Two bumps (a revoke racing a RevokeJob, an operator rotate racing either)
  # reach storage in either order, so a blind overwrite let v3 land after v4 and LOWER the floor —
  # the revoked v3 token then verified again after a directory restore. A backend that can only
  # overwrite must read-compare-write under a real conditional write (S3: `If-Match` the etag it
  # read, `If-None-Match: *` when absent).
  @callback put_token_floor(shard_id :: String.t(), version :: non_neg_integer()) ::
              :ok | {:error, term()}
  @callback read_token_floor(shard_id :: String.t()) ::
              {:ok, non_neg_integer() | nil} | {:error, term()}

  # Same read, bounded for a caller on the `hello` critical path (expert review 2026-10-29 #20).
  # `opts[:budget_ms]` makes it ONE attempt: no retries, and the wire time (`receive_timeout` and
  # `pool_timeout` for an HTTP backend) capped at the budget. Without it the read is Req's default
  # GET (up to 3 retries, 15 s receive / 5 s pool per attempt) — fine for the DR sweep, which has
  # no client waiting. The option is per-call; the request defaults shared with lease/flush/
  # heartbeat traffic are untouched. A backend that does no I/O (Local) ignores it.
  @callback read_token_floor(shard_id :: String.t(), opts :: keyword()) ::
              {:ok, non_neg_integer() | nil} | {:error, term()}

  @doc "Pulls the shard's stored file to `local_path`, returning its etag (`nil` if absent)."
  # `{:absent, _}` was missing here while the `@callback` above has carried it since expert review
  # 2026-08-01 #24 — the delegating spec contradicted the contract it delegates to, and callers
  # matching the absent case (`Fathom.Shard.revalidate_takeover/2`, `mix fathom.shard`) therefore
  # read as dead code. That case is not incidental: it is how "no object, or a steal sentinel"
  # is told apart from "a real object", which #24 introduced precisely because a sentinel used to
  # read as a genuine snapshot of an empty database.
  @spec pull(String.t(), Path.t()) ::
          {:ok, String.t()} | {:absent, String.t() | nil} | {:error, term()}
  def pull(shard_id, local_path), do: backend().pull(shard_id, local_path)

  @doc """
  Pulls one bucket VERSION of the shard's live object to `local_path`, decoded and verified exactly
  like `pull/2` (expert review 2026-10-08 #22). S3 only — object versions are a bucket feature, so
  any other backend answers `{:error, {:object_versions_unsupported, backend}}`.
  """
  @spec pull_object_version(String.t(), String.t(), Path.t()) ::
          {:ok, String.t() | nil} | {:error, term()}
  def pull_object_version(shard_id, version_id, local_path) do
    case backend() do
      Fathom.Shard.Storage.S3 ->
        Fathom.Shard.Storage.S3.pull_object_version(shard_id, version_id, local_path)

      other ->
        {:error, {:object_versions_unsupported, other}}
    end
  end

  @doc "Unconditional flush of `local_path` (unfenced — see `flush/3` for the coordinator)."
  @spec flush(String.t(), Path.t()) :: :ok | {:error, term()}
  def flush(shard_id, local_path), do: backend().flush(shard_id, local_path)

  @doc "Fenced flush: writes only if the stored object still matches `expected_etag`. See callback."
  @spec flush(String.t(), Path.t(), String.t() | nil) ::
          {:ok, String.t(), carried_lineage()} | {:error, :superseded} | {:error, term()}
  def flush(shard_id, local_path, expected_etag),
    do: backend().flush(shard_id, local_path, expected_etag, nil)

  @doc "Fenced flush carrying a position stamp. See the `c:flush/4` callback."
  @spec flush(String.t(), Path.t(), String.t() | nil, position() | nil) ::
          {:ok, String.t(), carried_lineage()} | {:error, :superseded} | {:error, term()}
  def flush(shard_id, local_path, expected_etag, position),
    do: backend().flush(shard_id, local_path, expected_etag, position)

  @doc "Fenced flush carrying a position stamp and a lineage counter. See the `c:flush/5` callback."
  @spec flush(
          String.t(),
          Path.t(),
          String.t() | nil,
          position() | nil,
          non_neg_integer() | {:carried, non_neg_integer() | :none} | nil
        ) ::
          {:ok, String.t(), carried_lineage()} | {:error, :superseded} | {:error, term()}
  def flush(shard_id, local_path, expected_etag, position, lineage),
    do: backend().flush(shard_id, local_path, expected_etag, position, lineage)

  @doc "Fenced flush with options (`:pre_put`). See the `c:flush/6` callback."
  @spec flush(
          String.t(),
          Path.t(),
          String.t() | nil,
          position() | nil,
          non_neg_integer() | {:carried, non_neg_integer() | :none} | nil,
          keyword()
        ) ::
          {:ok, String.t(), carried_lineage()} | {:error, :superseded} | {:error, term()}
  def flush(shard_id, local_path, expected_etag, position, lineage, opts) do
    b = backend()

    if Code.ensure_loaded?(b) and function_exported?(b, :flush, 6),
      do: b.flush(shard_id, local_path, expected_etag, position, lineage, opts),
      else: b.flush(shard_id, local_path, expected_etag, position, lineage)
  end

  @doc """
  The next lineage value for `shard_id`, given what the store currently holds.

  Strictly greater than anything previously stamped for this shard, which is the whole property
  the lock epoch failed to provide. 1 for a shard nothing has ever flushed.

  **The MAX of the two stored numbers, not a preference between them**, and that is the whole
  subtlety. During a rolling upgrade a shard's object is written alternately by nodes that stamp a
  lineage and nodes that still stamp the LOCK epoch, and `flush/5`'s `nil` deliberately leaves an
  existing lineage in place — so the two keys drift apart and EITHER can be the larger. Seeding
  from the lineage alone would hand out a number below an epoch a not-yet-upgraded peer had
  already shipped to its replicas, and that replica would then outrank the object: exactly the
  promotion this counter exists to prevent, reintroduced by the migration to it.
  """
  @spec next_lineage(%{lineage: non_neg_integer() | nil, position: position() | nil} | nil) ::
          pos_integer()
  def next_lineage(nil), do: 1

  def next_lineage(head) do
    max(
      non_neg(Map.get(head, :lineage)),
      non_neg(
        case Map.get(head, :position) do
          %{epoch: e} -> e
          _ -> nil
        end
      )
    ) + 1
  end

  defp non_neg(n) when is_integer(n) and n >= 0, do: n
  defp non_neg(_), do: 0

  @doc "The stored object's position stamp, or `nil` if it carries none. See the callback."
  @spec object_position(String.t()) :: {:ok, position() | nil} | {:error, term()}
  def object_position(shard_id), do: backend().object_position(shard_id)

  @doc """
  Serialize a position stamp for transport: `"<epoch>:<wal_gen>:<offset>"`, or
  `"<epoch>:<wal_gen>:<offset>:<salt1>"` when the WAL's identity is known.

  Deliberately a fixed integer shape rather than a map format: this crosses a network and comes
  back from an object a tenant's node wrote, so `parse_position/1` must be able to refuse anything
  unexpected without inventing a value. Shared here so every backend encodes it identically — a
  per-backend format would be a contract only the double ever tested.

  ## Why the fourth field exists (expert review 2026-08-26 #2)

  `wal_gen` is SQLite's `ckpt_seq`, which counts checkpoints WITHIN ONE WAL FILE and restarts at 0
  when SQLite deletes and recreates the `-wal`. That is not exotic — it happens on the last
  connection close, which `snapshot_and_upload/1` notes is frequently the periodic flush itself, so
  it is the QUIET-TENANT path. Measured on this codebase:

      stream 1 open   ckpt_seq=0  salt1=977542977   (wal exists)
      after close     wal UNLINKED
      stream 2 open   ckpt_seq=0  salt1=978380554   (wal exists)

  Same generation number, unrelated WAL. `salt1` is what distinguishes them, and the follower side
  has carried it all along (`FollowerLog.t()`); only the object stamp did not.

  ## Mixed-version fleets

  Both directions degrade INERT, which is why this needs no rollout flag. An old node reading a
  longer stamp gets `nil` from its `parse_position/1` (unexpected shape) and treats the object as
  un-overridable. A new node reading a shorter one parses it without a salt or without an ordinal,
  and `Promote.fresher?/2` refuses to rank. Both answers are "never override the stored object" —
  the pre-A2 behaviour AGENTS.md already calls "never worse than off".

  That is also why the ordinal (#2 step 3) could be added as a FIFTH field rather than needing its
  own gate the way the wire frame did: a stamp is read by one node at a time out of storage, so a
  shape it does not understand costs it a promotion it would not have made anyway. A wire frame is
  read by a peer that answers `{:error, :malformed}` and closes the socket, which is why
  `Protocol.ordinal_wire?/0` exists and this has no counterpart.
  """
  @spec encode_position(position()) :: String.t()
  # THE ORDINAL IS THE FOURTH FIELD AND THE SALT THE FIFTH, which reverses the slot the salt-bearing
  # groundwork reserved (#2, before step 3 settled the design). The ordinal is the field that RANKS,
  # so it has to be expressible ALONE — `position_after_checkpoint/2` stamps one for a WAL that no
  # longer exists and therefore has no current salt to name. With the salt fourth that stamp would
  # need an empty slot as a sentinel, which is the kind of encoding that goes wrong quietly.
  #
  # Safe to reorder because NOTHING EVER WROTE a four-field stamp: the salt clause was reachable
  # only from a `position` map carrying `:salt1`, and no code path built one. Verified by grep
  # before the change, and `flush_position_test` pins the new layout.
  def encode_position(%{epoch: e, wal_gen: g, offset: o, wal_ordinal: n, salt1: s})
      when is_integer(n) and is_integer(s),
      do: "#{e}:#{g}:#{o}:#{n}:#{s}"

  def encode_position(%{epoch: e, wal_gen: g, offset: o, wal_ordinal: n}) when is_integer(n),
    do: "#{e}:#{g}:#{o}:#{n}"

  def encode_position(%{epoch: e, wal_gen: g, offset: o}), do: "#{e}:#{g}:#{o}"

  @doc """
  Parse a position stamp, or `nil` for anything that is not exactly one.

  Every failure returns `nil` — absent, malformed, negative, extra fields. `nil` means "unknown",
  and the only thing that consumes a position treats unknown as "never override the stored
  object", so garbage degrades to the safe answer instead of a fabricated ordering.
  """
  @spec parse_position(String.t() | nil) :: position() | nil
  def parse_position(nil), do: nil

  def parse_position(raw) when is_binary(raw) do
    case String.split(raw, ":") do
      # A stamp written before #2 has three fields and still parses — it simply carries no ordinal,
      # which `Promote.fresher?/2` treats as unknown and therefore never overrides.
      [e, g, o] -> parse_position(e, g, o, nil, nil)
      # The ordinal-bearing form (#2 step 3), the only one `Promote.fresher?/2` can RANK.
      [e, g, o, n] -> parse_position(e, g, o, n, nil)
      # …plus the salt that names the WAL the ordinal belongs to, when there is a current one.
      [e, g, o, n, s] -> parse_position(e, g, o, n, s)
      _ -> nil
    end
  end

  def parse_position(_), do: nil

  defp parse_position(e, g, o, n, s) do
    with {epoch, ""} when epoch >= 0 <- Integer.parse(e),
         {gen, ""} when gen >= 0 <- Integer.parse(g),
         {off, ""} when off >= 0 <- Integer.parse(o),
         {:ok, ord} <- parse_field(n),
         {:ok, salt} <- parse_field(s) do
      %{epoch: epoch, wal_gen: gen, offset: off}
      |> put_if(:wal_ordinal, ord)
      |> put_if(:salt1, salt)
    else
      _ -> nil
    end
  end

  defp put_if(map, _key, nil), do: map
  defp put_if(map, key, value), do: Map.put(map, key, value)

  defp parse_field(nil), do: {:ok, nil}

  defp parse_field(s) when is_binary(s) do
    case Integer.parse(s) do
      {v, ""} when v >= 0 -> {:ok, v}
      # A malformed field is NOT "absent" — the whole stamp is refused, matching this function's
      # rule that anything unexpected returns nil rather than a partially-invented value.
      _ -> :error
    end
  end

  @doc "The stored object's current etag (`nil` if absent) without transferring the body."
  @spec object_etag(String.t()) :: {:ok, String.t() | nil} | {:error, term()}
  def object_etag(shard_id), do: backend().object_etag(shard_id)

  @doc "The object's etag and position stamp from ONE read. See the callback."
  @spec object_head(String.t()) ::
          {:ok,
           %{etag: String.t() | nil, position: position() | nil, md5: String.t() | nil} | nil}
          | {:error, term()}
  def object_head(shard_id), do: backend().object_head(shard_id)

  @doc "The stored object's `user_version` without pulling it. See the callback."
  @spec object_user_version(String.t()) :: {:ok, integer()} | {:absent, nil} | {:error, term()}
  def object_user_version(shard_id), do: backend().object_user_version(shard_id)

  @doc """
  Acquires `shard_id`'s lease for `owner` with a `ttl_ms` window. Returns
  `{:error, {:held, owner, stealable_at_ms | nil}}` if another owner holds a live lease, or
  `{:error, reason}` on a transient store error (the caller must NOT proceed —
  see the module doc on failing closed).
  """
  @spec acquire_lease(String.t(), String.t(), pos_integer()) ::
          {:ok, lease()}
          | {:error, {:held, String.t() | :unknown, integer() | nil}}
          | {:error, term()}
  def acquire_lease(shard_id, owner, ttl_ms),
    do: backend().acquire_lease(shard_id, owner, ttl_ms)

  @doc """
  Renews `lease` on `shard_id`, extending its expiry by `ttl_ms`. Returns
  `{:error, :superseded}` once another owner has taken the lease (the holder must
  self-fence), or `{:error, reason}` on a transient store error (retry, don't
  fence — a transient blip is not loss of ownership).
  """
  @spec renew_lease(String.t(), lease(), pos_integer()) ::
          {:ok, lease()} | {:error, :superseded} | {:error, term()}
  def renew_lease(shard_id, lease, ttl_ms),
    do: backend().renew_lease(shard_id, lease, ttl_ms)

  @doc "Releases `lease` on `shard_id` (no-op if we no longer hold it)."
  @spec release_lease(String.t(), lease()) :: :ok | {:error, term()}
  def release_lease(shard_id, lease), do: backend().release_lease(shard_id, lease)

  @doc """
  Releases `lease` while keeping `claim` — the lineage its holder may have shipped A2 frames under —
  durable for the next acquirer (expert review 2026-10-12 #3). A non-integer `claim` (`:disabled`,
  `:unknown`, `nil`: nothing was shipped under a stated lineage) is a plain `release_lease/2`.

  ## Why a release can lose a lineage

  A fresh-created lock carries no claim, so its holder's lineage is `next_lineage(object at open)`,
  and only a successful flush makes that number durable (the object's lineage stamp). A holder whose
  DROP flush fails (an S3 brownout, `:drop_flush_timeout`, a fence skip) keeps its local copy and
  releases — and `release_lease/2` DELETES the lock. The next acquire is then a fresh create, and
  `next_lineage` of the unchanged object is the SAME number the previous holder shipped under. Two
  ownerships with one label:

    * promote-on-open declines the old owner's replica (`rl >= lineage`), so its quorum-acked
      writes are not recovered;
    * a follower holding the old owner's frames sees an EQUAL lineage and an equal (reset-to-1) lock
      epoch, so `FollowerLog.reseed?/2` says "same ownership", the salt change routes through
      `decide_fresh/2`, the reset verdict is `:complete` (a new owner's session states no
      `prev_extent`), and `absorb_before_reset` checkpoints the OLD owner's WAL into the replica,
      clears `torn`, and appends the NEW owner's frames on top — a promotable hybrid of two
      ownerships.

  `takeover_claim/2` already fixed this for a takeover of an EXISTING lock (2026-09-29 #3); the
  release path was the remaining way to reach the fresh-create bound.

  ## The marker

  So instead of deleting, the lock is overwritten (conditionally — only while it is still ours)
  with a lock naming a SENTINEL owner that no node can be, at expiry 0, carrying `claim`. Every
  existing reader already handles it correctly with no change: the sentinel has no heartbeat and
  its TTL is long past, so `owner_live?` reads it as dead — `lease_holder/1` answers `:free`, and the
  next `acquire_lease/3` takes the ordinary STEAL path, whose `takeover_claim/2` goes strictly above
  the recorded claim. `check_lease/2`/`renew_lease/3` see a foreign owner, i.e. `:superseded`, which
  is right: the releaser gave the lease up.

  Used only on the release paths that did NOT stamp the lineage (a successful flush makes it
  durable on the object, so a clean drop keeps deleting and the 1-RTT fresh-create open stays the
  common path). The cost lands on the one open after a failed drop: the steal path's extra reads.
  """
  @spec release_lease(String.t(), lease(), term()) :: :ok | {:error, term()}
  def release_lease(shard_id, lease, claim) when is_integer(claim) and claim > 0,
    do: backend().release_lease_keeping_claim(shard_id, lease, claim)

  def release_lease(shard_id, lease, _no_claim), do: release_lease(shard_id, lease)

  @doc """
  `release_lease/3`, but ALWAYS leaves the released marker — with `claim` when it is a stated
  lineage, without one otherwise (expert review 2026-10-15 #18).

  For a drop flush whose PUT outcome is AMBIGUOUS (a timeout, an exit, a transport error, a 5xx):
  the upload may still land after we let go. `release_lease/3` deletes the lock when there is no
  integer lineage (replication off, or `:unknown`), so the next opener fresh-creates the lock —
  no steal, so no steal-touch — and its fence etag is the very etag the in-flight PUT `If-Match`es.
  The late PUT then succeeds over the new owner's open. The marker sends the next acquire down the
  STEAL path instead, whose touch rotates the object's etag so the late PUT 412s. With no claim the
  steal's `takeover_claim/2` is `next_lineage(object) + 1` (replicating) or nothing at all (off) —
  both already handled for an ordinary claimless stolen lock.
  """
  @spec release_lease_fenced(String.t(), lease(), term()) :: :ok | {:error, term()}
  def release_lease_fenced(shard_id, lease, claim) do
    claim = if is_integer(claim) and claim > 0, do: claim
    backend().release_lease_keeping_claim(shard_id, lease, claim)
  end

  @doc """
  Gives back a lock that names `owner` after an acquire that may have written it FAILED (expert
  review 2026-11-07 #26). `acquire_lease/3` returns `{:error, reason}` for a lock PUT whose reply was
  lost (the write landed, the caller never heard) and for a steal whose touch failed; the coordinator
  then stops with no lease in hand, and the lock names a LIVE node. Every peer reads `{:held, us}`
  and a failover, migration or handoff acquire is refused until this node's own next open of the
  shard reclaims it — which may be never, once the LB has remapped it.

  Reads the lock and acts only when it names exactly `owner` (incarnation-qualified, so no other
  node can have written it):

    * a plain first-create lock (epoch 1, no claim, no interrupted-steal marker) is DELETED — the
      next acquire is a fresh create and nothing is lost;
    * a lock that still carries the interrupted-steal marker (`touch_pending`) becomes a released
      marker, never a delete: that would make the next acquire a fresh create at epoch 1 with no
      steal-touch, the trap `release_lease/3` exists to avoid;
    * anything else is KEPT (`stranded_release/1` says why).

  The caller decides WHEN this is safe; `Fathom.Shard` calls it only for a COLD open, where the node
  holds no local copy whose unflushed writes the lock might be protecting.

  Best effort and NOT a closed window: a PUT that is merely delayed can land after the read saw no
  lock. Such a lock heals the way it did before — on this node's next open of the shard.
  """
  @spec release_if_owned(String.t(), String.t()) :: :ok | {:error, term()}
  def release_if_owned(shard_id, owner), do: backend().release_if_owned(shard_id, owner)

  # Deliberately not a possible `Fathom.Shard.Heartbeat.owner/0` (`<node>#<nonce>`) nor a migrator
  # owner (`migrator@<node>@<token>`): it contains neither `@` nor `#`, so no node ever holds a
  # heartbeat under it and no acquirer can match it as "ours".
  @released_owner "-released-"

  @doc """
  The lock body `release_lease/3` leaves behind: a sentinel owner, long expired, carrying `claim`.
  Shared so every backend writes the identical marker.
  """
  @spec released_marker(lease(), pos_integer() | nil) :: lease()
  def released_marker(%{epoch: epoch} = lease, claim)
      when (is_integer(claim) and claim > 0) or is_nil(claim) do
    # No claim (`release_lease_fenced/3` with no stated lineage, expert review 2026-10-15 #18): the
    # marker still makes the next acquire a STEAL; it just records no lineage to go above.
    marker =
      with_claim(%{owner: @released_owner, epoch: epoch, expires_at_ms: 0}, claim)

    marker =
      case lease do
        %{clean_touch: {from, to}} when is_binary(from) and is_binary(to) ->
          Map.merge(marker, %{touched_from: from, touched_to: to})

        _ ->
          marker
      end

    marker =
      case released_by(lease) do
        by when is_binary(by) -> Map.put(marker, :released_by, by)
        _ -> marker
      end

    # The owners this holder replaced stay on the chain through a CLEAN release only (audit 2026-12-01
    # #6; narrowed by the 2026-12-04 review #3). A clean holder wrote nothing and passes the chain on, so
    # an unclean A -> B (dies) -> C (refuses under quorum, releases clean) -> D still excludes A. A holder
    # that SERVED (an ordinary or dirty release) finished its own recovery over those owners already, so
    # carrying them further only costs the next opener answers: with the chain never cleared, a replicating
    # fleet's floor lost its spare answer on any shard taken over twice without a successful drop between
    # (a successful drop deletes the lock, which resets the chain; crash storms and S3 brownouts do not).
    # The review's own prescription (RegressionPanel #1: extend the chain only from an unclean steal or a
    # DIRTY marker, return [] for a clean one) is the opposite and wrong: in A -> B (dies) -> C (refuses
    # under quorum, releases CLEAN) -> D it would drop A from D's floor, the exact hole this chain closes.
    marker =
      case lease do
        %{clean_release: true, took_from: [_ | _] = owners} -> Map.put(marker, :took_from, owners)
        _ -> marker
      end

    case lease do
      %{dirty_release: true} -> Map.put(marker, :dirty, true)
      _ -> marker
    end
  end

  # WHO THE NEXT OPENER MUST NOT COUNT (Jepsen 2026-10-28, power-loss run, shard 15). Recovery
  # excludes the previous owner from its responder floor, because a node that held the lease was
  # never its own follower: its "I hold nothing" says nothing about the tail it wrote. A steal of a
  # released marker used to name only the sentinel, so the floor counted the real last writer's
  # empty answer. Observed: fathom2 wrote, its flush failed, fathom3 stole and REFUSED under quorum
  # (releasing clean), and fathom3's retry stole its own marker, counted fathom2's nil, met the floor
  # without the one live acker, and opened from the object over a quorum-acked write.
  #
  # A holder that wrote (or may have) names ITSELF. A clean holder wrote nothing, so it passes on
  # whoever it took the lease from, which chains through any number of clean visitors.
  defp released_by(%{clean_release: true} = lease), do: floor_owner(lease)
  defp released_by(lease), do: Map.get(lease, :owner)

  @doc """
  The owner a recovery under `lease` must exclude from its responder floor: the owner the lease was
  stolen from, or, when that was a released marker, the holder the marker names (`:released_by`).
  `nil` for a fresh create or a marker that names nobody. Pure.
  """
  @spec floor_owner(map()) :: String.t() | nil
  def floor_owner(lease) do
    case Map.get(lease, :prev_owner) do
      @released_owner -> Map.get(lease, :released_by)
      prev -> prev
    end
  end

  # How many replaced owners a lock remembers. Two beyond the one stolen from covers an unclean
  # intermediate takeover (A -> B dies -> C) with room for one more; each remembered owner is one
  # fewer definite answer toward a recovery's responder floor, so this is an availability cost and
  # stays small.
  @took_from_max 2

  @doc """
  EVERY owner a recovery under `lease` must exclude from its responder floor: `floor_owner/1` plus the
  owners the lock remembers it replaced (`:took_from`), de-duplicated. `[]` for a fresh create. Pure.

  Expert audit 2026-12-01 #6. `floor_owner/1` names only the owner this lease was stolen from, so after
  an unclean intermediate takeover (A holds; B steals and dies after the steal-touch; C steals) the
  floor excluded B and counted A's empty answer, though A may hold a quorum-acked tail B never
  recovered. Excluding more owners only ever shrinks the set of definite answers (an availability
  cost, never a second writer).
  """
  @spec floor_owners(map()) :: [String.t()]
  def floor_owners(lease) do
    [floor_owner(lease) | Map.get(lease, :took_from, [])]
    |> Enum.filter(&is_binary/1)
    |> Enum.uniq()
  end

  @doc """
  The `:took_from` list for a lock taken over from `source` (a decoded lock, or the dead owner's body)
  whose owner string was `other`: `other` itself, or, when `source` is a released marker, the holder it
  names; then what `source` already remembered. De-duplicated and bounded. `[]` with replication off.
  """
  @spec stolen_took_from(String.t(), map()) :: [String.t()]
  def stolen_took_from(other, source) do
    # `[]` with replication OFF: the list exists for the recovery floor, which only a replicating
    # fleet runs, so the lock body stays byte-identical on a fleet that is not (the same rule as
    # `with_claim/2`'s nil, pinned by `TakeoverLineageClaimTest`).
    if Fathom.Shard.Replication.Fleet.replicating?() do
      first = if other == @released_owner, do: Map.get(source, :released_by), else: other

      [first | Map.get(source, :took_from, [])]
      |> Enum.filter(&is_binary/1)
      |> Enum.uniq()
      |> Enum.take(@took_from_max)
    else
      []
    end
  end

  @doc """
  What `release_if_owned/2` does with a lock that names the caller: `:delete`, `{:marker, lease}` —
  the released marker to write in its place — or `:keep`. Pure, shared by every backend so they
  decide alike.

    * A plain first-create lock (epoch 1, no claim, no interrupted-steal marker) holds nothing the
      next acquire needs, so it is deleted and that acquire stays the 1-RTT fresh create.
    * A lock still carrying an INTERRUPTED-STEAL marker was never served from, so it is a CLEAN
      release: the marker names the previous holder (`released_by`, via `floor_owner/1`, so recovery
      still excludes THAT node from its responder floor, not us) and keeps the touch provenance of
      any clean marker the steal had taken over (`touched_from`/`touched_to`), so the chain the next
      stealer follows is not cut. No touch happened, so no new provenance is invented. It is never
      deleted: the next acquire would be a fresh create at epoch 1 with no steal-touch (see
      `release_lease/3`).
    * EVERY OTHER shape is KEPT. A lock at a higher epoch or carrying a claim may be an ordinary
      lock of this node's from before the failed acquire — a coordinator that crashed while the
      node stayed up — and while it names a live node it is what keeps peers out of a shard whose
      local copy may hold acked-but-unflushed writes. Turning it into a marker would hand a live
      node's dirty shard to the first peer to ask.
  """
  @spec stranded_release(lease()) :: :delete | {:marker, lease()} | :keep
  def stranded_release(%{touch_pending: true} = lock) do
    clean = Map.put(lock, :clean_release, true)

    lease =
      case lock do
        %{touched_from: from, touched_to: to} when is_binary(from) and is_binary(to) ->
          Map.put(clean, :clean_touch, {from, to})

        _ ->
          clean
      end

    {:marker, released_marker(lease, Map.get(lock, :claim))}
  end

  def stranded_release(%{epoch: 1} = lock) when not is_map_key(lock, :claim), do: :delete
  def stranded_release(_lock), do: :keep

  @doc """
  `lease` marked as an INTERRUPTED STEAL of `prev_owner`'s lock `source` (expert review 2026-11-07
  #6): the body the steal PUT writes. The marker rides in that one PUT, so it exists exactly when
  the lock does — whatever happens to the PUT's reply — and the same owner's next acquire, which
  would otherwise read an ordinary lock of its own, knows the steal-touch is owed. It also carries
  what the success path puts on the lease from `source` (`released_by`, and the touch provenance of
  a clean released marker), which the rewritten body would otherwise lose.
  """
  @spec pending_steal(lease(), String.t(), map()) :: lease()
  def pending_steal(lease, prev_owner, source) when is_binary(prev_owner) do
    lease
    |> Map.merge(Map.take(source, [:released_by, :touched_from, :touched_to]))
    |> Map.merge(%{
      touch_pending: true,
      prev_owner: prev_owner,
      took_from: stolen_took_from(prev_owner, source)
    })
  end

  @doc """
  Re-rotate the object's etag when a flush landed back on `expected_etag` (expert review
  2026-10-13 #17). See the `retouch/2` callback.
  """
  @spec retouch(String.t(), String.t()) :: {:ok, String.t()} | {:error, term()}
  def retouch(shard_id, expected_etag) do
    mod = backend()
    _ = Code.ensure_loaded(mod)

    if function_exported?(mod, :retouch, 2),
      do: mod.retouch(shard_id, expected_etag),
      else: {:ok, expected_etag}
  end

  @doc """
  `lease` annotated so the released marker it leaves says "the releaser kept acked-but-unflushed
  writes" (expert review 2026-10-13 #7). The opposite of `with_clean_touch/1`, and used on the
  `keep_local_release_lease/3` paths only. `Fathom.Shards.RemoteFlush` reads it
  (`released_dirty?/1`) so a flush asked of a node that is not the holder fails closed instead of
  answering `:ok` over a stale stored object. Cleared by whoever next steals the marker and writes
  its own: the question the flag answers is "is the object missing writes that exist only on a
  released holder's disk", and the next opener's flush or release decides that afresh.
  """
  @spec with_dirty_release(map()) :: map()
  def with_dirty_release(lease), do: Map.put(lease, :dirty_release, true)

  @doc """
  Is `shard_id`'s lock a released marker left by a DIRTY release? `true`/`false`, or
  `{:error, reason}` when the lock cannot be read. A backend without `released_dirty?/1` answers
  `false`.
  """
  @spec released_dirty?(String.t()) :: boolean() | {:error, term()}
  def released_dirty?(shard_id) do
    mod = backend()
    _ = Code.ensure_loaded(mod)

    if function_exported?(mod, :released_dirty?, 1),
      do: mod.released_dirty?(shard_id),
      else: false
  end

  @doc """
  `lease` annotated so the released marker it leaves records its steal-touch's provenance (expert
  review 2026-10-12 #10). ONLY for a CLEAN release — a holder that wrote nothing.

  A steal rotates the data object's etag with a content-identical touch (`touch_object`), so a
  zombie's late `If-Match` PUT fails. The cost: the previous holder's local copy is stamped with the
  PRE-touch etag, and when it reopens later its fork check sees `sidecar != store` and quarantines
  its own acked copy as a fork — though only a touch happened. The marker carries `touched_from`
  (the etag whose bytes the object still holds: this lease's touch ORIGIN, which itself chains
  through an earlier clean marker — see `touch_origin/2`) and `touched_to` (the touch's output), so
  the next stealer can tell "only touches since your sidecar" from a real fork.

  Never for a dirty release: a holder that wrote without making it durable may have shipped A2
  frames above the previous holder's, and forgiving the touch would let a warm local pre-empt the
  promotion of those writes. A lease with no touch (a fresh create, a renewed legacy lease) is
  returned unchanged, which is the pre-fix behaviour (fork).
  """
  @spec with_clean_touch(map()) :: map()
  def with_clean_touch(%{touch_post_etag: to} = lease) when is_binary(to) do
    lease = Map.put(lease, :clean_release, true)

    case Map.get(lease, :touch_origin_etag) || Map.get(lease, :touch_pre_etag) do
      from when is_binary(from) -> Map.put(lease, :clean_touch, {from, to})
      _ -> lease
    end
  end

  def with_clean_touch(lease), do: Map.put(lease, :clean_release, true)

  @doc """
  The ORIGIN of a steal-touch that rotated the object from `pre` (expert review 2026-10-12 #10): the
  etag whose bytes the object still holds. When the stolen lock was a clean released marker whose
  own touch produced exactly `pre`, the bytes at `pre` are those at the marker's `touched_from`, so
  the chain continues; otherwise (a write landed since, or no provenance) it is `pre` itself.
  """
  @spec touch_origin(map(), String.t() | nil) :: String.t() | nil
  def touch_origin(%{touched_to: to, touched_from: from}, pre)
      when is_binary(to) and is_binary(from) and to == pre,
      do: from

  def touch_origin(_stolen_lock, pre), do: pre

  @doc "The sentinel owner `released_marker/2` writes."
  @spec released_owner() :: String.t()
  def released_owner, do: @released_owner

  @doc """
  The shared policy half of a **conditional** lease release that came back "not the object I
  wrote" (S3's `412 Precondition Failed`). Lives here, not in a backend, because it is a decision
  every etag-carrying backend has to make identically — and because putting it here is what lets
  the default test suite exercise it (the suite's backend is `Fathom.Test.FaultyStorage`, so a
  policy implemented inside each backend would be tested only against the double).

  A 412 is **two** situations, and reporting `:ok` for both is how a lock gets stranded silently:

    * the lock is now **someone else's** — a correct no-op. Deleting it would remove a live
      owner's lock, which is finding #22 and the reason the delete is conditional at all.

    * the lock is **still ours at a different etag** — a leak reported as success. Our own etag
      rotates under us: a same-owner reclaim rewrites the lock (`S3.acquire_existing/4`, same
      epoch, new etag) and so does a legacy-mode `renew_lease/3`. The stranded lock then names a
      LIVE node with no coordinator behind it, `owner_live?` reads that node's fresh heartbeat
      forever, and no peer, failover or migrator can ever take the shard — while it keeps serving,
      because its own node reclaims at the same incarnation. That combination is why this survived
      #9 and #11: both fixed CALLERS that released with a stale lease, so any rotation whose result
      the caller did not receive still leaked.

  `read_owner` returns `{:ours, handle}` / `:not_ours` / `{:error, reason}`, where `handle` is
  whatever the backend needs to condition the retry on what it just read (the fresh etag, for S3).
  `delete_current` receives that handle. Threading it through the return value rather than stashing
  it keeps the two closures independent — an earlier draft passed it via the process dictionary and
  the `Process.put(...) && :ours` idiom silently returned `nil`, because `Process.put/2` returns the
  PREVIOUS value.

  One extra round trip, only on the 412 path, which a healthy release never takes.
  """
  @spec resolve_stale_release(
          String.t(),
          lease(),
          (-> {:ours, term()} | :not_ours | {:error, term()}),
          (term() -> :ok | {:error, term()})
        ) :: :ok | {:error, term()}
  def resolve_stale_release(shard_id, lease, read_owner, delete_current) do
    case read_owner.() do
      {:ours, handle} ->
        :telemetry.execute(
          [:fathom, :shard, :lease, :release_retried],
          %{count: 1},
          %{shard_id: shard_id, owner: Map.get(lease, :owner)}
        )

        delete_current.(handle)

      :not_ours ->
        :ok

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Read-only fence: returns `:ok` if `lease` is still the live lock for `shard_id`
  (same owner + epoch), `{:error, :superseded}` if another owner/epoch has taken it,
  or `{:error, reason}` on a transient store error. Unlike `renew_lease/3` this does
  not write — liveness is the node heartbeat, so the flush fence only needs to
  confirm ownership hasn't changed.
  """
  @spec check_lease(String.t(), lease()) :: :ok | {:error, :superseded} | {:error, term()}
  def check_lease(shard_id, lease), do: backend().check_lease(shard_id, lease)

  @doc """
  Read-only ownership probe: `{:held, owner}` if `shard_id` is owned by a live node,
  `:free` if no lock exists or its owner is dead (stealable), `{:error, reason}` on a
  transient store error. Never mutates. The rebalancer reconciler uses this as the
  authoritative "is this shard's data plane alive?" check before unpinning a dead node.
  """
  @spec lease_holder(String.t()) :: {:held, String.t()} | :free | {:error, term()}
  def lease_holder(shard_id), do: backend().lease_holder(shard_id)

  @doc """
  When `shard_id`'s current hold becomes stealable, in `now_ms/0` terms. See the callback.
  """
  @spec lease_stealable_at(String.t()) ::
          {:held, String.t(), integer()} | :free | {:error, term()}
  def lease_stealable_at(shard_id), do: backend().lease_stealable_at(shard_id)

  @doc """
  Renews this node's liveness heartbeat (`owner`), extending its expiry by `ttl_ms`.
  One object per node — the cost is O(nodes), not O(shards). Driven by
  `Fathom.Shard.Heartbeat`.
  """
  @spec renew_heartbeat(String.t(), pos_integer()) :: {:ok, heartbeat()} | {:error, term()}
  def renew_heartbeat(owner, ttl_ms), do: backend().renew_heartbeat(owner, ttl_ms)

  @doc """
  `renew_heartbeat/2` with a per-attempt budget: `opts[:budget_ms]` bounds one attempt's wire time.
  See the callback (expert review 2026-08-26 #14). Returns the store's clock as the third element
  for owner-skew detection (expert review 2026-09-05 #16).
  """
  @spec renew_heartbeat(String.t(), pos_integer(), keyword()) ::
          {:ok, heartbeat(), integer() | nil} | {:error, term()}
  def renew_heartbeat(owner, ttl_ms, opts),
    do: backend().renew_heartbeat(owner, ttl_ms, opts)

  @doc "Reads `owner`'s heartbeat (the liveness signal `acquire_lease/3` consults to steal)."
  @spec read_heartbeat(String.t()) :: {:ok, heartbeat()} | :not_found | {:error, term()}
  def read_heartbeat(owner), do: backend().read_heartbeat(owner)

  @doc "Clears `owner`'s heartbeat (clean node shutdown so its shards are immediately stealable)."
  @spec clear_heartbeat(String.t()) :: :ok | {:error, term()}
  def clear_heartbeat(owner), do: backend().clear_heartbeat(owner)

  @doc "Copies the shard's live object to its `version` (retains the old version for revert)."
  @spec retain(String.t(), non_neg_integer()) :: :ok | {:error, term()}
  def retain(shard_id, version), do: backend().retain(shard_id, version)

  @doc "Best-effort: whether a retained `<shard>@<version>` object exists (expert review #11)."
  @spec version_present?(String.t(), non_neg_integer()) :: boolean()
  def version_present?(shard_id, version), do: backend().version_present?(shard_id, version)

  @doc "Whether `<shard>@<version>` exists, distinguishing an absent copy from a store error (see `version_state` callback)."
  @spec version_state(String.t(), non_neg_integer()) :: :present | :absent | {:error, term()}
  def version_state(shard_id, version), do: backend().version_state(shard_id, version)

  @doc "Copies the shard's `version` object back to live (the revert step)."
  @spec restore(String.t(), non_neg_integer()) :: :ok | {:error, term()}
  def restore(shard_id, version), do: backend().restore(shard_id, version)

  @doc """
  Fenced restore: copies the shard's `version` object back over live only if the live object
  still matches `expected_etag` (`If-Match`). `{:error, :superseded}` on a mismatch — a steal
  changed the live object since the revert's fence, so the caller aborts instead of clobbering.
  See the callback docs.
  """
  @spec restore(String.t(), non_neg_integer(), String.t() | nil) ::
          :ok | {:error, :superseded} | {:error, term()}
  def restore(shard_id, version, expected_etag),
    do: backend().restore(shard_id, version, expected_etag)

  @doc "Deletes the shard's `version` object (idempotent; retirement)."
  @spec drop_version(String.t(), non_neg_integer()) :: :ok | {:error, term()}
  def drop_version(shard_id, version), do: backend().drop_version(shard_id, version)

  @doc """
  Copies the retained `<template_id>@<version>` snapshot to `dst_shard_id`'s LIVE
  object — the fork-from-template new-tenant bootstrap (finding #10). The caller must
  hold the dst shard's lease and stamp the copy's `user_version` afterward; see
  `Fathom.Migrator.fork_from_template/1`.
  """
  @spec fork_from(String.t(), non_neg_integer(), String.t()) :: :ok | {:error, term()}
  def fork_from(template_id, version, dst_shard_id),
    do: backend().fork_from(template_id, version, dst_shard_id)

  @doc """
  Deletes `shard_id`'s LIVE object (idempotent) — the fork path's failure cleanup, so
  an aborted fork leaves the shard to cold-open empty rather than carrying an
  unstamped schema copy. Callers must hold the shard's lease.
  """
  @spec drop_live(String.t()) :: :ok | {:error, term()}
  def drop_live(shard_id), do: backend().drop_live(shard_id)

  @doc """
  Forks a live shard to a new shard id — copies `src_id`'s live object to `dst_id`'s (the
  database-forking kernel, #14). `{:error, :dst_exists}` if the dst is already stored,
  `{:error, :no_source}` if the src isn't. See the callback.
  """
  @spec fork_shard(String.t(), String.t()) :: :ok | {:error, :dst_exists | :no_source | term()}
  def fork_shard(src_id, dst_id), do: backend().fork_shard(src_id, dst_id)

  @doc "Copies the shard's live object to a point-in-time snapshot `<shard>@snap-<snapshot_id>`."
  @spec snapshot(String.t(), String.t()) :: :ok | {:error, term()}
  def snapshot(shard_id, snapshot_id), do: backend().snapshot(shard_id, snapshot_id)

  @doc "Lists the shard's stored snapshots (`id` + byte size), newest id first."
  @spec list_snapshots(String.t()) :: {:ok, [snapshot()]} | {:error, term()}
  def list_snapshots(shard_id), do: backend().list_snapshots(shard_id)

  @doc """
  Fenced restore of snapshot bytes the caller ALREADY downloaded: copies them over live only if
  live still matches `expected_etag`; a write that raced in after the drain moves live's etag, so
  this returns `{:error, :superseded}` and does not clobber it (expert review 2026-07-18 #2,
  2026-08-26 #25).

  `Fathom.Snapshots.restore/3` reads the snapshot's `PRAGMA user_version` from a pulled temp to
  gate a cross-schema-version restore; passing that same temp here means the bytes that were
  version-checked are the bytes that get promoted. The caller owns `local_path` and deletes it.
  """
  @spec restore_snapshot_from_file(String.t(), Path.t(), String.t() | nil) ::
          :ok | {:error, :superseded} | {:error, term()}
  def restore_snapshot_from_file(shard_id, local_path, expected_etag),
    do: backend().restore_snapshot_from_file(shard_id, local_path, expected_etag)

  @doc "Deletes a stored snapshot (idempotent)."
  @spec drop_snapshot(String.t(), String.t()) :: :ok | {:error, term()}
  def drop_snapshot(shard_id, snapshot_id), do: backend().drop_snapshot(shard_id, snapshot_id)

  @doc "Downloads a snapshot's bytes to `local_path` (`{:ok, nil}` if absent). See the callback (#7)."
  # Both backends return `{:absent, _}` — S3 for a missing object AND for a steal sentinel,
  # Local for a missing file — and neither this spec nor the `@callback` said so.
  @spec pull_snapshot(String.t(), String.t(), Path.t()) ::
          {:ok, String.t() | nil} | {:absent, String.t() | nil} | {:error, term()}
  def pull_snapshot(shard_id, snapshot_id, local_path),
    do: backend().pull_snapshot(shard_id, snapshot_id, local_path)

  @doc """
  Deletes every stored object for `shard_id` — the live `.db`, the `.lock`, all retained
  `@<version>` copies, and all `@snap-<id>` snapshots — for full tenant erasure (finding #15).
  Idempotent and collision-safe (never touches a sibling id like `acme2`). See the callback.
  """
  @spec purge_shard(String.t()) :: :ok | {:error, term()}
  def purge_shard(shard_id), do: backend().purge_shard(shard_id)

  @doc "True if any stored object (of any kind) still belongs to `shard_id`. See the callback."
  @spec any_shard_object?(String.t()) :: {:ok, boolean()} | {:error, term()}
  def any_shard_object?(shard_id), do: backend().any_shard_object?(shard_id)

  @doc """
  Writes the durable tombstone marker for `shard_id` (the DR backstop, #6) — a tiny object under a
  `tombstones/` namespace that survives a Postgres directory restore and `purge_shard`. Idempotent.
  """
  @spec put_tombstone(String.t()) :: :ok | {:error, term()}
  def put_tombstone(shard_id), do: backend().put_tombstone(shard_id)

  @doc """
  Lists every tombstoned (deleted) shard id from durable storage — the boot-time union scan that
  keeps the re-mint guard complete even after a Postgres point-in-time restore (#6).
  """
  @spec tombstoned_ids() :: {:ok, [String.t()]} | {:error, term()}
  def tombstoned_ids, do: backend().tombstoned_ids()

  @doc """
  Is `shard_id`'s durable tombstone marker present? One HEAD (S3) or stat (Local), so the open path
  can ask about one id without the boot-time LIST. See the `c:tombstone_present?/1` callback.
  """
  @spec tombstone_present?(String.t()) :: {:ok, boolean()} | {:error, term()}
  def tombstone_present?(shard_id), do: backend().tombstone_present?(shard_id)

  @doc """
  Mirrors `shard_id`'s token-revocation floor to durable storage (the DR backstop, #6) as a
  MONOTONIC high-water mark: stores `max(stored, version)` and answers `:ok` without writing when
  the stored floor is already at/above `version` (expert review 2026-11-07 #30). Idempotent.
  """
  @spec put_token_floor(String.t(), non_neg_integer()) :: :ok | {:error, term()}
  def put_token_floor(shard_id, version), do: backend().put_token_floor(shard_id, version)

  @doc "Reads `shard_id`'s durable token-revocation floor (`nil` if none) — the boot/cold-read union (#6)."
  @spec read_token_floor(String.t()) :: {:ok, non_neg_integer() | nil} | {:error, term()}
  def read_token_floor(shard_id), do: backend().read_token_floor(shard_id)

  @doc """
  `read_token_floor/1` bounded to a single attempt of `opts[:budget_ms]` milliseconds of wire time
  (no retries). Used by `HranaAuth.Revocations` on the `hello` path (expert review 2026-10-29 #20).
  """
  @spec read_token_floor(String.t(), keyword()) ::
          {:ok, non_neg_integer() | nil} | {:error, term()}
  def read_token_floor(shard_id, opts), do: backend().read_token_floor(shard_id, opts)

  @doc """
  Aggregate storage footprint — `{object_count, total_bytes}` of the live shard objects — for the
  admin dashboard's storage panel. Best-effort and potentially expensive (an S3 LIST): poll it
  slowly and cache. Returns `{:error, :unsupported}` if the backend doesn't implement it.

  > At fleet scale prefer S3 Inventory / CloudWatch (`BucketSizeBytes`, `NumberOfObjects`) over a
  > live LIST — this is a small-scale / dev stand-in.
  """
  @spec stored_usage() :: {non_neg_integer(), non_neg_integer()} | {:error, term()}
  def stored_usage do
    b = backend()
    if function_exported?(b, :stored_usage, 0), do: b.stored_usage(), else: {:error, :unsupported}
  end

  @doc false
  @spec encode_lease(lease()) :: binary()
  def encode_lease(%{owner: owner, epoch: epoch, expires_at_ms: exp} = lease) do
    base = %{"owner" => owner, "epoch" => epoch, "expires_at_ms" => exp}

    base =
      case Map.get(lease, :claim) do
        claim when is_integer(claim) -> Map.put(base, "claim", claim)
        _ -> base
      end

    # A dirty released marker (expert review 2026-10-13 #7); absent otherwise.
    base = if Map.get(lease, :dirty) == true, do: Map.put(base, "dirty", true), else: base

    base =
      case Map.get(lease, :released_by) do
        by when is_binary(by) -> Map.put(base, "released_by", by)
        _ -> base
      end

    # The owners this lock replaced (audit 2026-12-01 #6); absent when empty, so every other body is
    # byte-identical to before. Old nodes ignore the unknown key.
    base =
      case Map.get(lease, :took_from) do
        [_ | _] = owners ->
          case Enum.filter(owners, &is_binary/1) do
            [] -> base
            owners -> Map.put(base, "took_from", Enum.take(owners, @took_from_max))
          end

        _ ->
          base
      end

    # Touch provenance rides only on a released marker (expert review 2026-10-12 #10) or an
    # interrupted steal that took one over (#6); absent otherwise, so every other lock body is
    # byte-identical to before.
    base =
      case lease do
        %{touched_from: from, touched_to: to} when is_binary(from) and is_binary(to) ->
          Map.merge(base, %{"touched_from" => from, "touched_to" => to})

        _ ->
          base
      end

    # THE INTERRUPTED-STEAL MARKER (expert review 2026-11-07 #6). Rides in the SAME single PUT as the
    # steal, so whatever happens to that PUT's reply, the lock itself says "this was taken from
    # `prev_owner` and the steal-touch is unconfirmed". Old nodes ignore the unknown keys.
    case lease do
      %{touch_pending: true, prev_owner: prev} when is_binary(prev) ->
        Jason.encode!(Map.merge(base, %{"touch_pending" => true, "prev_owner" => prev}))

      _ ->
        Jason.encode!(base)
    end
  end

  @doc false
  @spec decode_lease(binary()) :: {:ok, lease()} | :error
  def decode_lease(body) do
    case Jason.decode(body) do
      {:ok, %{"owner" => owner, "epoch" => epoch, "expires_at_ms" => exp} = m}
      when is_binary(owner) and is_integer(epoch) and is_integer(exp) ->
        lease = %{owner: owner, epoch: epoch, expires_at_ms: exp}

        lease =
          case Map.get(m, "claim") do
            claim when is_integer(claim) and claim > 0 -> Map.put(lease, :claim, claim)
            _ -> lease
          end

        lease = if Map.get(m, "dirty") == true, do: Map.put(lease, :dirty, true), else: lease

        lease =
          case Map.get(m, "released_by") do
            by when is_binary(by) -> Map.put(lease, :released_by, by)
            _ -> lease
          end

        lease =
          case Map.get(m, "took_from") do
            [_ | _] = owners ->
              case owners |> Enum.filter(&is_binary/1) |> Enum.take(@took_from_max) do
                [] -> lease
                owners -> Map.put(lease, :took_from, owners)
              end

            _ ->
              lease
          end

        lease =
          case m do
            %{"touched_from" => from, "touched_to" => to}
            when is_binary(from) and is_binary(to) ->
              Map.merge(lease, %{touched_from: from, touched_to: to})

            _ ->
              lease
          end

        # An interrupted steal (#6): `touch_pending` is only meaningful with the owner it was taken
        # from, so a body carrying one without the other decodes as an ordinary lock.
        case m do
          %{"touch_pending" => true, "prev_owner" => prev} when is_binary(prev) ->
            {:ok, Map.merge(lease, %{touch_pending: true, prev_owner: prev})}

          _ ->
            {:ok, lease}
        end

      _ ->
        :error
    end
  end

  @doc """
  The lineage a node must claim when it takes over an EXISTING lock — a steal of a dead owner's, or
  a reclaim of its own stale one (expert review 2026-09-29 #3; decided 2026-09-29).

  `Fathom.Shard`'s open used `next_lineage(object_head)`, so an owner X that claimed L+1, shipped
  frames to its followers and crashed before flushing left the object at L — and its successor took
  L+1 as well, restarting the WAL ordinal under a lineage the followers already held from X. Two
  different histories with one label; `Promote.fresher?/2` and `FollowerLog.decide/2` cannot tell
  them apart.

  The previous holder's claim is bounded by what its lock says:

    * the lock names a `claim` c — that holder used exactly c, so go to `max(next_lineage, c + 1)`;
    * the lock names none — the holder took the fresh-create path, whose lineage is
      `next_lineage(object at its open)`, and nobody else could flush while it held the lock, so it
      used at most `next_lineage(object now)`; go one above that.

  The result is written into the new lock body, so the NEXT successor finds it — which is what makes
  two crashes in a row safe, where "+1 on steal" alone would collide again. `nil` when replication is
  off (nothing ranks on lineage), `:unknown` when the store cannot be read.
  """
  @spec takeover_claim(String.t(), pos_integer() | nil, :read | {:ok, term()} | {:error, term()}) ::
          pos_integer() | :unknown | nil
  def takeover_claim(shard_id, previous_claim, head \\ :read) do
    if Fathom.Shard.Replication.Fleet.replicating?() do
      case if(head == :read, do: object_head(shard_id), else: head) do
        {:ok, head} ->
          claim_above(next_lineage(head), previous_claim)

        {:error, _} ->
          :unknown
      end
    end
  end

  defp claim_above(base, previous) when is_integer(previous), do: max(base, previous + 1)
  defp claim_above(base, _none), do: base + 1

  @doc """
  `lease` with its takeover claim attached (`takeover_claim/2` + `with_claim/2`), or a fail-closed
  `{:error, {:transient_lookup, :lineage_unreadable}}` when the claim cannot be computed (expert
  review 2026-10-12 #21).

  An `:unknown` claim used to be attached and the lock written anyway. But the lock body cannot
  carry `:unknown`, so the write DROPPED the previous holder's recorded claim — the one number a
  later successor (or a later retry of ours) needed to go above it — and the coordinator then ran
  its whole life with no lineage, shipping as "unstated". Refusing BEFORE the lock write leaves the
  previous lock (and its claim) intact, so the caller's retry, once the store answers, computes the
  claim it should have. The same stance the steal path already takes on a heartbeat read blip.
  """
  #
  # `head` is the object head the caller already read for this takeover, or `:read` to read it here.
  # The S3 steal passes the HEAD its steal-touch also uses, so one request serves both (expert review
  # 2026-10-17 #14 step 1). It must be read in the same acquire, before the lock write — as the
  # `:read` here is.
  @spec with_takeover_claim(
          lease(),
          String.t(),
          pos_integer() | nil,
          :read | {:ok, term()} | {:error, term()}
        ) ::
          {:ok, lease()} | {:error, {:transient_lookup, :lineage_unreadable}}
  def with_takeover_claim(lease, shard_id, previous_claim, head \\ :read) do
    case takeover_claim(shard_id, previous_claim, head) do
      :unknown -> {:error, {:transient_lookup, :lineage_unreadable}}
      claim -> {:ok, with_claim(lease, claim)}
    end
  end

  # Attach a takeover claim to a lease about to be written. `nil` (replication off) leaves the lease
  # exactly as before, so the lock body is byte-identical on a non-replicating fleet.
  @doc false
  @spec with_claim(lease(), pos_integer() | :unknown | nil) :: lease()
  def with_claim(lease, nil), do: lease
  def with_claim(lease, claim), do: Map.put(lease, :claim, claim)

  @doc false
  @spec encode_heartbeat(heartbeat()) :: binary()
  def encode_heartbeat(%{owner: owner, expires_at_ms: exp}),
    do: Jason.encode!(%{"owner" => owner, "expires_at_ms" => exp})

  @doc false
  @spec decode_heartbeat(binary()) :: {:ok, heartbeat()} | :error
  def decode_heartbeat(body) do
    case Jason.decode(body) do
      {:ok, %{"owner" => owner, "expires_at_ms" => exp}}
      when is_binary(owner) and is_integer(exp) ->
        {:ok, %{owner: owner, expires_at_ms: exp}}

      _ ->
        :error
    end
  end

  @doc false
  @spec now_ms() :: integer()
  def now_ms, do: System.system_time(:millisecond)

  @default_lease_ttl_ms 30_000

  @doc """
  The lease/heartbeat TTL (`config :fathom, :shard_lease_ttl_ms`, default
  #{@default_lease_ttl_ms}ms). The one reader: the lease, steal margin, fork, restore and
  migration leases all take it from here so the default lives in one place.
  """
  @spec lease_ttl_ms() :: number()
  def lease_ttl_ms, do: Application.get_env(:fathom, :shard_lease_ttl_ms, @default_lease_ttl_ms)

  @default_steal_margin_ms 5_000

  @doc """
  How long past a heartbeat's expiry an owner must stay silent before a peer may
  steal its shards (`config :fathom, :steal_margin_ms`, default
  #{@default_steal_margin_ms}ms).

  The steal decision compares two nodes' wall clocks — the reader's `now` against the
  owner's heartbeat `expires_at_ms` — so this margin absorbs inter-node clock skew: a
  peer steals only once the heartbeat is expired by MORE than the margin, so a wrongful
  steal requires skew greater than the heartbeat's remaining life PLUS this margin. It
  must exceed the fleet's max inter-node clock skew — run NTP and monitor skew (a
  sustained `fathom.shard.lease.superseded` rate is the tripwire). Cost: a hard crash
  (an owner that dies without clearing its heartbeat) delays failover by up to this
  margin beyond the lease TTL; a clean shutdown clears the heartbeat and is unaffected.
  """
  @spec steal_margin_ms() :: non_neg_integer()
  def steal_margin_ms,
    do: Application.get_env(:fathom, :steal_margin_ms, @default_steal_margin_ms)

  @doc false
  # Lock-lifecycle trace (config `:acquire_trace`, env SHARD_ACQUIRE_TRACE; off by default). Logs which
  # acquire/release/open branch ran and the lock body it read or wrote, because a successful lock
  # write or delete otherwise logs nothing (jepsen 2026-11-14 hard-1: the acquire branch and the
  # lineage an open chose were unrecoverable from node logs).
  @spec trace_lock(String.t(), String.t(), map(), map() | (-> map())) :: :ok
  def trace_lock(shard_id, what, lock, extra) do
    require Logger

    if Application.get_env(:fathom, :acquire_trace, false) in [true, :debug] do
      fields =
        lock
        |> Map.take([
          :owner,
          :epoch,
          :claim,
          :prev_owner,
          :released_by,
          :took_from,
          :touch_pending,
          :dirty,
          :took_over
        ])
        |> Map.merge(if is_function(extra, 0), do: extra.(), else: extra)

      Logger.info("shard #{shard_id}: lock-trace #{what} #{inspect(fields)}")
    end

    :ok
  end

  @doc false
  # The VERBOSE tier of the lock-lifecycle trace: emitted at `:debug`, only when `:acquire_trace` is
  # `:debug` (env `SHARD_ACQUIRE_TRACE=debug`), and `Fathom.Application` then lowers THIS module's log
  # level to `:debug` (`Logger.put_module_level/2`, the calls below log from here) so the node does not
  # have to run every subsystem at debug. `extra` is a map or a 0-arity fun, evaluated only when the
  # line is emitted. What it adds over `trace_lock/4`: coordinator timeline (open begin/summary, flush
  # verdict, terminate) and the S3 side's acquire outcomes, liveness verdict inputs and the store's
  # answer to every lock write and delete (Jepsen 2026-11-14 hard-1 hunt).
  @spec trace_debug(String.t(), String.t(), map(), map() | (-> map())) :: :ok
  def trace_debug(shard_id, what, lock, extra) do
    require Logger

    if Application.get_env(:fathom, :acquire_trace, false) == :debug do
      fields =
        lock
        |> Map.take([
          :owner,
          :epoch,
          :claim,
          :prev_owner,
          :released_by,
          :touch_pending,
          :took_over
        ])
        |> Map.merge(if is_function(extra, 0), do: extra.(), else: extra)

      Logger.debug("shard #{shard_id}: lock-debug #{what} #{inspect(fields)}")
    end

    :ok
  end

  @doc """
  Write `body` to `path` atomically AND durably: write a sibling temp file, `fsync` it, `rename` it
  into place (atomic on POSIX within a filesystem — the temp sits in `path`'s dir), then `fsync` the
  directory. A crash or a concurrent reader (a warm-cache promotion mid-rewrite) therefore sees
  either the whole old file or the whole new one, never a torn/half-written object (findings
  #24/#28), and once this returns `:ok` the new name survives power loss. The temp is cleaned up on
  a write, fsync or rename error.
  """
  @spec atomic_write(Path.t(), iodata()) :: :ok | {:error, term()}
  def atomic_write(path, body), do: with_atomic_temp(path, &Fathom.FS.write(&1, body))

  @doc """
  Like `atomic_write/2` but copies `src`'s bytes into `dst` (temp + rename).

  `dir_sync: false` skips the final directory fsync, for an INSTALL of a copy into a local working
  path whose source object stays in the store (`Local.pull`, `pull_snapshot`): losing that rename to
  a power cut costs a re-pull, never data, and SQLite itself fsyncs the directory when the first
  write creates the `-wal` (os_unix.c: `UNIXFILE_DIRSYNC` on a newly created WAL, so it precedes the
  first acked commit). Every PUBLISH (the default) keeps it — see `with_atomic_temp/3`.
  """
  @spec atomic_copy(Path.t(), Path.t(), keyword()) :: :ok | {:error, term()}
  def atomic_copy(src, dst, opts \\ []) do
    with_atomic_temp(
      dst,
      fn tmp -> with :ok <- File.cp(src, tmp), do: Fathom.FS.note_written(tmp) end,
      Keyword.get(opts, :dir_sync, true)
    )
  end

  @doc """
  Create `path` holding `body`, or fail with `{:error, :eexist}` when it already exists — the
  EXCLUSIVE twin of `atomic_write/2`, for a file whose creation IS the race (`Storage.Local`'s lock:
  the equivalent of S3's `PUT If-None-Match: *`) and which must never be visible empty.

  The obvious `File.open(path, [:write, :exclusive])` + write is exclusive but publishes the NAME
  first: a BEAM kill between the open and the write leaves a zero-length file, which the lock reader
  calls `:corrupt_lock` and the tenant then fails closed until an operator repairs it (expert review
  2026-11-07 #83). And `atomic_write/2`'s temp + `rename` is atomic but not exclusive: it would
  clobber a concurrent winner instead of losing to it. So: write a temp, then `link(2)` it to the
  final name (`EEXIST` is the lost race, exactly as with `O_EXCL`) and drop the temp name. The name
  therefore only ever appears together with all of its bytes. Needs a filesystem with hard links
  (every one the Local backend is documented for); a link failure other than `:eexist` is returned
  as an error, never swallowed.

  NO FSYNC, deliberately, so this closes the PROCESS-crash window only. The power-loss half of #83
  (fsync the temp before the link, so a lost data write cannot leave the new name over zero bytes)
  was built and measured: on APFS it takes `create` from ~75 us to ~560 us (+ ~1 ms with the
  directory fsync), and the Local-double `cold_open_p50_us` is +39 % on it (1239 -> 1729 us, one
  run), over the bench gate. It is parked with those numbers in `docs/component-notes.md`.
  """
  @spec atomic_create(Path.t(), iodata()) :: :ok | {:error, :eexist | term()}
  def atomic_create(path, body) do
    ensure_dir(Path.dirname(path))
    tmp = "#{path}.tmp.#{System.unique_integer([:positive])}"

    result =
      with :ok <- Fathom.FS.write(tmp, body), do: Fathom.FS.link(tmp, path)

    # Success or not, the temp name has served its purpose. A failed rm leaves a stale `.tmp.`
    # sibling the temp reaper takes, never a wrong lock.
    _ = Fathom.FS.rm(tmp)
    result
  end

  # Materialize into a sibling temp, then atomically rename into `dst`; drop the temp on error.
  #
  # The temp is fsynced BEFORE the rename (expert review #17): rename-without-data-fsync
  # is atomic against process crash but not power loss — after a power cut the name can
  # exist with zero-length/partial content (guaranteed on XFS, heuristic on ext4). A torn
  # local file would then be adopted as authoritative on reboot (`warm?` ⇒ dirty) and
  # flushed over the good stored object with a valid If-Match — the corruption becomes
  # the durable truth. With the data fsynced first, a power cut yields whole-old (rename
  # not yet persisted) or whole-new, never torn.
  #
  # The DIRECTORY is fsynced AFTER the rename when `dir_sync?` (expert review 2026-11-07 #27). This
  # comment used to say a directory fsync was impossible on the BEAM (`:file.open` on a dir is
  # eisdir) and that "losing the rename only re-exposes the old object, which is safe". Both
  # halves were wrong: `Fathom.FS.sync_dir/1` opens a directory with the `:directory` mode, and a
  # lost rename is NOT safe on a PUBLISH — `Local.flush` returns `:ok` after this, the coordinator
  # then unlinks the only other copy and releases the lease, and a power cut inside the
  # journal-commit window reverts the rename: the previous object returns, the local copy is gone,
  # and everything since the previous flush was reported durable and is lost. Fault-injected by
  # `Fathom.Test.CrashFS`.
  #
  # It is NOT done for an INSTALL (`dir_sync?` false: `Local.pull`, see `atomic_copy/3`, and
  # `promote_temp/2`). The review asked for it there too; that was measured and is not needed. Cost:
  # +550 us per atomic write on APFS (a dir fsync after a rename costs about as much as the file
  # fsync before it) and the gated `cold_open_p50_us` +40 % (1239 -> 1729 us) with it on the pull
  # and the lock create. Need: none for acked data — the installed file only matters once a write
  # is acked, SQLite fsyncs the directory when that first write creates the `-wal`, and the source
  # object is untouched, so a lost install is a re-pull. The obvious-looking "fsync the directory
  # everywhere" is therefore wrong on the cold-open path; do not re-add it there without a bench.
  defp with_atomic_temp(dst, produce, dir_sync? \\ true) do
    dir = Path.dirname(dst)
    ensure_dir(dir)
    tmp = "#{dst}.tmp.#{System.unique_integer([:positive])}"

    with :ok <- produce.(tmp),
         :ok <- Fathom.FS.sync_file(tmp),
         :ok <- Fathom.FS.rename(tmp, dst),
         :ok <- if(dir_sync?, do: Fathom.FS.sync_dir(dir), else: :ok) do
      :ok
    else
      {:error, _} = err ->
        Fathom.FS.rm(tmp)
        err
    end
  end

  @doc """
  `File.mkdir_p!/1`, but only when the directory is missing (expert review 2026-10-01 perf #11).

  On an existing directory `mkdir_p!` still walks and stats every path component: measured
  98.9 / 100.0 / 105.1 µs against 14.5 µs for `File.dir?/1` (expert review 2026-08-26 #10, which
  fixed `Connection.open/2` only). A cold open hit it two or three more times — the coordinator's
  data dir, the pull's temp dir, the promote — always on a directory that already exists.
  """
  @spec ensure_dir(Path.t()) :: :ok
  def ensure_dir(dir) do
    unless Fathom.FS.dir?(dir) do
      created = missing_levels(dir, [])
      File.mkdir_p!(dir)

      # A directory's own entry is a journaled change in ITS parent: without this, a file fsynced
      # (and dir-fsynced) inside a freshly created `tombstones/` can vanish with the directory
      # (expert review 2026-11-07 #27). Only on the creation path, so the steady state stays the one
      # `dir?` stat. Best-effort: a failure here resurfaces as the failed `sync_dir/1` of the write
      # that follows, which is on the same filesystem.
      for d <- created, do: Fathom.FS.sync_dir(Path.dirname(d))
    end

    :ok
  end

  # The directories `mkdir_p` is about to create, outermost first.
  defp missing_levels(dir, acc) do
    parent = Path.dirname(dir)
    if parent == dir or Fathom.FS.dir?(dir), do: acc, else: missing_levels(parent, [dir | acc])
  end

  @doc """
  Fsync + atomically rename an already-materialized temp into `dst` — the promotion
  half of `atomic_write/2` for callers that STREAM their bytes into the temp
  themselves (the S3 backend's downloads, expert review #20) instead of buffering a
  whole object in memory. Same crash-consistency contract (expert review #17).

  The fsync sits on the S3 cold-open critical path and cannot be deferred: the base must be
  durable before the first WAL commit lands on it. Measured 2026-10-05 (expert review 2026-10-01
  perf #36), `:file.sync` of a freshly written file: macOS APFS 0.36 ms (1 MB) / 0.49 ms (5 MB);
  Linux in the colima VM 0.42 / 1.28 ms — about 1–5% of a 26–133 ms S3 cold open, under the
  finding's 10% bar, so it was left in place. Unmeasured: a throughput-capped network volume
  (EBS gp3), where a large pull's fsync scales with the bytes still unwritten.

  NO DIRECTORY FSYNC here (expert review 2026-11-07 #27 recommended one): this is an install, the
  pulled object stays in the store, and SQLite fsyncs the directory when the first write creates the
  `-wal`, before any commit can be acked. Rationale and numbers in `with_atomic_temp/3`.
  """
  @spec promote_temp(Path.t(), Path.t()) :: :ok | {:error, term()}
  def promote_temp(tmp, dst) do
    ensure_dir(Path.dirname(dst))
    # The caller streamed these bytes in without fsync; tell the fault hook (a no-op in prod).
    Fathom.FS.note_written(tmp)

    with :ok <- Fathom.FS.sync_file(tmp),
         :ok <- Fathom.FS.rename(tmp, dst) do
      :ok
    else
      {:error, _} = err ->
        Fathom.FS.rm(tmp)
        err
    end
  end

  # (Comment on why ETS: see `quiescence_state/1`.) Defined before its first use.
  @quiescence_table __MODULE__.Quiescence

  @doc """
  Record that `owner` — a previous incarnation of THIS node — was verified dead and
  its heartbeat cleared (expert review round-2 #34; the proof-of-death rules are
  #16's, in `Fathom.Shard.Heartbeat`). `incarnation_dead?/1` lets the backends'
  `owner_live?` treat that exact owner's locks as stealable immediately instead of
  waiting out the lock-TTL fallback (~TTL+margin of unavailability per
  recently-held shard on every fast restart — the fallback exists for foreign
  owners whose liveness we can't know, which a proven-dead predecessor is not).
  """
  @spec mark_incarnation_dead(String.t()) :: :ok
  def mark_incarnation_dead(owner) do
    # A SET of every proven-dead incarnation, not a single overwriting slot (expert review
    # 2026-07-14 #19): a node that restarts several times fast (incarnations X→Y→Z) proves each
    # predecessor dead in turn, but a lone slot remembered only the LATEST — locks still held by
    # the earlier, equally-dead incarnations then fell back to the slow lock-TTL liveness path
    # (up to TTL+margin of extra unavailability per recently-held shard on every fast restart),
    # the exact cost this fast-path exists to erase. The set is tiny (a handful of recent
    # incarnations of THIS node) so it stays bounded and simple. persistent_term writes trigger
    # a global GC, so write ONLY on a genuinely new discovery (membership-check first).
    #
    # MARKS EXPIRE (expert review 2026-10-15 #28). The set used to grow for the life of the node, and
    # the `:quiescent` verdict beside it was sticky forever, so a predecessor that came BACK (a
    # paused VM resumed, a zombie whose Heartbeat process is dead but which renews locks per shard)
    # stayed fast-stealable indefinitely. Each entry is `owner => monotonic mark time` and is only
    # honoured for `dead_mark_ttl_ms/0` — the lock-TTL fallback window the fast path exists to skip.
    # Past it nothing is lost: any lock the dead predecessor held has expired by its own TTL and the
    # ordinary fallback steals it. A fresh mark also discards the owner's old quiescence verdict, so
    # a re-proven death is re-probed rather than inheriting a stale `:quiescent`/`:renewing`.
    now = System.monotonic_time(:millisecond)
    marks = dead_marks()

    unless dead_mark_live?(Map.get(marks, owner), now, dead_mark_ttl_ms()) do
      live = Map.filter(marks, fn {_o, at} -> dead_mark_live?(at, now, dead_mark_ttl_ms()) end)
      :persistent_term.put({__MODULE__, :dead_incarnations}, Map.put(live, owner, now))
      forget_quiescence(owner)
    end

    :ok
  end

  @doc false
  # Pure, for the boundary test: a mark made at `at` is honoured while younger than `ttl`.
  @spec dead_mark_live?(integer() | nil, integer(), non_neg_integer()) :: boolean()
  def dead_mark_live?(nil, _now, _ttl), do: false
  def dead_mark_live?(at, now, ttl), do: now - at < ttl

  # `ttl + steal_margin`: the longest the lock-TTL fallback could have made the restarted node
  # wait, i.e. everything the fast path can save. Overridable for tests.
  defp dead_mark_ttl_ms do
    ttl = lease_ttl_ms()
    Application.get_env(:fathom, :lease_dead_mark_ttl_ms, ttl + steal_margin_ms())
  end

  defp dead_marks, do: :persistent_term.get({__MODULE__, :dead_incarnations}, %{})

  defp forget_quiescence(owner) do
    :ets.delete(@quiescence_table, owner)
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc "Whether `owner` is a previous incarnation `mark_incarnation_dead/1` proved dead. Exact string match, so migrator/foreign owners can never match."
  @spec incarnation_dead?(String.t()) :: boolean()
  def incarnation_dead?(owner),
    do:
      dead_mark_live?(
        Map.get(dead_marks(), owner),
        System.monotonic_time(:millisecond),
        dead_mark_ttl_ms()
      )

  # A heartbeat proof is NOT a proof that the process stopped (expert review 2026-08-20 #10).
  #
  # `mark_incarnation_dead/1` records that a predecessor's HEARTBEAT OBJECT stopped being renewed.
  # A node whose `Heartbeat` GenServer died but which keeps SERVING produces exactly that reading —
  # and it is precisely the case finding #11's `:not_found` branch exists to protect, because such a
  # node degrades to the legacy per-shard renew fence and goes on renewing every lock it holds while
  # its heartbeat sits frozen. Taking the fast path against it is a double-serve window.
  #
  # THE FINDING'S OWN FIX IS WRONG AND IS NOT IMPLEMENTED. It proposed gating on
  # `lock_expires_at_ms <= now`. `judge_previous/1` marks a predecessor dead the moment its
  # HEARTBEAT is stale past `steal_margin_ms` — and at that instant a genuinely crashed
  # predecessor's LOCKS are still in the FUTURE, because they were renewed shortly before the
  # crash. That condition is therefore false in exactly the case round-2 #34 optimizes, so it would
  # silently revert #34 and reintroduce a per-shard stall on every fast restart.
  #
  # The correct discriminator is "are the locks still being RENEWED", which is what actually
  # separates a frozen predecessor from a live legacy one. This is the same two-read protocol
  # `judge_previous/1` already applies to heartbeats, and `heartbeat.ex` calls that the protocol
  # that prevents fleet-wide split-brain.
  #
  # ONCE PER INCARNATION, NOT PER SHARD. The question is about the PROCESS — a renewal timer
  # renews all of its locks or none — and per-shard would cost a full probe window per shard at
  # restart, undoing #34's win on the very path it exists for. So the first shard to be asked twice,
  # far enough apart, settles it for every lock that incarnation holds.
  #
  # SAMPLED OPPORTUNISTICALLY, never blocking. The first call records the lock it was asked about
  # and answers "not proven" (so the caller falls back to the lock TTL — the safe pre-#34
  # behaviour). A later call about the SAME shard, past the probe window, compares: an unchanged
  # expiry means nobody is renewing. Nothing sleeps, nothing is scheduled, and a shard that is never
  # asked twice simply never gets the fast path.
  #
  # The probe window is derived from OUR OWN lease TTL, and that is sound here in a way it would not
  # be generally: this applies only to a previous incarnation of THIS node, so its renewal cadence
  # is our configuration. `renew_lease` runs every `ttl/3`, plus the steal margin for clock skew.
  @doc false
  @spec fast_steal_ok?(String.t(), String.t(), integer(), integer()) :: boolean()
  def fast_steal_ok?(owner, shard_id, lock_expires_at_ms, now_ms) do
    incarnation_dead?(owner) and quiescent?(owner, shard_id, lock_expires_at_ms, now_ms)
  end

  # The pure half, so the state machine can be tested without a store or a clock.
  #
  # Returns `{verdict, next_state}` where `verdict` is whether the fast path may be taken and
  # `next_state` is what to remember (`:keep` = unchanged).
  @doc false
  @spec judge_quiescence(term(), String.t(), integer(), integer(), pos_integer()) ::
          {boolean(), term()}
  def judge_quiescence(state, shard_id, expiry, now_ms, probe_ms)

  def judge_quiescence(:quiescent, _shard_id, _expiry, _now, _probe), do: {true, :keep}

  # Settled the other way. Sticky: a predecessor observed renewing is a LIVE process, and nothing
  # short of a fresh death proof should make it stealable again — `mark_incarnation_dead/1` writing
  # a new owner string is that fresh proof, and it gets its own entry.
  def judge_quiescence(:renewing, _shard_id, _expiry, _now, _probe), do: {false, :keep}

  def judge_quiescence(nil, shard_id, expiry, now, _probe),
    do: {false, {:sample, shard_id, expiry, now}}

  def judge_quiescence({:sample, shard_id, expiry, at}, shard_id, expiry, now, probe)
      when now - at >= probe do
    {true, :quiescent}
  end

  # Same shard, same window, but the expiry MOVED: something renewed it. That is a live process.
  def judge_quiescence({:sample, shard_id, was, _at}, shard_id, expiry, _now, _probe)
      when was != expiry do
    {false, :renewing}
  end

  # Same shard, unchanged, but not enough time has passed for silence to mean anything yet.
  def judge_quiescence({:sample, shard_id, _e, _at}, shard_id, _expiry, _now, _probe),
    do: {false, :keep}

  # A DIFFERENT shard. Its expiry says nothing about the sampled one, and replacing the sample
  # would restart the clock forever on a node opening many shards — the sample must be allowed to
  # age. Leave it alone.
  def judge_quiescence({:sample, _other, _e, _at}, _shard_id, _expiry, _now, _probe),
    do: {false, :keep}

  defp quiescent?(owner, shard_id, expiry, now_ms) do
    {verdict, next} =
      judge_quiescence(quiescence_state(owner), shard_id, expiry, now_ms, probe_window_ms())

    unless next == :keep, do: put_quiescence(owner, next)
    verdict
  end

  # ETS, not `:persistent_term`: this is written on a sampling path rather than once at boot, and a
  # persistent-term write schedules a literal-area cleanup that scans every process on the node —
  # the cost expert review #36 removed from the shipper budget for the same reason.

  # Lookup-only: a missing table reads as "no sample", which can only delay the fast path, never
  # take it early. The table is created once at boot by `init_quiescence_table/0`, under a
  # long-lived owner. It used to be created lazily by whichever coordinator asked first, so the
  # table died with that coordinator on a crash-restart and no sample ever aged to `:quiescent`
  # (expert review 2026-10-12 #17).
  defp quiescence_state(owner) do
    case :ets.lookup(@quiescence_table, owner) do
      [{^owner, state}] -> state
      _ -> nil
    end
  rescue
    ArgumentError -> nil
  end

  defp put_quiescence(owner, state) do
    :ets.insert(@quiescence_table, {owner, state})
    :ok
  rescue
    ArgumentError -> :ok
  end

  # Owned by the caller of this function, so it must be a long-lived process (the boot owner,
  # `Fathom.Shard.Storage.HeartbeatCache`). Idempotent: a second call finds the table and returns.
  @doc false
  @spec init_quiescence_table() :: :ok
  def init_quiescence_table do
    :ets.new(@quiescence_table, [:named_table, :public, :set, read_concurrency: true])
    :ok
  rescue
    ArgumentError -> :ok
  end

  # Test seam: only tests call this.
  @doc false
  @spec reset_quiescence() :: :ok
  def reset_quiescence do
    :ets.delete_all_objects(@quiescence_table)
    :ok
  rescue
    ArgumentError -> :ok
  end

  # CLOCK-FREE STEAL WATCH (Jepsen finding 3, 2026-10-24).
  #
  # The store-clock steal rule compares S3's `Date` against an expiry the OWNER stamped from its own
  # wall clock, so it is only as safe as the two clocks agree: a 35 s VM clock step made every live
  # owner look dead at once and two nodes acked writes for one shard. This rule uses no clock that
  # another machine wrote. A stealer may take a foreign hold only after it has itself seen the
  # owner's lock and heartbeat UNCHANGED for `steal_watch_window_ms/0` on its own monotonic clock.
  #
  # Why that is enough: an owner stamps a renewal from a cycle that STARTED before the PUT, and its
  # own deadline is `cycle start + ttl` on its monotonic clock. The stealer can first see a renewal
  # only after the PUT landed, so `first seen >= cycle start`, and it steals no earlier than
  # `first seen + ttl + margin` - later in real time than the store-clock rule allows with PERFECT
  # clocks. A live owner renews every `ttl / 3`, which changes the heartbeat and restarts the watch,
  # so a live owner never completes one whatever any clock says.
  #
  # It is an AND with the store-clock rule, never a replacement: an owner whose clock runs AHEAD
  # still gets the later of the two.
  #
  # Cost: a takeover now waits ttl + margin from its FIRST look at the hold, not from the owner's
  # last renewal, so crash failover is up to about one TTL slower.
  @steal_watch_table __MODULE__.StealWatch
  # Past this many entries, entries older than two windows are pruned. Dropping an entry only
  # restarts a watch (a later steal), never an earlier one.
  @steal_watch_prune_at 50_000

  @doc """
  How long a stealer must see a foreign hold unchanged on its own monotonic clock before it may
  steal it: `:steal_watch_ms` when set, else `shard_lease_ttl_ms + steal_margin_ms`. 0 turns the
  watch off (the test suite's default, so the existing steal tests keep their timing; the watch has
  its own tests).
  """
  # `number()`: the TTL comes from untyped app env, so a float is what dialyzer can't rule out.
  @spec steal_watch_window_ms() :: number()
  def steal_watch_window_ms do
    case Application.get_env(:fathom, :steal_watch_ms) do
      ms when is_integer(ms) and ms >= 0 ->
        ms

      _ ->
        lease_ttl_ms() + steal_margin_ms()
    end
  end

  @doc """
  Record an observation of `shard_id`'s foreign hold, identified by `fingerprint` (everything the
  owner rewrites when it renews), and return the monotonic ms left before the watch completes.
  `<= 0` means the hold has been seen unchanged for the whole window.

  A missing table reads as "first seen now" every call, so the watch never completes: fail closed.
  """
  @spec steal_watch_remaining_ms(String.t(), term()) :: number()
  def steal_watch_remaining_ms(shard_id, fingerprint) do
    case steal_watch_window_ms() do
      0 ->
        0

      window ->
        now = System.monotonic_time(:millisecond)
        {since, changed?} = watch_since(steal_watch_entry(shard_id), fingerprint, now)
        if changed?, do: put_steal_watch(shard_id, fingerprint, now, window)
        since + window - now
    end
  end

  @doc false
  # Pure: when the current unchanged run of `fingerprint` started, and whether that is new. Any
  # change, including back to an older value, restarts the run.
  @spec watch_since({term(), integer()} | nil, term(), integer()) :: {integer(), boolean()}
  def watch_since({fingerprint, since}, fingerprint, _now), do: {since, false}
  def watch_since(_entry, _fingerprint, now), do: {now, true}

  defp steal_watch_entry(shard_id) do
    case :ets.lookup(@steal_watch_table, shard_id) do
      [{^shard_id, fingerprint, since}] -> {fingerprint, since}
      _ -> nil
    end
  rescue
    ArgumentError -> nil
  end

  defp put_steal_watch(shard_id, fingerprint, now, window) do
    if :ets.info(@steal_watch_table, :size) >= @steal_watch_prune_at do
      :ets.select_delete(@steal_watch_table, [
        {{:_, :_, :"$1"}, [{:<, :"$1", now - 2 * window}], [true]}
      ])
    end

    :ets.insert(@steal_watch_table, {shard_id, fingerprint, now})
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc """
  Re-keys `shard_id`'s steal watch from the lock fingerprint `from_lock_fp` to `to_lock_fp` WITHOUT
  restarting its clock (expert review 2026-11-07 #60). The one caller is a failed steal's rollback:
  it rewrites the dead owner's lock (new epoch, new etag), which changes the fingerprint
  `steal_watch_remaining_ms/2` keys on, and `watch_since/3` restarts the run on ANY change — so the
  retry that the rollback exists to enable waited a further full `ttl + steal_margin` (35 s in
  prod) for a hold this node had ALREADY watched sit unchanged for the whole window.

  Sound because the watch's claim is about the DEAD OWNER's hold, and the lock change here was OUR
  write, not a renewal: a live owner cannot renew the lock (our steal moved it, and the rollback is
  conditional on it still being ours), and a renewing heartbeat changes the heartbeat half of the
  fingerprint, which is left exactly as it was and so still restarts the watch. Only an entry that
  matches `{other, from_lock_fp, _}` is carried; anything else (the entry was overwritten, the watch
  is off) is left alone, which can only make the next steal later, never earlier.
  """
  @spec carry_steal_watch(String.t(), String.t(), term(), term()) :: :ok
  def carry_steal_watch(shard_id, other, from_lock_fp, to_lock_fp) do
    case steal_watch_entry(shard_id) do
      {{^other, ^from_lock_fp, hb_fp}, since} ->
        :ets.insert(@steal_watch_table, {shard_id, {other, to_lock_fp, hb_fp}, since})
        :ok

      _ ->
        :ok
    end
  rescue
    ArgumentError -> :ok
  end

  # Created at boot under the same long-lived owner as the quiescence table.
  @doc false
  @spec init_steal_watch_table() :: :ok
  def init_steal_watch_table do
    :ets.new(@steal_watch_table, [:named_table, :public, :set, read_concurrency: true])
    :ok
  rescue
    ArgumentError -> :ok
  end

  # Test seam: only tests call this.
  @doc false
  @spec reset_steal_watch() :: :ok
  def reset_steal_watch do
    :ets.delete_all_objects(@steal_watch_table)
    :ok
  rescue
    ArgumentError -> :ok
  end

  # How long silence has to last before it means nobody is renewing.
  #
  # `renew_lease` runs every `ttl/3`, so anything shorter can catch a live renewer BETWEEN
  # renewals and call it dead. `ttl/2` gives 50% slack over that cadence while staying well under
  # the `ttl + margin` fallback it replaces — which is the whole point, since a probe window at or
  # above the fallback would make the fast path worthless.
  #
  # NO `steal_margin_ms` TERM, deliberately. That margin exists for inter-node CLOCK SKEW, and no
  # clock comparison happens here: both observations are ours, of the same stored `expires_at_ms`
  # field, and the only thing our clock measures is the gap between our own two reads. Adding it
  # would be cargo-culting the neighbouring code and would halve the remaining win.
  defp probe_window_ms do
    ttl = lease_ttl_ms()
    Application.get_env(:fathom, :lease_quiescence_probe_ms, max(div(ttl, 2), 1))
  end

  @doc false
  @spec dead_incarnations() :: MapSet.t(String.t())
  def dead_incarnations do
    now = System.monotonic_time(:millisecond)
    ttl = dead_mark_ttl_ms()

    for {owner, at} <- dead_marks(), dead_mark_live?(at, now, ttl), into: MapSet.new(), do: owner
  end

  # THE OTHER HALF OF `reset_quiescence/0`, and its absence was a test-isolation hole.
  #
  # `fast_steal_ok?/4` reads TWO globals: the quiescence ETS table, which had a reset, and this
  # `:persistent_term` set, which did not. So a test that called `mark_incarnation_dead/1` left that
  # owner marked dead for every test that ran after it, in the same BEAM, for the rest of the suite —
  # and `mark_incarnation_dead/1` only ever ADDS, so the set could not shrink back on its own.
  #
  # That makes a liveness rule depend on TEST ORDER, which is the one thing a randomly-seeded suite
  # guarantees will vary. `two_stealer_test.exs` had already written the hazard down in a comment
  # ("a process-global :persistent_term that is NEVER cleared between tests and only grows") while
  # investigating a failure it could not attribute; it survives today only because the owner strings
  # in flight happen not to collide, which is luck rather than isolation.
  #
  # Test-only, hence `@doc false`: production WANTS this set to persist for the life of the node —
  # it is how a fast-restarting node remembers that each of its own dead predecessors is stealable
  # without waiting out the lock TTL.
  # Test seam: only tests call this.
  @doc false
  @spec reset_incarnation_deaths() :: :ok
  def reset_incarnation_deaths do
    :persistent_term.erase({__MODULE__, :dead_incarnations})
    :ok
  end

  @doc """
  Remove orphaned sibling temps of `base` older than `older_than_ms` (expert review
  round-2 #27): externally-killed downloads/snapshots (`Task.shutdown` brutal_kill,
  pull timeouts, the follower's `:kill_task`) strand uniquely-named `.dl.*` /
  `.snap.*` / `.tmp.*` / `.pull*` temps that no fixed-suffix sweeper ever matched —
  an unbounded disk leak that eats the warm-standby density budget. The age gate
  keeps any live sibling work (a concurrent pull's fresh temp) safe. `base` may
  contain wildcards itself (the follower reaps `<cache_dir>/*`). Returns the number
  reaped.
  """
  @spec reap_stale_temps(Path.t(), non_neg_integer()) :: non_neg_integer()
  def reap_stale_temps(base, older_than_ms) do
    cutoff = System.system_time(:second) - div(older_than_ms, 1000)

    # `z` is the compressed-upload temp (`Codec.compress_to_temp/1` writes
    # `<local_path>.z.<n>`) — expert review 2026-08-01 #45. Its own `after File.rm` covers an
    # exception but not an external kill, and the flush task IS killed externally on the
    # terminate path. For a periodic flush `local_path` is `<path>.snap.<n>`, so the temp was
    # already caught by the `snap` glob; for `upload_for_drop/1` it is the LIVE db path, so the
    # temp is `<path>.z.<n>` and matched nothing here — one shard-sized orphan per killed
    # drop-flush, forever.
    # `promote` is the replica-promotion staging temp (`<path>.promote.<n>`, written by both
    # `Fathom.Shard`'s promote-on-open and `Replication.Promote.stage/3`) — expert review
    # 2026-08-24 #27, the identical omission to `z` above and for the identical reason. Each site
    # has an `after` block that removes it, which covers an exception; but `promote_replica/7` runs
    # INLINE in the coordinator's `handle_continue(:open, …)`, and that process is brutally killed
    # on `:shard_shutdown_ms` expiry, on `DynamicSupervisor.terminate_child` from `Shards.stop/1`,
    # and on node death. One full shard-sized orphan (plus its `-wal`/`-shm`) per killed promotion,
    # on a volume nothing ever swept — it eats the density budget and, via
    # `Fathom.Admin.Measurements.disk/0`, the free-space floor A2 follower seeding backs off against.
    for tmp <- Path.wildcard(base <> ".{dl,snap,tmp,pull,z,promote,prepromote}*"),
        stale_file?(tmp, cutoff),
        reduce: 0 do
      acc ->
        case Fathom.FS.rm(tmp) do
          :ok -> acc + 1
          _ -> acc
        end
    end
  end

  # The uniquely-suffixed orphan-temp families `reap_stale_temps/2` globs for. One enumerator so the
  # reaper's single directory listing (`temp_orphan?/1`) cannot drift from the glob above.
  @temp_orphan_markers [".dl", ".snap", ".tmp", ".pull", ".z", ".promote", ".prepromote"]

  @doc false
  # The same predicate as `<dir>/*.{dl,snap,tmp,pull,z,promote,prepromote}*` over a bare file NAME:
  # `Path.wildcard` never matches a dotfile, and the marker may sit anywhere after the first
  # character (expert review 2026-10-10 #P6).
  @spec temp_orphan?(String.t()) :: boolean()
  def temp_orphan?("." <> _), do: false
  def temp_orphan?(name), do: :binary.match(name, temp_orphan_pattern()) != :nomatch

  # The compiled form of `@temp_orphan_markers`, built once and kept in `:persistent_term`
  # (a compiled pattern cannot be a module attribute). `String.contains?/2` with a list compiles
  # the pattern on every call: the TempReaper sweep paid ~4 µs per name, 361 ms per 90k names,
  # against ~0.03 µs per name with the stored pattern (expert review 2026-10-19 #28).
  @temp_orphan_pattern_key {__MODULE__, :temp_orphan_pattern}
  @spec temp_orphan_pattern() :: :binary.cp()
  defp temp_orphan_pattern do
    case :persistent_term.get(@temp_orphan_pattern_key, nil) do
      nil ->
        pattern = :binary.compile_pattern(@temp_orphan_markers)
        :persistent_term.put(@temp_orphan_pattern_key, pattern)
        pattern

      pattern ->
        pattern
    end
  end

  @doc """
  Reap a KNOWN, fixed set of sibling temp `paths` older than `older_than_ms` by a
  direct `File.stat`/`File.rm` on each — **no directory scan**. The O(1) counterpart
  to `reap_stale_temps/2` for the DETERMINISTIC temp names (the coordinator's `.pull`
  family) a cold open must clear off its hot path (expert review 2026-07-14 #2).

  `reap_stale_temps/2`'s `Path.wildcard` cannot prefix-optimize a pattern whose
  filename component holds a `*`, so it full-`readdir`s the (fleet-sized) shard data
  dir on EVERY open — tens-to-hundreds of ms at 30k–105k shards. The uniquely-suffixed
  orphans (`.dl.*` / `.snap.*` / `.tmp.*`) still need that scan, but it now runs
  amortized in `Fathom.Shard.TempReaper`, not per open. Same age-gate semantics: a path
  younger than the cutoff (possibly a live sibling's fresh temp) is left alone. Returns
  the number reaped.
  """
  @spec reap_named_temps([Path.t()], non_neg_integer()) :: non_neg_integer()
  def reap_named_temps(paths, older_than_ms) do
    cutoff = System.system_time(:second) - div(older_than_ms, 1000)

    Enum.reduce(paths, 0, fn path, acc ->
      with true <- stale_file?(path, cutoff),
           :ok <- Fathom.FS.rm(path) do
        acc + 1
      else
        _ -> acc
      end
    end)
  end

  defp stale_file?(path, cutoff) do
    case Fathom.FS.stat(path, time: :posix) do
      {:ok, %File.Stat{mtime: mtime}} -> mtime < cutoff
      _ -> false
    end
  end

  defp backend, do: Application.get_env(:fathom, :shard_storage, Fathom.Shard.Storage.Local)
end
