defmodule Fathom.Shard.Replication.Promote do
  @moduledoc """
  Turning a follower's replica into this node's primary — Phase 2 A2.
  See `docs/a2-quorum-replication.md`.

  This is where A2's whole reason for existing is collected. Every other piece moves bytes; this
  one is the piece that makes those bytes worth having, because a replica holds writes the S3
  object does not, and until they can be served they are just a copy nobody reads.

  ## Who calls what

  Production reaches promotion through `Fathom.Shard.PromoteOnOpen`, from the coordinator's cold open
  after a takeover. It uses three entry points of this module:

    * `fresher?/2` — the pure decision: is the replica strictly ahead of the stored object.
      `Recovery.choose/3` ranks peer offers with the same function.
    * `stage/4` — fences the replica, copies its `.db` and `-wal` as one consistent pair, then
      checkpoints and verifies the copy. The lease is taken by the caller, not here.
    * `frames_match/5` — the frame cross-check `stage/4` runs against the extent the follower claims.

  `promote/2` is the older one-call path that does ALL of it itself (takes the lease, stages, installs,
  publishes). Nothing in `lib`, `deploy`, `scripts` or the mix tasks calls it today; only its own
  tests do. It is kept pending a decision to wire it to an operator command or delete it
  (expert review 2026-12-07 #20).

  Fathom's other failover path is unchanged: the LB remaps the subdomain and a survivor cold-opens the
  shard from S3, stealing the lease. That recovers to the last flush, which is the ~300 s RPO A2 exists
  to close, and it is what happens whenever `fresher?/2` answers false.

  ## Why a replica needs a different provenance story

  `warm_or_cold_pull/2` validates a local copy by proving it **equals** the stored object
  (`If-None-Match` → 304). A replica is deliberately **fresher** than S3, so it fails that test by
  construction; `PromoteOnOpen` installs it under a fresh provenance instead (below).

  ## Two fences: the lease, and the replica's own

  Promotion happens under the shard's lease, which bumps the epoch. From that moment the old
  primary's pushes carry a **lower** epoch and every follower refuses them with `:stale_epoch` — a
  branch `FollowerLog.decide/2` already implements and already tests. No new stop-the-old-writer
  mechanism is invented for the lease, and none should be: it is the fencing token fathom already
  trusts everywhere else. If the lease cannot be taken because a live node holds it, promotion
  **refuses**. Two primaries for one shard is the one outcome worse than a stale one.

  `stage/4` adds a second, LOCAL fence on the replica itself (`Follower.fence_for_promotion/3`): the
  replica is marked torn and its lineage is raised to the new owner's, so a deposed owner's push can
  not land under the copy that is being published. A caller whose publish then fails lifts it with
  `Follower.unfence/3`, which restores the PRIOR row (`PromoteOnOpen.publish_or_unfence/4`, expert
  review 2026-11-07 #3); a failure of `stage/4`'s own verify step keeps it on purpose.

  ## Why the WAL is checkpointed on the way in

  Gate 1 measured that a follower's first clean open-and-close **checkpoints**: the `.db` grows and
  the `-wal` is deleted. For a follower that is corruption — its byte offsets stop matching the
  primary's — which is why `Follower` never opens the database. For a *promotion* it is exactly
  what we want, so it is done explicitly rather than left to happen as a side effect of closing the
  connection. After it, the `.db` is a complete standalone database and the byte-offset
  relationship with the old primary is over, which is correct: there is no old primary any more.

  ## Fresh provenance, not a borrowed etag

  The replica is **ahead** of the stored object, so it cannot be installed under the pulled object's
  provenance, and it must not be left unpublished either: skipping the upload would leave the durable
  object older than the data being served, which is the same RPO hole A2 set out to close.

  `PromoteOnOpen.publish_promoted/6` is the production publish. It moves the pulled `.db` aside to
  `<path>.prepromote`, PUTs the promoted bytes with `Storage.flush/5` (fenced on the etag of the object
  the open pulled, and stamping the new position and lineage), and puts the aside copy back if the PUT
  fails. `promote/2` publishes its own way, fenced on the etag it reads back from the store
  (`current_object_etag`).
  """

  require Logger

  alias Fathom.Shard
  alias Fathom.Shard.Connection
  alias Fathom.Shard.Replication.Follower
  alias Fathom.Shard.Replication.Wal
  alias Fathom.Shard.Storage

  @lease_ttl_ms 30_000

  # A WAL frame header: pgno, nTruncate, two salts, two checksums (see `Wal`).
  @frame_header_bytes 24

  @typedoc "What a successful promotion did, for the operator and the tests."
  @type result :: %{
          shard_id: String.t(),
          epoch: non_neg_integer(),
          etag: String.t() | nil,
          bytes: non_neg_integer()
        }

  @doc """
  Is this node's replica strictly ahead of what the stored object contains?

  **Pure**, like `FollowerLog.decide/2` and `Quorum.settle/1`, and for the same reason: this is the
  decision that picks one of two lineages of a tenant's database and discards the other. Getting it
  wrong in one direction costs a failover's worth of RPO; in the other it silently drops
  acknowledged writes. It needs to be reachable from a plain unit test, not only from a failover.

  Both arguments are `nil`-tolerant and every uncertain case answers `false`:

    * no replica — nothing to promote;
    * **no stamp** — the object predates position stamping, or was written by a caller that passed
      none. Unknown is not "empty": an unstamped object is never overridable, which is what makes
      this feature inert (rather than dangerous) until a shard's next flush.

  The comparison is lexicographic on `{epoch, wal_gen, offset}` — see `t:Storage.position/0` for
  why that is a total order on how far along a copy is. `>` and not `>=`: equal positions mean the
  two hold the same history, and the stored object is then the one with provenance.

  The stamp `:absent` means "a takeover found NO stored object" (see `Recovery.absent_stamp/0`):
  every rankable replica is ahead of nothing.
  """
  @spec fresher?(map() | nil, Storage.position() | :absent | nil) :: boolean()
  def fresher?(nil, _stamp), do: false
  def fresher?(_replica, nil), do: false

  # A TORN replica is never fresher than anything, however far ahead its offset reads.
  #
  # Its `.db` is a generation behind its `-wal` (see `FollowerLog`'s `t:t/0`), so the two do not
  # compose into a database at all — the position is a true statement about a WAL and a false one
  # about a copy of the shard. This clause is the fix for the 2026-08-12 rig failure where exactly
  # that pair was promoted and the tenant was served an EMPTY database over a working stored object
  # (`docs/reviews/a2-checkpoint-torn-replica-2026-08-12.md`).
  #
  # It lives HERE rather than at the promote call sites because `fresher?/2` is also what
  # `Recovery.choose/3` filters peer offers with — so one clause keeps a torn replica from being
  # promoted locally AND from being pulled across the fleet, instead of two rules that can drift.
  #
  # ABOVE the position comparison, because that clause matches any map with the three keys and
  # would otherwise win.
  def fresher?(%{torn: true}, _stamp), do: false

  # A replica with NO LINEAGE cannot be ranked (expert review 2026-08-24 #12). `0` means "not
  # stated" — seeded by a peer that predates the wire field, or while `Protocol.lineage_wire?/0`
  # was off — and the honest answer is that we do not know, which means falling back to the stored
  # object. Above the comparison so it cannot be reached with a 0 on either side.
  def fresher?(%{lineage: 0}, _stamp), do: false
  def fresher?(_replica, %{epoch: 0}), do: false

  # NO ORDINAL ⇒ UNKNOWN ⇒ THE STORED OBJECT WINS (expert review 2026-08-26 #2, step 3b).
  #
  # 0 is "not stated": a replica seeded but not yet pushed to, one whose primary has
  # `Protocol.ordinal_wire?/0` off, or a peer that predates the field. It is NOT a zeroth
  # generation, and it must never be RANKED — in either direction. Above the comparison so a 0
  # cannot reach it.
  #
  # THE CONSEQUENCE IS DELIBERATE AND IT IS LARGE: while `REPLICATION_ORDINAL_WIRE` is off — the
  # default — every replica carries 0, so promote-on-open and cross-fleet recovery are INERT. That
  # is the point. The ordering they used until this commit was `wal_gen`, which is SQLite's
  # `ckpt_seq` and restarts at 0 whenever SQLite recreates the `-wal`, so it could rank two
  # unrelated WALs and promote a replica over a NEWER object — losing the acked tail silently. A
  # feature that is off is never worse than off; one that is subtly wrong on a data-loss path is.
  # Land, roll the fleet out, then flip the gate.
  def fresher?(%{wal_ordinal: 0}, _stamp), do: false

  # NO OBJECT ON A TAKEOVER RANKS {0, 0, 0} (Jepsen round-8 herd run, 2026-10-23, option A). A shard
  # whose owner died before its first flush has nothing in the store, and `nil` above answers false
  # for every replica, so the survivor served it EMPTY while peers held its quorum-acked writes.
  # `PromoteOnOpen` passes `:absent` only for a takeover whose open pulled no bytes (an unstamped
  # REAL object stays `nil`: never overridable), so here a replica with a stated lineage and ordinal
  # is strictly ahead. The torn, lineage-0 and ordinal-0 clauses above still refuse first.
  def fresher?(%{lineage: l, wal_ordinal: n}, :absent)
      when is_integer(l) and l > 0 and is_integer(n) and n > 0,
      do: true

  def fresher?(_replica, :absent), do: false

  # LINEAGE against LINEAGE. The replica's `epoch` is the primary's LOCK epoch, which
  # `release_lease` resets to 1 on every clean idle-drop, drain and handoff; the object's position
  # stamp carries the monotonic LINEAGE in its `epoch` slot (`Fathom.Shard.stamp_epoch/1` →
  # `Storage.next_lineage/1`). The 2026-08-20 #8 fix split one number into two and migrated only
  # the object side, so this compared a reset-to-1 counter against a never-resetting one: from a
  # shard's SECOND replicating open onward every replica read as not-fresher, and promote-on-open
  # plus `Recovery.best_replica/3` went inert fleet-wide — silently, recovering to the last flush
  # exactly as if A2 were switched off.
  #
  # The unsafe direction was reachable too: on a gate-toggled fleet a flush with
  # `lineage: :disabled` stamps the LOCK epoch into the position slot, so a replica stranded at a
  # higher lock epoch from an earlier crash-steal could outrank a NEWER object.
  #
  # `epoch` is still carried on the replica and is still the right value for `FollowerLog.decide/2`'s
  # fencing check — the two are not interchangeable and neither replaces the other.
  #
  # THE SECOND COMPONENT IS THE ORDINAL, NOT `wal_gen` (expert review 2026-08-26 #2, step 3b), and
  # that is what makes this an order at all. `wal_gen` is SQLite's `ckpt_seq`: it counts checkpoints
  # WITHIN one WAL file and restarts at 0 when SQLite deletes and recreates that file, which it does
  # after every Hrana stream on a quiet shard. Measured on this codebase, two consecutive streams
  # both read ckpt_seq=0 with salts 977542977 then 978380554 — same number, unrelated WALs. So
  # `{g1, o1} > {g2, o2}` was comparing positions from different files and could rank a replica
  # above an object that is strictly newer.
  #
  # The ordinal is assigned by the shard coordinator (`Fathom.Shard.wal_ordinal/2`), which answers
  # the SAME number for the same salt and a higher one for a new salt. The coordinator stamps the
  # object with it and `Replication.Session` pushes it to the replicas, so both sides are on one
  # scale rather than two counters that happen to look alike.
  #
  # `wal_gen` is still carried and is still right for `FollowerLog.decide/2`'s generation checks,
  # which ask a different question — is this frame from before a checkpoint I already applied.
  # The two are not interchangeable and neither replaces the other.
  #
  # A STAMP WITH NO ORDINAL FALLS THROUGH TO THE CATCH-ALL, which is the guard that matters: it
  # answers false — unknown, so the object wins — and specifically NOT "equal", which would be a
  # claim about a relationship nobody measured.
  def fresher?(%{lineage: l1, wal_ordinal: n1, next_offset: o1}, %{
        epoch: l2,
        wal_ordinal: n2,
        offset: o2
      })
      when is_integer(l1) and is_integer(l2) and is_integer(n1) and n1 > 0 and is_integer(n2) and
             n2 > 0 do
    {l1, n1, o1} > {l2, n2, o2}
  end

  def fresher?(_replica, _stamp), do: false

  @doc """
  Promote this node's replica of `shard_id` to be the live shard.

  Options:

    * `:follower` — the `Follower` instance holding the replica (defaults to `Follower`).

  Returns `{:ok, result}` or:

    * `{:error, {:lease_held, owner}}` — a live node still owns the shard. Refused rather than
      risked; this is the split-brain case.
    * `{:error, :no_replica}` — nothing to promote. Distinct from a failure so a caller sweeping
      several shards can tell "not here" from "broken".
    * `{:error, {:local_copy_exists, path}}` — a local `.db` is already on disk (a kept or
      quarantined copy that may hold writes the replica lacks); never replaced silently.
    * `{:error, {:local_stat_failed, path, posix}}` — whether a local `.db` exists could not be
      determined (EIO, ESTALE, EACCES); refused for the same reason.
    * `{:error, :coordinator_running}` — this node is already serving the shard, so its own
      coordinator owns those files and promotion would be writing underneath a live writer.
  """
  @spec promote(String.t(), keyword()) :: {:ok, result()} | {:error, term()}
  def promote(shard_id, opts \\ []) do
    follower = Keyword.get(opts, :follower, Follower)

    with :ok <- ensure_no_coordinator(shard_id),
         :ok <- ensure_no_local_copy(shard_id),
         :ok <- ensure_replica(follower, shard_id),
         {:ok, lease} <- acquire(shard_id) do
      # `after`, not a success-path release. An exception between acquiring and releasing is the
      # exact shape of the lock leaks AGENTS.md records being found four times over in the
      # coordinator, and every one of them was a path that "could not" raise.
      try do
        install_and_publish(follower, shard_id, lease)
      rescue
        e ->
          Logger.error("promotion of #{shard_id} crashed: #{Exception.message(e)}")
          {:error, {:promote_failed, Exception.message(e)}}
      after
        # Released rather than held. A lease held by something that is not a coordinator renews
        # nothing but still reads as a live owner, so it would block every other node from opening
        # the shard until it expired. Handing back a free lease over freshly-flushed bytes lets the
        # ordinary open path take it — from either this node or another.
        # Keeps a takeover's lineage claim (expert review 2026-10-12 #3).
        Storage.release_lease(shard_id, lease, lease[:claim])
      end
    end
  end

  @doc """
  Build a standalone, verified database from this node's replica at `temp`.

  Split out so the **coordinator's cold open can reuse it while already holding the lease** —
  `promote/2` acquires one, and acquiring a second under the same owner would silently reclaim
  rather than fence, which is not a check at all.

  Staged into a temp rather than straight onto the live path, and that is not tidiness: a failure
  half-way through the copy or the checkpoint would otherwise leave the shard's live file holding
  replica bytes while its provenance sidecar still names the stored object. The coordinator would
  then serve one lineage and fence with another's etag. The same temp-then-promote discipline the
  pull path uses, for the same reason.

  ## The copy is taken under the replica's lock, and the replica is fenced before it is released

  Expert review 2026-10-08 #13. The `.db` and `-wal` are two copies, and nothing used to stop the
  follower worker that owns this shard from mutating the replica between them: until `forget/2`
  runs after the publish, the DEPOSED owner's lineage is still accepted, and its reset push
  (absorb into the `.db`, truncate the `-wal`) landing between the two copies staged a `.db` from
  one generation with a `-wal` from the next — a torn pair `quick_check` cannot see. So:

    1. take the shard's replica lock (`Follower.with_shard_lock/4`): no push, seed or pulled seed
       mutates the files while it is held, and one already in flight finishes first (bounded by
       `:replication_promote_lock_wait_ms`; a replica still busy after that declines the
       promotion with `{:error, :replica_busy}`);
    2. copy the pair under it;
    3. FENCE the replica (`Follower.fence_for_promotion/3`) before releasing it, so the deposed
       owner's later pushes are refused rather than acked for writes the promoted database will
       never hold.

  `fence` takes `:lineage` (the promoting owner's), `:epoch` (the promoting lease's) and `:expect`
  (the replica state the caller ranked; a replica that has moved since is refused
  `{:error, :replica_changed}` and left untouched). A failure in the copy leaves the replica
  untouched and the promotion retryable. Returns `{:ok, fence}` (`t:Follower.fence/0`), which a
  caller whose PUBLISH then fails hands to `Follower.unfence/3` to restore the replica as it was
  (expert review 2026-11-07 #3): left fenced, the retry found a replica torn at the new owner's
  lineage that it could neither rank nor refill from a peer holding the same tail at the old one.
  A failure of the VERIFY step here (the checkpoint, `quick_check`, the frame-count cross-check)
  keeps the fence on purpose: those bytes are unverifiable, so they must not be rankable again — the
  retry would choose `:local` over a peer with a good copy and fail the same way until the window
  ended. They wait to be replaced by a pull (`Follower.begin_seed/4`, `pull: true`).
  """
  @spec stage(atom(), String.t(), Path.t(), keyword()) ::
          {:ok, Follower.fence()} | {:error, term()}
  def stage(follower, shard_id, temp, fence \\ []) do
    with {:ok, token} <- fenced_copy(follower, shard_id, temp, fence),
         :ok <- checkpoint_and_verify(temp) do
      {:ok, token}
    end
  end

  # Copy, THEN fence: the fence re-checks `:expect` and is the only step that changes the replica,
  # so a copy that fails, or a replica that moved since it was ranked, leaves it exactly as it was.
  defp fenced_copy(follower, shard_id, temp, fence) do
    Follower.with_shard_lock(follower, shard_id, promote_lock_wait_ms(), fn ->
      with :ok <- install(follower, shard_id, temp) do
        Follower.fence_for_promotion(follower, shard_id, fence)
      end
    end)
  end

  # Longer than a push's wait: a promotion runs once per failover rather than per commit, and the
  # thing it may be waiting out is a whole seed. Bounded all the same, because it is on the
  # shard-open path.
  defp promote_lock_wait_ms,
    do: Application.get_env(:fathom, :replication_promote_lock_wait_ms, 2_000)

  # REFUSE to rename a promoted replica over a local `.db` (expert review 2026-10-12 #28). A kept
  # local copy (a stop with streams still checked out, a quarantined or crash-left file) holds acked
  # writes the replica may not, and `File.rename` would replace it with no trace — no quarantine, no
  # sidecar to arbitrate. This is the operator console path, so the refusal is the safe direction:
  # the operator quarantines or removes the file deliberately and retries. (Fork.quarantine! was the
  # alternative; refusing keeps the decision with the human who is mid-incident anyway.)
  defp ensure_no_local_copy(shard_id) do
    path = Shard.db_path(shard_id)

    # `presence/1`, not `exists?/1` (FS.exists? audit, batch D follow-up): an indeterminate stat
    # (EIO, ESTALE, EACCES) read as "no local copy", and the rename below then replaced a kept
    # local `.db` that may hold acked writes the replica lacks. Refuse instead — this is the
    # operator path, and the operator resolves a stat failure deliberately.
    case Fathom.FS.presence(path) do
      :absent -> :ok
      :present -> {:error, {:local_copy_exists, path}}
      {:error, reason} -> {:error, {:local_stat_failed, path, reason}}
    end
  end

  # A `-wal`/`-shm` left beside an ABSENT `.db` would be applied by SQLite to the promoted pages
  # (the same hazard `copy_wal/3` guards against on the staging temp). Removed before the rename.
  defp clear_stale_sidefiles(path) do
    for suffix <- ["-wal", "-shm"] do
      case Fathom.FS.rm(path <> suffix) do
        r when r in [:ok, {:error, :enoent}] -> :ok
        {:error, _} = err -> err
      end
    end
    |> Enum.find(:ok, &(&1 != :ok))
  end

  defp install_and_publish(follower, shard_id, lease) do
    path = Shard.db_path(shard_id)
    temp = "#{path}.promote.#{System.unique_integer([:positive])}"

    try do
      # The rename is the last step that can leave the live path holding replica bytes, so it comes
      # only after staging has verified them. Publishing follows, because a local file the store
      # does not know about is the fork the provenance sidecar exists to catch.
      # FENCED publish, and the sidecar stamped from the etag it returns (expert review
      # 2026-08-20 #17).
      #
      # This used to be the 2-arity `Storage.flush/2` — the UNCONDITIONAL PUT, and the only
      # production caller of it. The moduledoc argues the replica is ahead of the object so we must
      # not fence on an etag WE wrote, which is true and is not an argument for fencing on nothing:
      # reading the object's CURRENT etag and requiring it to still be there costs one HEAD and
      # turns a blind clobber into a refusal.
      #
      # A `nil` etag (no stored object at all) is a legitimate first publish and the 3-arity
      # accepts it, so a brand-new shard is unaffected.
      #
      # The 3-arity passes `position: nil`, so this publish writes NO position stamp — DELIBERATE,
      # and the audit (expert review 2026-08-31 #19) had the consequence backwards. An object with
      # no position stamp is read as "unknown" and `Promote.fresher?/2` refuses to rank ANY replica
      # against it (`fresher?(_replica, nil) == false`), so the freshly-published object can NEVER be
      # overridden by a replica — the SAFE direction, not a rollback. The only cost is that a future
      # failover of THIS shard cannot use replica-promotion (it falls back to an S3 pull); the
      # cold-open path (`Fathom.Shard.PromoteOnOpen.promote_replica/7`) stamps position+lineage to
      # keep replica-promotion available for the shards it opens — as of expert review 2026-09-29
      # #9; before that it ALSO published a nil stamp, despite this comment saying otherwise. If
      # `promote/2` is ever wired into a
      # production/operator path where that failover matters, thread the replica's lineage through
      # and stamp with the 5-arity flush — but do NOT "fix" the nil stamp into carrying the
      # pre-promotion object's stamp, which is the actual rollback bug the audit imagined.
      # Fenced with the lease's epoch: this operator path has no lineage of its own to claim.
      with {:ok, _fence} <- stage(follower, shard_id, temp, epoch: lease.epoch),
           {:ok, expected} <- current_object_etag(shard_id),
           :ok <- clear_stale_sidefiles(path),
           :ok <- Fathom.FS.rename(temp, path),
           {:ok, etag, _carried} <- Storage.flush(shard_id, path, expected),
           :ok <- stamp_provenance(shard_id) do
        # Only now does the follower stop being a replica of this shard. Doing it earlier would
        # mean a failure above left the node holding neither a replica nor a primary.
        Follower.forget(follower, shard_id)

        bytes = File.stat!(path).size

        Logger.info(
          "promoted #{shard_id} from a local replica at epoch #{lease.epoch} " <>
            "(#{bytes}B, etag #{inspect(etag)})"
        )

        {:ok, %{shard_id: shard_id, epoch: lease.epoch, etag: etag, bytes: bytes}}
      end
    after
      Fathom.FS.rm_db(temp)
    end
  end

  # The `.db` and `-wal` move together or not at all: they are one lineage, and a database paired
  # with the wrong WAL is the corrupt-looking state `Follower`'s install ordering also guards.
  # Copied rather than renamed so a failure part-way leaves the replica intact and the promotion
  # retryable.
  defp install(follower, shard_id, path) do
    File.mkdir_p!(Path.dirname(path))

    with :ok <- File.cp(Follower.db_path(follower, shard_id), path),
         :ok <- copy_wal(follower, shard_id, path) do
      :ok
    else
      {:error, reason} -> {:error, {:install_failed, reason}}
    end
  end

  # A replica whose WAL is absent or empty is a complete database on its own — the primary had
  # checkpointed. Removing any stale local `-wal` is still required, or SQLite would apply
  # somebody else's frames to these pages.
  defp copy_wal(follower, shard_id, path) do
    src = Follower.wal_path(follower, shard_id)
    dst = path <> "-wal"

    _ = Fathom.FS.rm(dst)
    _ = Fathom.FS.rm(path <> "-shm")

    case Fathom.FS.stat(src) do
      {:ok, %{size: size}} when size > 0 -> File.cp(src, dst)
      _ -> :ok
    end
  end

  # Fold the WAL into the database, then prove the result is readable.
  #
  # The checkpoint is explicit rather than a side effect of closing the connection. Both would
  # work — gate 1 measured that a clean close checkpoints — but "it happens when we close" is the
  # kind of load-bearing accident that survives until someone adds a second reader and it quietly
  # stops happening.
  #
  # `quick_check` is the gate on serving these bytes at all: they arrived as raw byte ranges
  # appended to a WAL by a process that never opened the database, so this is the first time
  # anything has asked SQLite whether they make sense.
  #
  # ## The replayed frame count is checked against the frames the WAL claims (expert review 2026-10-15 #15)
  #
  # Push payloads carry no checksum of their own, so a bit flipped past TCP's checksum (a bad NIC
  # or RAM) lands in the replica's `-wal` unnoticed. SQLite's WAL recovery then validates the
  # cumulative frame checksums and STOPS at the first bad frame — silently: it replays the prefix,
  # the checkpoint succeeds, `quick_check` passes (the prefix is a consistent database), and every
  # acked frame after the flip is dropped. MEASURED on this exqlite: a 59-frame replica with one
  # byte flipped in frame 21 replayed 20 frames, served 15 of 50 rows, and `quick_check` said "ok".
  #
  # The cross-check costs one header scan: `Wal.read/1` finds the committed extent by frame SALTS
  # and commit markers only (no checksums), so it states how many committed frames the file CLAIMS;
  # SQLite's `mxFrame` after recovery is how many it actually VALIDATED. They agree on every honest
  # WAL — including a capped round's partial tail, since both stop at the last commit frame — and
  # disagree exactly when a checksum broke inside the committed range. A mismatch declines the
  # promotion, so the caller serves the stored object instead of a silently truncated replica.
  #
  # The count comes from a PASSIVE checkpoint, not the TRUNCATE: measured, `wal_checkpoint(TRUNCATE)`
  # reports `[0, 0, 0]` (it rewinds `mxFrame` before answering), so its result row says nothing
  # about what was replayed — the review's prescription to read it there would have checked
  # nothing. PASSIVE on this private temp (no other connection) checkpoints every frame and reports
  # `[busy, log, checkpointed]`; the TRUNCATE after it then only empties the file.
  #
  # Per-push CRC (which would catch the flip at the follower, before the ack) is parked: default D9
  # of the 2026-10-15 review.
  defp checkpoint_and_verify(path) do
    with {:ok, claimed} <- claimed_wal_extent(path) do
      case Connection.open(path) do
        {:ok, conn} ->
          try do
            verify_open(conn, claimed)
          after
            Connection.close(conn)
          end

        {:error, reason} ->
          {:error, {:open_failed, reason}}
      end
    end
  end

  defp verify_open(conn, claimed) do
    with {:ok, %{rows: [[page]]}} <- Connection.query(conn, "PRAGMA page_size", []),
         {:ok, %{rows: [[busy, log, ckpt]]}} <-
           Connection.query(conn, "PRAGMA wal_checkpoint(PASSIVE)", []),
         :ok <- frames_match(claimed, page, busy, log, ckpt),
         {:ok, _} <- Connection.query(conn, "PRAGMA wal_checkpoint(TRUNCATE)", []),
         {:ok, %{rows: [["ok"]]}} <- Connection.query(conn, "PRAGMA quick_check", []) do
      :ok
    else
      {:error, {:wal_frames, _, _} = mismatch} -> {:error, mismatch}
      {:ok, %{rows: rows}} -> {:error, {:quick_check, rows}}
      {:error, reason} -> {:error, {:checkpoint_failed, reason}}
    end
  end

  # How far the staged `-wal` claims its committed frames reach, read BEFORE SQLite opens it (the
  # open's recovery and the checkpoint rewrite the file). An absent/header-less WAL claims nothing.
  # A file that is not a WAL is refused: SQLite would ignore it and promote the bare `.db`, dropping
  # whatever it held — the same silent truncation as a bad checksum.
  defp claimed_wal_extent(path) do
    case Wal.read(path <> "-wal") do
      {:ok, :empty} -> {:ok, Wal.header_bytes()}
      {:ok, %{commit_extent: extent}} -> {:ok, extent}
      {:error, reason} -> {:error, {:wal_unreadable, reason}}
    end
  end

  @doc false
  # Pure, for the boundary tests: does SQLite's validated replay equal what the WAL claims?
  @spec frames_match(non_neg_integer(), pos_integer(), integer(), integer(), integer()) ::
          :ok | {:error, {:wal_frames, term(), term()}}
  def frames_match(claimed_extent, page, busy, log, ckpt) do
    claimed = div(claimed_extent - Wal.header_bytes(), page + @frame_header_bytes)

    if busy == 0 and log == claimed and ckpt == claimed do
      :ok
    else
      {:error, {:wal_frames, %{claimed: claimed}, %{busy: busy, log: log, checkpointed: ckpt}}}
    end
  end

  # A coordinator for this shard on this node owns those files and is renewing its own lease.
  # Copying over them would be writing underneath a live writer, and the lease acquire below would
  # not even notice — it is the same owner string.
  #
  # A DEAD entry is no writer: the Registry drops a dead pid's entry asynchronously, so a
  # coordinator stopped just before this still showed up and the promotion was refused
  # (CI 2026-11-04, seed 55835). `Process.alive?/1` is a signal round trip, which is why
  # `Fathom.Shards` keeps it off the hot path; this is an operator-invoked path.
  defp ensure_no_coordinator(shard_id) do
    case Registry.lookup(Fathom.ShardRegistry, shard_id) do
      [] -> :ok
      [{pid, _}] -> if Process.alive?(pid), do: {:error, :coordinator_running}, else: :ok
    end
  rescue
    ArgumentError -> :ok
  end

  defp ensure_replica(follower, shard_id) do
    if Follower.state_of(follower, shard_id) &&
         Fathom.FS.exists?(Follower.db_path(follower, shard_id)) do
      :ok
    else
      {:error, :no_replica}
    end
  rescue
    ArgumentError -> {:error, :no_replica}
  end

  defp acquire(shard_id) do
    case Storage.acquire_lease(shard_id, owner(), @lease_ttl_ms) do
      {:ok, lease} ->
        # RE-CHECK AFTER THE ACQUIRE (expert review 2026-08-20 #17). ensure_no_coordinator/1 runs
        # before this, and nothing stopped a checkout from starting a coordinator in between —
        # which, under the old same-owner string, the acquire could not detect either. Now the
        # owner is distinct so the acquire genuinely fences a coordinator's lease, and this closes
        # the remaining window where one appeared between the two.
        case ensure_no_coordinator(shard_id) do
          :ok ->
            {:ok, lease}

          {:error, _} = err ->
            # Keeps a takeover's lineage claim (expert review 2026-10-12 #3).
            Storage.release_lease(shard_id, lease, lease[:claim])
            err
        end

      {:error, {:held, other, _stealable_at}} ->
        {:error, {:lease_held, other}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # A DISTINCT owner string, never `Heartbeat.owner()` (expert review 2026-08-20 #17). This module's
  # own moduledoc names the hazard: a second acquire under the SAME owner takes
  # `acquire_existing`'s same-owner RECLAIM branch, "which is not a check at all". Mirrors the
  # migrator's `migrator@<node>@<token>`, so a coordinator's lease is genuinely fenced rather than
  # silently reclaimed out from under a live writer.
  defp owner, do: "promote@" <> Fathom.Shard.Heartbeat.owner()

  # The object's CURRENT etag, to fence the publish on. `:absent`/no object is a legitimate first
  # publish, so it fences on nil rather than refusing.
  defp current_object_etag(shard_id) do
    case Storage.object_etag(shard_id) do
      {:ok, etag} -> {:ok, etag}
      {:error, :not_found} -> {:ok, nil}
      {:error, _} = err -> err
    end
  end

  # The live path was written OUT OF BAND — this module renamed a file onto it without going
  # through a coordinator — so nothing stamped `<path>.etag` (expert review 2026-08-20 #17). Every
  # other writer of that path does: promote_pull/2, apply_flush_verdict/2, promote_replica/6.
  #
  # Without it, the next cold open reads `:missing` provenance, `resolve_fork/4` QUARANTINES the
  # promoted database as a planted file (`.forked.<ts>`, an ERROR log naming a fork that did not
  # happen) and re-pulls the stale object. When the publish above succeeded that is a spurious
  # alarm plus a full body transfer; when it FAILED, the lease is released anyway and the only copy
  # of the recovered writes is quarantined while the stale object is served. With
  # `:adopt_unprovenanced_warm` on it is worse: the file is adopted with the store's current etag,
  # which is exactly the clobber `shard.ex` documents.
  defp stamp_provenance(shard_id) do
    # `stamp_local_provenance/1` is the public seam that exists for exactly this — an out-of-band
    # writer of the live path — and it re-reads the object's etag itself, so it cannot record one
    # that disagrees with the store.
    Fathom.Shard.stamp_local_provenance(shard_id)
    :ok
  rescue
    e ->
      Logger.warning(
        "promoted #{shard_id} but could not stamp its provenance sidecar (#{inspect(e)}); the " <>
          "next cold open will treat the promoted file as a fork and re-pull the stored object"
      )

      :ok
  end
end
