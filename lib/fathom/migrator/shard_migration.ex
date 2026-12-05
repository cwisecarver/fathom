defmodule Fathom.Migrator.ShardMigration do
  @moduledoc """
  The per-shard blue/green migration, as a plain function (the Oban worker in
  `Fathom.Migrator.ShardMigrationJob` is a thin wrapper over this).

  `run/2` brings one shard to `target`:

    1. stand the shard down (`Fathom.Shards.drain/2`) so its latest data is durable
       in storage and its lease is free;
    2. hold a migration lease (`migrator@<node>`) so no node re-opens it mid-copy;
    3. retain the current version (`<shard>@<prev>`) for revert;
    4. pull the live file, build the new version (`Fathom.Migrator.Copy` — copy +
       replay the version's captured SQL + stamp `user_version`);
    5. flush the new file to live and cut the directory over to `target`.

  On any error the lease is released and the live object is left at `prev` (cutover
  never ran), so the shard is unharmed and the job can retry. **Crash-forward:** if
  a prior run flushed the new version but died before cutover, the live file's
  `user_version` already equals `target`, so the re-run skips the copy and just
  cuts over.

  `revert/2` restores a retained version over live and cuts the directory back.
  Returns `:ok` / `{:ok, %{from, to}}`, `{:retry, reason}` (shard busy / lease
  held — try later), or `{:error, reason}`.
  """
  require Logger

  alias Fathom.Migrator.{Copy, Ledger, RetirementJob}
  alias Fathom.Shard.{BackgroundScanGate, Connection, PromoteOnOpen, Storage}
  alias Fathom.{Directory, Migrator, Repo, Shards}
  alias Fathom.Shards.MigrationGate

  @doc """
  Brings `shard_id` to `target` (a no-op if it is already there). `token` uniquely identifies
  this migration OPERATION so its lease owner (`migrator@<node>@<token>`) can't be merged with a
  concurrent revert's via the same-owner reclaim path (finding #9); callers pass the Oban
  `job.id` (stable across a job's retries/snoozes) — the default is a fresh per-call token.

  Options: `remote_drain: false` never asks a REMOTE holder to drain (the Postgres command channel's
  wait is up to ~46 s). For a caller with a tenant waiting on it (migrate-on-touch's inline run),
  which must answer `{:retry, {:held, _}}` at once and let the async job do the asking (expert review
  2026-12-01 #14). Default `true`.
  """
  @spec run(String.t(), non_neg_integer(), term(), keyword()) ::
          :ok | {:ok, map()} | {:retry, term()} | {:error, term()}
  def run(shard_id, target, token \\ make_token(), opts \\ []) do
    # Directory.get, NOT resolve (expert review #40): resolve upserts last_active_at
    # and registers unknown ids, so every rollout/reconcile sweep attempt — including
    # ones that merely snooze — phantom-bumped recency on shards no client touched
    # (corrupting laggard ordering and over-refusing the
    # revert write-age guard), and a mistyped id minted a bogus active v0 row.
    # Registering genuinely-new shards is the checkout path's job.
    case Directory.get(shard_id) do
      # ONLY A LIVE TENANT IS MIGRATED (expert review 2026-09-29 #20). This checked `schema_version`
      # alone, so a job queued before a suspend (or a `climb_back` / `retry_failed`) drained,
      # retained, copied and FENCED-FLUSHED the migrated file over a SUSPENDED tenant's live object —
      # only the cutover refused — and a job for a DELETED tenant re-drained and re-acquired a lease
      # (a fresh `.lock` for an erased id) on every retry after the purge.
      {:ok, %{status: status}} when status not in ["active", "migrating"] ->
        {:error, {:not_active, status}}

      {:ok, %{schema_version: v}} when v >= target ->
        :ok

      # A SHARD STRANDED ON A YANKED VERSION WHOSE SUCCESSOR WAS CAPTURED WITHOUT IT (expert review
      # 2026-12-01 #11). It sits on vN because an unforced fleet revert refused it
      # (`writes_since_cutover`), then the operator walked the template back and captured vN+1. HEAD
      # moved past it, so it reads as "behind", and `statement_chain(vN, vN+1)` is `[vN+1]`: vN+1's DDL
      # replayed onto a schema that still has vN's, which the capture was never authored against.
      # Under `:enforce` the ledger check quarantines every such tenant (re-quarantined on each
      # cool-off requeue, and a quarantined row is invisible to a forced `revert(vN, vN-1)`); with
      # `:warn`/`:off` it is cut over SILENTLY with the yanked column still in place and all three
      # stamps at vN+1 (probed). The existing `:stranded_on_yanked` outcome is the right one: the job
      # cancels without quarantining, and a forced revert still reaches the shard.
      #
      # ONLY WHEN PROVABLE (`Migrator.stranded_on_yanked?/2`). A shard on a yanked vN is perfectly
      # safe to take vN+1 when vN+1 was captured on top of vN (a MIDDLE version yanked after later ones
      # were captured, rollout_test.exs #14); the release counts say which case this is, and an
      # unknown count leaves the shard to the ledger check as before.
      {:ok, %{schema_version: v}} ->
        if Migrator.stranded_on_yanked?(v, target),
          do: {:error, {:stranded_on_yanked, v}},
          else: run_preflight(shard_id, target, token, v, opts)

      :error ->
        {:error, :unknown_shard}
    end
  end

  defp run_preflight(shard_id, target, token, v, opts) do
    # PRE-FLIGHT chain buildability from the DIRECTORY stamp before draining (expert review
    # 2026-09-18 #11). A yanked/unreleased INTERMEDIATE (v4 yanked, HEAD 9) makes every shard
    # below it unbuildable, but that used to be discovered only AFTER `with_lease` drained the
    # live coordinator (evicting a served tenant) and `do_run` pulled the full object from S3 —
    # and since the shard stays `active`, every hourly reconcile re-did that drain+pull forever,
    # all discarded, and the fleet never reported converged. `statement_chain/2` answers
    # `{:error, {:unknown_version, v}}` from the release rows alone (one cheap Postgres query, no
    # lease, no S3), so ask it FIRST and bail with the SAME result the late check produced —
    # `shard_migration_job` maps it to `{:cancel, :unknown_version}` + telemetry, shard untouched
    # — now without the drain/pull.
    #
    # Uses the directory stamp as `current`. The one shard this diverges from the old behaviour
    # for is a CRASH-FORWARD one — file already at `target`, directory stamp stale below a version
    # that was later yanked — which `do_run`'s `current == target -> finalize` would have
    # self-healed. That is a rare compound event (a finalize crash between the file stamp and the
    # directory stamp, THEN a yank of an already-applied version); the shard serves correctly from
    # its file, and its stale stamp is exactly the case `mix fathom.directory` exists to reconcile
    # (see `forward/9`). Trading that corner for not re-draining every genuine laggard hourly.
    # BUILDABILITY ONLY — the chain itself is re-read inside `do_run/3` after the shard is marked
    # `migrating` (expert review 2026-09-29 #12). See the note there.
    case statement_chain(v, target) do
      # The scan permit is taken BEFORE `with_lease` drains the live coordinator, and held to
      # the end. The replay and `verify_migrated` used to wait for it inside the lease, so a busy
      # node kept a DRAINED tenant answering `:shard_migrating` for the whole wait (up to
      # `:background_scan_wait_ms`, twice per attempt), and each snooze re-did the drain + pull.
      # Waiting here costs nothing: the tenant is still served. The inner `with_permit` calls
      # then run without waiting (the gate is re-entrant per process). The cost: a node runs at
      # most `BackgroundScanGate.cap/0` migrations at once, S3 pull and upload included.
      {:ok, _buildable} ->
        BackgroundScanGate.with_permit(fn ->
          with_lease(
            shard_id,
            token,
            fn lease ->
              with :ok <- refuse_if_replica_ahead(shard_id, lease) do
                do_run(shard_id, target, lease)
              end
            end,
            opts
          )
        end)

      {:error, _} = err ->
        err
    end
  end

  @doc """
  Reverts `shard_id` to `to_version` by restoring its retained copy. Backs up the current live
  version first so the revert is recoverable (finding #13); returns `{:ok, %{from, to}}` where
  `from` is the backed-up version. See `run/3` re `token`.

  **Force-guard (finding #13):** a revert discards every write made on the live version since
  its cutover. If the directory shows activity after `cutover_at` — or the cutover age is
  unknown (`cutover_at` nil) — the revert refuses with
  `{:error, {:writes_since_cutover | :unknown_write_age, details}}` unless `opts` carries
  `force: true`. The refusal is deterministic (retrying won't change it): callers should
  surface it to the operator, not retry. A revert that would skip a version the shard lived on
  (live v3, retained v2, asked for v1) refuses with `{:error, {:intermediate_writes_discarded,
  details}}` the same way: the write-age guard cannot see writes made on the skipped version.

  Returns plain `:ok` when the revert has already fully completed (directory AND live
  file both at `to_version` — a crashed-after-cutover retry, round-2 #30): re-running
  the destructive path would clobber the retained backup with the restored bytes.
  """
  @spec revert(String.t(), non_neg_integer(), term(), keyword()) ::
          :ok | {:ok, map()} | {:retry, term()} | {:error, term()}
  def revert(shard_id, to_version, token \\ make_token(), opts \\ []) do
    force? = Keyword.get(opts, :force, false)

    with :ok <- intermediate_guard(shard_id, to_version, force?),
         :ok <- preflight_write_age(shard_id, to_version, force?) do
      revert_under_lease(shard_id, to_version, token, force?)
    end
  end

  defp revert_under_lease(shard_id, to_version, token, force?) do
    with_lease(shard_id, token, fn lease ->
      with :ok <- refuse_if_replica_ahead(shard_id, lease) do
        revert_held(shard_id, to_version, force?, lease)
      end
    end)
  end

  defp revert_held(shard_id, to_version, force?, lease) do
    # Push this node's buffered directory touches down before reading the guard's
    # inputs (expert review #11): a checkout sitting in the Recorder's ≤1s buffer is
    # otherwise invisible to the write-age guard, letting an unforced revert discard
    # real post-cutover activity. Best-effort and node-local — another node's buffer
    # can still lag; the guard remains the safe-direction approximation it documents.
    {current, last_active, cutover_at} = guard_inputs(shard_id)
    tmp = temp_path(shard_id, "revert")

    try do
      # Capture the live object's etag at pull time so the destructive restore can If-Match
      # on it (expert review 2026-07-14 #4): the revert's read-only fence/2 only proves the
      # LOCK is ours at that instant, but the migrator can then stall and a coordinator steal +
      # flush new bytes before the copy-back lands. Threading this etag into restore/3 turns a
      # mid-window steal into :superseded instead of an unconditional clobber (the forward
      # flush/3 already does the same — round-2 #5).
      with {:ok, etag} <- pull_live(shard_id, tmp) do
        # Round-2 #30 (crash-forward, the OTHER half of #10 below): the cutover
        # already completed and the job died before acking — the retry must be a
        # NO-OP. Re-entering the destructive path would retain(current==to_version),
        # copying live over the retained @to_version backup (destroying the recovery
        # copy the next revert restores from), or spuriously log "revert REFUSED".
        if live_version(tmp) == to_version and to_version == current do
          :ok
        else
          do_revert(
            shard_id,
            to_version,
            current,
            last_active,
            cutover_at,
            tmp,
            lease,
            force?,
            etag
          )
        end
      end
    after
      drop_temp(tmp)
    end
  end

  defp do_revert(
         shard_id,
         to_version,
         current,
         last_active,
         cutover_at,
         tmp,
         lease,
         force?,
         expected_etag
       ) do
    if live_version(tmp) == to_version and to_version != current do
      # Crash-forward (expert review #10): a prior attempt already restored
      # to_version over live but died before the cutover, so the directory still
      # says `current`. Re-running retain(current) here would copy the RESTORED
      # bytes now in live over the <shard>@<current> backup — destroying the only
      # copy of the post-cutover writes that backup exists to preserve (and the
      # write-age guard passes identically on a retry, so nothing else stops it).
      # The live file's own user_version is the truth: just finish the cutover (co-committing the
      # backed-up @current object's retirement — the outbox, #5). As in `finalize/2`, the restored
      # bytes have been live since that attempt, so writes on them must not read as pre-cutover
      # (expert review 2026-10-08 #14).
      with {:ok, _} <-
             cutover_with_retirement(shard_id, to_version, current,
               used_since_live: true,
               keep_suspended: true
             ) do
        warn_revert(shard_id, current, to_version, last_active)
        {:ok, %{from: current, to: to_version}}
      end
    else
      # Self-fence before the clobbering restore: a steal since acquire means a newer
      # owner is authoritative, so abort rather than overwrite it (finding #7).
      with :ok <- write_age_guard(shard_id, last_active, cutover_at, force?),
           :ok <- fence(shard_id, lease),
           # Back up the live vN object BEFORE overwriting it with vN-1, so the discarded
           # post-cutover writes survive at <shard>@<current> for the retention window
           # instead of being destroyed unrecoverably (finding #13). RevertJob schedules
           # its retirement.
           :ok <- retain_unless_deleted(shard_id, current),
           # If-Match-fence the restore on the live object's pull-time etag (expert review
           # 2026-07-14 #4): the read-only fence/2 above only proves the LOCK is ours at THIS
           # instant, but the migrator can then stall and a coordinator steal + flush new bytes
           # before this copy-back lands. An UNCONDITIONAL restore would clobber the stealer's
           # acknowledged writes with the reverted lineage, and the stealer's next flush would
           # 412 and self-fence away its own writes (check_lease still sees our lock — the restore
           # touched the DATA object, not the lock). A 412 → :superseded aborts here, no clobber.
           :ok <- Storage.restore(shard_id, to_version, expected_etag),
           # Cut over AND schedule the backed-up @current object's retirement atomically (#5). A
           # suspended tenant's revert lands too, still suspended (expert review 2026-10-08 #18).
           {:ok, _} <-
             cutover_with_retirement(shard_id, to_version, current, keep_suspended: true) do
        warn_revert(shard_id, current, to_version, last_active)
        {:ok, %{from: current, to: to_version}}
      end
    end
  end

  # The hard guard in front of the destructive restore (finding #13). Directory.cutover stamps
  # cutover_at and last_active_at with the same instant, so strictly-greater last_active_at
  # means the shard was USED since it cut over to the live version — a revert would discard
  # those writes. Approximation, in the safe direction: last_active_at is bumped by checkouts
  # (reads too, via the async Recorder), so this can over-refuse (a read-only shard, or a
  # just-flushed touch) but only under-refuses for writes that bypassed checkout entirely.
  # Runs before retain/restore so a refused revert leaves storage completely untouched.
  defp write_age_guard(_shard_id, _last_active, _cutover_at, true), do: :ok

  defp write_age_guard(shard_id, last_active, cutover_at, false) do
    details = %{shard_id: shard_id, last_active_at: last_active, cutover_at: cutover_at}

    cond do
      # No cutover stamp (pre-column row, or a shard the directory doesn't know): the write-age
      # is unknowable, so fail closed — the operator confirms with force rather than the revert
      # silently assuming "no writes".
      is_nil(cutover_at) or is_nil(last_active) ->
        {:error, {:unknown_write_age, details}}

      DateTime.compare(last_active, cutover_at) == :gt ->
        {:error, {:writes_since_cutover, details}}

      true ->
        :ok
    end
  end

  # A revert throws away every write made on the live version since its cutover. That data is
  # unrecoverable from live once restored, so make the discard LOUD (the review's "surface
  # write-age"): the operator can still recover from the retained <shard>@<from> object.
  defp warn_revert(shard_id, from, to, last_active) do
    Logger.warning(
      "shard #{shard_id}: reverted v#{from} -> v#{to}; writes on v#{from} since cutover are " <>
        "DISCARDED from live but recoverable at #{shard_id}@#{from} for the retention window " <>
        "(last_active_at #{inspect(last_active)})"
    )

    :telemetry.execute(
      [:fathom, :migrator, :revert],
      %{count: 1},
      %{shard_id: shard_id, from: from, to: to, last_active_at: last_active}
    )
  end

  # --- fork-from-template (finding #10) ---

  @doc """
  Births `dst_shard_id` AT `head` from the retained `<template_id>@<head>` snapshot —
  the new-tenant bootstrap. Single-writer-safe (holds the dst shard's lease for the
  whole operation, exactly like `run/3`) and stamps the same version places a real
  migration does: `PRAGMA user_version` in the file (via `Fathom.Migrator.Copy`) and
  the directory row (`Fathom.Directory.cutover/2`). The snapshot carries the
  template's schema + `django_migrations` rows only (the template is schema-only by
  design), so a forked tenant inherits ZERO tenant data.

  Steps: lease the dst → server-side copy the snapshot to the dst live object
  (`Storage.fork_from/3`) → pull it, stamp `user_version = head` (an empty-statement
  `Copy.migrate/4`), fence, and flush it back If-Matched → register + cut the
  directory row over to `head` → release the lease.

  Idempotent / crash-forward: a dst live object already stamped at `head` just
  re-registers the directory row. A dst object at any OTHER version is refused
  (`{:error, :dst_exists}`) — it isn't ours to overwrite. On a failure before the
  stamp lands, the dst live object is dropped (`Storage.drop_live/1`) so the shard
  cold-opens EMPTY next time — never carrying an unstamped schema copy a later
  rollout would corrupt. Never dropped on `:superseded`/fence uncertainty (the
  object may be a new owner's). Returns `{:ok, %{version: head}}`,
  `{:error, :no_template_snapshot}` (no retained snapshot — the caller births
  empty), `{:retry, reason}` (lease contention), or `{:error, reason}`.
  """
  @spec fork(String.t(), String.t(), pos_integer(), term()) ::
          {:ok, map()} | {:retry, term()} | {:error, term()}
  def fork(dst_shard_id, template_id, head, token \\ make_token()) do
    with_lease(dst_shard_id, token, fn lease ->
      do_fork(dst_shard_id, template_id, head, lease)
    end)
  end

  defp do_fork(dst, template, head, lease) do
    case Storage.object_etag(dst) do
      # Genuinely novel: no live object yet — copy the snapshot in, then stamp.
      {:ok, nil} ->
        case Storage.fork_from(template, head, dst) do
          :ok -> stamp_fork(dst, head, lease)
          {:error, reason} -> classify_fork_error(reason)
        end

      # An object already exists. Crash-forward: a prior fork that flushed the
      # stamped copy but died before the directory flip re-registers here; anything
      # else is NOT ours to overwrite — refuse, and the normal cold-open serves it.
      {:ok, _etag} ->
        tmp = temp_path(dst, "fork-check")

        try do
          with {:ok, _etag} <- pull_live(dst, tmp) do
            if live_version(tmp) == head do
              register_fork(dst, head)
            else
              {:error, :dst_exists}
            end
          end
        after
          drop_temp(tmp)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # Pull the freshly-copied object, stamp user_version = head (Copy.migrate with an
  # empty statement chain — the same stamp + wal_checkpoint a real migration runs),
  # fence, and flush it back If-Matched on the pull etag.
  defp stamp_fork(dst, head, lease) do
    old = temp_path(dst, "fork-old")
    new = temp_path(dst, "fork-new")

    stamped =
      try do
        with {:ok, etag} <- pull_live(dst, old),
             :ok <- Copy.migrate(old, new, head, []),
             # The stamp above makes the label HEAD whatever the snapshot is, so the ledger is the
             # only witness left: a snapshot taken from a template that was not at HEAD (before
             # `retain_template_head` vetted it) would otherwise birth tenants the rollout
             # considers converged (expert review 2026-10-15 #10). A refusal drops the dst live
             # object (below), so the shard is born empty instead.
             :ok <- Ledger.vet_at_head(new, head, "fork #{dst}"),
             :ok <- fence(dst, lease),
             {:ok, _new_etag, _carried} <- flush_fenced(dst, new, etag) do
          :ok
        end
      after
        drop_temp(old)
        drop_temp(new)
      end

    case stamped do
      :ok ->
        register_fork(dst, head)

      # A steal/supersede means a newer owner may own the object — never drop it.
      {:error, :superseded} = error ->
        error

      # Ownership unconfirmed (transient fence error): don't write (don't drop).
      {:error, {:fence_failed, _}} = error ->
        error

      # The fork failed while the live object is still our unstamped snapshot copy
      # (we hold the lease): remove it so the shard cold-opens EMPTY next time.
      {:error, _} = error ->
        _ = Storage.drop_live(dst)
        error
    end
  end

  # Register the forked shard in the directory AT head. resolve/1 registers a
  # first-sight row (birth IS tenant activity); cutover/2 stamps schema_version +
  # cutover_at — the same directory flip a completed migration performs. If this
  # fails after the stamped flush, the shard self-heals: its file already reads
  # `user_version == head`, so the next lazy-migrate/rollout run crash-forwards
  # straight to the cutover (see run/3's `current == target` branch).
  defp register_fork(dst, head) do
    with {:ok, _} <- Directory.resolve(dst),
         {:ok, _} <- Directory.cutover(dst, head) do
      Logger.info("shard #{dst}: born at v#{head} via fork-from-template")
      {:ok, %{version: head}}
    end
  end

  # A missing snapshot object surfaces backend-specifically: Local's atomic_copy is
  # {:error, :enoent}; S3's CopyObject is a 404 copy status. Both mean "no retained
  # template@head snapshot" — the caller births the shard empty.
  defp classify_fork_error(:enoent), do: {:error, :no_template_snapshot}
  defp classify_fork_error({:s3_copy_status, 404}), do: {:error, :no_template_snapshot}
  # A retained version holding only a steal sentinel is a placeholder, not template bytes
  # (expert review 2026-08-01 #25) — same outcome as no snapshot at all: birth the shard empty
  # rather than fork a fabricated database.
  defp classify_fork_error(:no_source), do: {:error, :no_template_snapshot}
  defp classify_fork_error(reason), do: {:error, reason}

  # --- lease orchestration ---

  # Expert review 2026-10-12 #14 (the local-node form of efa1d05's #23): when the holder is THIS
  # node, `Shards.drain` stops the coordinator and the LB keeps routing the tenant here, so on a hot
  # tenant the next request re-opened the shard and re-took the lease before the conditional PUT
  # below, every attempt (a `{:retry, {:held, _}}` snooze of up to 60 s, then the same again). The
  # command poller closes `MigrationGate` for the remote form; do the same around the local drain,
  # and lift it on EVERY exit: the lease is ours (or the attempt is over) by then, and a lingering
  # gate would refuse the tenant for no reason. Keyed by the canonical id, like the gate's reader.
  #
  # THE GATE COVERS THE WHOLE DRAIN (expert review 2026-12-01 #18). It was closed with the default 3 s
  # TTL, but `Shards.drain/2` waits up to its drain timeout PLUS the exit grace for the coordinator to
  # stop, so on a slow flush the gate lapsed mid-drain and the hot tenant's next request re-opened the
  # shard and re-took the lease, the livelock the gate exists to prevent. Close it for the drain's
  # whole worst case, then re-close it for the short TTL once the drain returns `:ok`, so the acquire
  # that follows (a storage round trip) lands inside it: exactly the command poller's shape.
  defp with_lease(shard_id, token, fun, opts \\ []) do
    gate_id =
      case Fathom.ShardId.cast(shard_id) do
        {:ok, canonical} -> canonical
        :error -> shard_id
      end

    MigrationGate.close(gate_id, Shards.drain_worst_case_ms())

    try do
      drain_and_hold(shard_id, gate_id, token, fun, opts)
    after
      MigrationGate.open(gate_id)
    end
  end

  defp drain_and_hold(shard_id, gate_id, token, fun, opts) do
    case Shards.drain(shard_id) do
      :ok ->
        MigrationGate.close(gate_id)
        hold_lease(shard_id, token, fun, not Keyword.get(opts, :remote_drain, true))

      {:error, :busy} ->
        {:retry, :shard_busy}

      # The stop kept a local copy its flush could not make durable (expert review 2026-10-08 #4).
      # Migrating now would copy the STALE stored object. Try to make the copy durable (`flush/1`
      # re-opens and flushes it) and retry; the retry's drain then stops a clean coordinator. The
      # gate is lifted first: that re-open is ours, and a closed gate would refuse it forever.
      {:error, :unflushed_local_copy} ->
        MigrationGate.open(gate_id)
        _ = Shards.flush(shard_id)
        {:retry, :unflushed_local_copy}

      {:error, reason} ->
        {:error, {:drain_failed, reason}}
    end
  end

  # NEVER STEAL A DIRTY-RELEASE MARKER (expert review 2026-11-07 #22). Node K's drop flush failed
  # (an S3 outage, a corrupt tail, an ambiguous PUT), so `keep_local_release_lease` kept K's local
  # `.db` — holding writes the client was ACKED for but the store never received — and released the
  # lock as a DIRTY marker (`Storage.with_dirty_release/1`). Every other consumer of that marker
  # reads it (`RemoteFlush` fails closed); the migrator did not: a job landing on node M saw
  # `Shards.drain` find nothing (M has no local copy), `acquire_lease` stole the marker, the job
  # pulled the STALE stored object, replayed, flushed and cut over. K's next open read `:diverged`
  # and quarantined its acked writes to `.forked.<ts>`, and the tenant served the migrated stale
  # copy. `refuse_if_replica_ahead/2` does not help when the stored object is unstamped (a
  # migration/restore/fork product) or replication is off. A migration is a deliberate actor that
  # CAN read the marker, so it must: snooze `{:retry, :released_dirty}` (the job machinery already
  # tolerates it — `drain_and_hold` snoozes on `:unflushed_local_copy` the same way), and the
  # existing stall telemetry (`:migration_stalled`, `Migrator.status/0`'s `stalled`) makes a keeper
  # that never comes back visible.
  #
  # NOT capped into "proceed anyway after N snoozes", although the panel floated it: proceeding
  # decides to DISCARD the keeper's acked tail, which is a data-loss decision for the operator, not
  # a timer. The marker clears when anyone opens the shard (the keeper's reopen flushes its tail; a
  # peer's open overwrites it and loses the tail) — an operator who knows the keeper's disk is gone
  # opens the tenant once and the next retry proceeds. See docs/migration.md.
  #
  # Read immediately before the acquire, so a keeper that dirty-releases in the gap between the two
  # is still stolen: that window is one storage round trip wide, and closing it needs the acquire
  # itself to report the marker it stole (a `Storage` contract change on both backends).
  # `{:error, _}` (the lock cannot be read) snoozes, below.
  defp hold_lease(shard_id, token, fun, remote_drained?) do
    case Storage.released_dirty?(shard_id) do
      true ->
        Logger.info(
          "shard #{shard_id}: its lease was released DIRTY (a keeper node holds acked writes the " <>
            "store never received); not migrating over it"
        )

        {:retry, :released_dirty}

      # UNREADABLE IS NOT CLEAN (expert review 2026-12-01 #7). The marker check is the only thing
      # standing between a migration and a keeper's acked-but-unshipped tail, and a failed READ used
      # to fall through to the acquire, which reads the same lock a moment later and, when that read
      # lands, steals the very marker this one could not see: stale pull, replay, cutover, and the
      # keeper's reopen quarantines its acked writes. Fail closed: snooze like `:released_dirty`.
      {:error, reason} ->
        Logger.warning(
          "shard #{shard_id}: cannot read its lock to check for a dirty-release marker " <>
            "(#{inspect(reason)}); not migrating until it can be read"
        )

        {:retry, {:released_dirty_unknown, reason}}

      false ->
        acquire_and_hold(shard_id, token, fun, remote_drained?)
    end
  end

  defp acquire_and_hold(shard_id, token, fun, remote_drained?) do
    case Storage.acquire_lease(shard_id, owner(token), ttl()) do
      {:error, {:held, holder, _stealable_at}} ->
        # Expert review 2026-10-10 #3: `Shards.drain/2` above only sees THIS node's Registry, so a
        # coordinator on another node answered `:ok` and the lease then read `held` forever — a hot
        # shard (the one a rollout or emergency revert most needs) never migrated, since the
        # migrations queue runs on every node and each snoozed. Ask the holder's node to drain via
        # the existing Rebalancer command channel (Postgres-carried; no BEAM cluster), once, then
        # retry the acquire. Any failure falls back to the old `{:retry, {:held, _}}` snooze.
        case remote_holder_node(holder) do
          {:ok, holder_node} when not remote_drained? ->
            if remote_drain_viable?(holder) do
              case remote_drain(shard_id, holder_node) do
                :ok -> hold_lease(shard_id, token, fun, true)
                :error -> {:retry, {:held, holder}}
              end
            else
              {:retry, {:held, holder}}
            end

          _ ->
            {:retry, {:held, holder}}
        end

      {:ok, lease} ->
        # Keep the lock's TTL fresh for the whole (unbounded) copy so the #11 lock-TTL liveness
        # fallback keeps this no-heartbeat owner `:live` and a client checkout is refused instead
        # of stealing the shard mid-copy (finding #7). The pre-flush `fence/2` is the safety net if
        # a steal happens anyway.
        renewer = start_renewer(shard_id, lease)

        try do
          fun.(lease)
        after
          stop_renewer(renewer)

          # Keeps a takeover's lineage claim (expert review 2026-10-12 #3, `Storage.release_lease/3`).
          release_lease_retrying(shard_id, lease)
        end

      {:error, reason} ->
        {:error, {:lease_unavailable, reason}}
    end
  end

  # A coordinator's lease owner is `Heartbeat.owner/0` = "<node_key>#<incarnation>". A migrator's is
  # "migrator@…" (another operation: just wait). Our own node can't hold a coordinator here (the
  # local drain just ran). Like HandoffJob, this addresses the node KEY, which the CommandPoller
  # claims (expert review 2026-10-15 #17).
  defp remote_holder_node(holder) when is_binary(holder) do
    with false <- String.starts_with?(holder, "migrator@"),
         node_name when is_binary(node_name) <- Fathom.Rebalancer.owner_node_key(holder),
         true <- node_name != Fathom.Rebalancer.node_key() do
      {:ok, node_name}
    else
      _ -> :none
    end
  end

  defp remote_holder_node(_), do: :none

  # Expert review 2026-10-10 fix-review R3-1: `Commands.await/2` parks this Oban `:migrations` worker
  # for the whole await, so only ask when an answer is plausible. (a) `:command_poller` is off by
  # default — nothing would ever act on the command (the config is fleet-uniform: every node's
  # runtime.exs reads the same COMMAND_POLLER env). (b) The holder's HEARTBEAT must be live
  # (`lease_holder/1` = `{:held, _}` only for a live owner): a dead-but-still-leased node never
  # answers and its lock simply expires, which a snooze waits out for free. Otherwise ten such jobs
  # starved the queue it shares with the snapshot Schedule/Retention crons.
  defp remote_drain_viable?(holder) do
    Application.get_env(:fathom, :command_poller, false) == true and
      holder_heartbeat_fresh?(holder)
  end

  # `acquire_lease` reports `held` while EITHER the heartbeat or the lock TTL is live (#12), so a
  # crashed node still reads held until its lock TTL lapses. Only a genuinely fresh heartbeat means
  # a poller is running over there to answer.
  defp holder_heartbeat_fresh?(holder) do
    case Storage.read_heartbeat(holder) do
      {:ok, %{owner: ^holder, expires_at_ms: exp}} -> exp > Storage.now_ms()
      _ -> false
    end
  end

  defp remote_drain(shard_id, holder_node) do
    alias Fathom.Rebalancer.Commands

    with {:ok, cmd} <- Commands.issue(shard_id, holder_node, "drain_for_migration") do
      case Commands.await(cmd.id, timeout_ms: remote_drain_timeout_ms()) do
        {:ok, _} ->
          :ok

        {:error, reason} ->
          # Don't leave it pending for the holder to fire after we've given up.
          _ = Commands.cancel_if_pending(cmd.id, "migrator gave up: #{inspect(reason)}")
          :error
      end
    else
      _ -> :error
    end
  rescue
    _ -> :error
  end

  # SIZED TO THE HOLDER'S WORST CASE, not a few seconds (audit 2026-11-28 #12, completed by audit
  # 2026-11-30 #3). This was 5 s, then 13 s (a 1 s poll plus the 10 s connection-drain window), both below
  # what the holder can legitimately take: `Shards.drain/2` returns when the coordinator has EXITED, and
  # its `terminate/2` (flush settle, drop flush) adds up to ~30 s. A command stays `pending` while it
  # executes, so the give-up below cannot tell "not picked up" from "draining right now": it cancels a
  # drain already under way, the snoozed retry lands after the 3 s `MigrationGate` the drain closed, and
  # a hot tenant re-takes the lease, the livelock the gate exists to prevent. The wait is a poll plus the
  # poller's `task_timeout/0` (`drain_ms + 35 s`), the same budget `HandoffJob.drain_timeout/0` waits.
  # An explicit `:migration_remote_drain_ms` still wins.
  @doc false
  @spec remote_drain_timeout_ms() :: number()
  def remote_drain_timeout_ms do
    Application.get_env(:fathom, :migration_remote_drain_ms) ||
      Fathom.Rebalancer.CommandPoller.drain_await_ms()
  end

  # A linked process that renews the migrator lease every ttl/3. Unlinked + stopped in the
  # caller's `after`; if the migrator crashes the link tears the renewer down (no orphan). Only
  # `:superseded` stops the loop — the pre-flush `fence/2` is the last-resort fence.
  defp start_renewer(shard_id, lease) do
    ttl = ttl()
    interval = max(div(ttl, 3), 1)
    spawn_link(fn -> renew_loop(shard_id, lease, ttl, interval) end)
  end

  # Expert review 2026-07-14 #9: the loop must distinguish a TRANSIENT store blip
  # (`{:error, reason}` — a store hiccup: retry, don't fence) from real ownership loss
  # (`{:error, :superseded}` — a newer owner took over). It previously stopped on ANY
  # non-`{:ok,_}`, so a single S3 hiccup during a long (unbounded) copy silently ended
  # renewal — the lock's TTL then lapses and a client steals the shard MID-MIGRATION, the
  # exact failure the renewer exists to prevent. Mirror the coordinator's own renewal
  # (`Fathom.Shard`'s `:renew_lease` handler): continue on `{:ok, _}` AND on a transient
  # error, stop only on `:superseded`. The storage behaviour contract documents the same
  # "retry, don't fence" split (`Fathom.Shard.Storage.renew_lease/3`).
  defp renew_loop(shard_id, lease, ttl, interval) do
    receive do
      :stop -> :ok
    after
      interval ->
        # Renew the directory's `migrating_since` liveness stamp on the same cadence as the lease
        # (expert review 2026-07-18 #11), so a genuinely-running long copy isn't reclaimed as stale
        # mid-run. Best-effort: a Postgres blip must NEVER kill the renewer — that would lapse the
        # lease and let a client steal the shard mid-migration (the exact failure this loop exists to
        # prevent). A missed touch only risks one spurious reclaim, which re-enqueues the idempotent
        # copy. A no-op for a fork (not `migrating`).
        renew_migrating_stamp(shard_id)

        result =
          try do
            Storage.renew_lease(shard_id, lease, ttl)
          rescue
            # A raised store error is transient too — don't fence on an exception.
            e -> {:error, e}
          catch
            kind, reason -> {:error, {kind, reason}}
          end

        if renew_continue?(result) do
          # Thread the fresh lease on success; keep the prior lease on a transient retry
          # (its owner/epoch are unchanged — only the expiry lapsed, which the next renew
          # extends). Same as the coordinator's `%{state | lease: lease}` threading.
          next_lease =
            case result do
              {:ok, fresh} -> fresh
              {:error, _transient} -> lease
            end

          renew_loop(shard_id, next_lease, ttl, interval)
        else
          :ok
        end
    end
  end

  # The renew loop's continue/stop decision, split out so the transient-vs-superseded
  # distinction is testable without the loop's timing (expert review 2026-07-14 #9). Only a
  # `:superseded` (real ownership loss) stops renewal; `{:ok, _}` and every transient
  # `{:error, _}` keep it alive so a store blip can't lapse the migration lock.
  @doc false
  @spec renew_continue?({:ok, term()} | {:error, term()}) :: boolean()
  def renew_continue?({:error, :superseded}), do: false
  def renew_continue?({:ok, _}), do: true
  def renew_continue?({:error, _transient}), do: true

  # WAIT FOR THE RENEWER TO BE GONE (expert review 2026-12-01 #19). `:stop` was fire-and-forget and
  # the release followed at once; a renewer inside its `renew_lease` call (a network round trip) then
  # re-extended the lock AFTER the release, so the lock named `migrator@…` for another full TTL and
  # every peer, handoff and the next migration attempt read `held` for a lease nobody was using. The
  # wait is bounded (the call it may be inside is bounded by the store's own timeouts): past it the
  # renewer is killed, since a late renew is worse than none.
  @renewer_stop_wait_ms 10_000

  # Public for `Fathom.Tenants.fork_into_leased_dst/2`, which runs the same renewer shape (2026-12-04 #11).
  @doc false
  def stop_renewer(pid) do
    ref = Process.monitor(pid)
    Process.unlink(pid)
    send(pid, :stop)

    receive do
      {:DOWN, ^ref, :process, ^pid, _} -> :ok
    after
      @renewer_stop_wait_ms ->
        Process.exit(pid, :kill)

        receive do
          {:DOWN, ^ref, :process, ^pid, _} -> :ok
        end
    end
  end

  # A release that fails leaves the lock naming this migrator until its TTL lapses. Three tries, short
  # backoff: a store blip at the end of a long run must not cost every peer a TTL (expert review
  # 2026-12-01 #19). A raise is a failure too, and nothing here may mask the migration's own result.
  @release_attempts 3
  @doc false
  def release_lease_retrying(shard_id, lease, attempt \\ 1) do
    result =
      try do
        Storage.release_lease(shard_id, lease, lease[:claim])
      rescue
        e -> {:error, {:release_raised, Exception.message(e)}}
      catch
        :exit, reason -> {:error, {:release_exited, reason}}
      end

    case result do
      :ok ->
        :ok

      {:error, _reason} when attempt < @release_attempts ->
        Process.sleep(200 * attempt)
        release_lease_retrying(shard_id, lease, attempt + 1)

      {:error, reason} ->
        Logger.error(
          "shard #{shard_id}: releasing the migrator lease FAILED after #{@release_attempts} " <>
            "attempts (#{inspect(reason)}); the lock names this migrator until its TTL lapses"
        )

        :ok
    end
  end

  # Best-effort directory liveness touch (#11); see the call site in renew_loop/4. Swallows any
  # store/Repo error so the renewer keeps the lease alive regardless of Postgres reachability.
  defp renew_migrating_stamp(shard_id) do
    Directory.touch_migrating(shard_id)
    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  # Confirm we still own the shard right before a clobbering write (flush / restore / cutover).
  # `:superseded` ⇒ a newer owner took over ⇒ abort so we don't overwrite them (finding #7).
  defp fence(shard_id, lease) do
    case Storage.check_lease(shard_id, lease) do
      :ok -> :ok
      {:error, :superseded} -> {:error, :superseded}
      {:error, reason} -> {:error, {:fence_failed, reason}}
    end
  end

  # --- the migration ---

  defp do_run(shard_id, target, lease) do
    old = temp_path(shard_id, "old")
    new = temp_path(shard_id, "new")

    try do
      with {:ok, etag} <- pull_live(shard_id, old) do
        current = live_version(old)

        cond do
          # Crash-forward: the new version is already live; just finish the cutover.
          current == target ->
            finalize(shard_id, target)

          # The live file is AHEAD of the target (a stale sweep against a shard
          # something else already moved past): replaying target's statements over
          # a newer schema would corrupt it. Error out; nothing was touched.
          current > target ->
            ahead_of_target(shard_id, current)

          true ->
            case ledger_start(shard_id, old, current, target) do
              {:ok, start} ->
                migrate_from(shard_id, target, current, start, old, new, lease, etag)

              {:error, _} = err ->
                err
            end
        end
      end
    after
      drop_temp(old)
      drop_temp(new)
    end
  end

  # A FILE AHEAD OF THE TARGET (expert review 2026-10-15 #25). Used to be quarantined with no repair
  # path. When the file's version is a YANKED release (the compound event: a migration to it landed
  # in the yank's race window, the directory stamp lagging), the shard is not damaged — it is
  # stranded above HEAD, which the revert machinery already knows how to fix, but only for shards
  # whose DIRECTORY stamp says so. So make the directory truthful via the crash-forward `finalize/2`
  # (it also records the right retained version and stamps `last_active_at` past `cutover_at`, so the
  # write-age guard makes the revert need `force`, never discarding writes silently), and return
  # `:stranded_on_yanked` — the job cancels WITHOUT quarantining, and `revert_stranded/0` (hourly) or
  # an operator's `Migrator.revert(v, head, force: true)` now reaches the shard. Any other ahead
  # file (not a yanked release: a review-held version, or an unknown number) still errors as before:
  # replaying over a newer schema would corrupt it, and there is nothing safe to infer.
  defp ahead_of_target(shard_id, current) do
    if yanked_release?(current) do
      with :ok <- align_directory(shard_id, current) do
        {:error, {:stranded_on_yanked, current}}
      end
    else
      {:error, {:ahead_of_target, current}}
    end
  end

  defp yanked_release?(version) do
    match?(%Migrator.Release{yanked: true}, Repo.get_by(Migrator.Release, version: version))
  end

  defp align_directory(shard_id, current) do
    if current_version(shard_id) == current do
      :ok
    else
      with {:ok, _} <- finalize(shard_id, current), do: :ok
    end
  end

  # `current` is the FILE's label (what forward/9 retains and records); `start` is where the replay
  # chain begins — the same, unless the Django ledger proved the label is ahead of what was actually
  # applied (`ledger_start/4`), in which case the chain starts from the real version.
  defp migrate_from(shard_id, target, current, start, old, new, lease, etag) do
    # Round-2 #9: replay EVERY version from current+1 through target, in
    # order — capture records one fleet version per Django migration
    # transaction, so a cold-tail shard 2+ behind is routine, and jumping
    # straight to target applied only target's DDL: silent per-shard schema
    # corruption with all three version stamps agreeing. A missing/yanked
    # intermediate makes the chain unbuildable — error (the shard stays
    # untouched at its old version) rather than half-apply.
    # MARK FIRST, THEN READ THE CHAIN (expert review 2026-09-29 #12).
    #
    # The `attach_transform` / yank guards (fa2f8fa, `Migrator.refuse_if_migrating_below/1`)
    # count shards that are `migrating` below the version. The 2026-09-18 #11 pre-flight
    # moved the chain read to BEFORE the drain, the lease and a full S3 pull, and this path
    # REUSED that chain — so for the whole of that window the shard was still `active`, the
    # guards counted zero, an `attach_transform` landing there was accepted, and this shard
    # then replayed the chain WITHOUT it and cut over: a silently split fleet with all three
    # stamps agreeing, which is what 2026-09-18 #2 closed. With the mark first, a transform
    # attached before it is in the chain read below, and one attached after it is refused.
    # The guard's own count-then-insert is closed by row locks (b68b59d): the chain read below
    # takes FOR SHARE on the release rows, `attach_transform/2` takes FOR UPDATE before counting.
    #
    # REUSE the row `mark_migrating/1` returns instead of re-reading it (expert review
    # 2026-08-26 #28). `forward/9` needs the DIRECTORY's `schema_version` to report a
    # stamp divergence. `:error` degrades to 0: the value only drives a warning.
    #
    # A `:status_conflict` is NOT degraded to 0 any more (expert review 2026-09-29 #20): it
    # means the tenant was suspended or deleted after `run/3` looked, and the 2026-09-05 #11
    # guard on `mark_migrating` only helps if the caller stops. Before this, `forward/9` went
    # on to retain, copy and flush over the object, and only the cutover refused.
    # `current` (the FILE version) is what forward/9 retains; record it now, before the
    # retain and the flush, so a crash before cutover leaves the intent durable (#27).
    mark = Directory.mark_migrating(shard_id, current)

    prev =
      case mark do
        {:ok, %{schema_version: v}} -> v
        _ -> 0
      end

    chain_result =
      case mark do
        {:error, :status_conflict} -> {:error, {:not_active, :status_conflict}}
        _ -> statement_chain(start, target)
      end

    case chain_result do
      {:ok, chain} ->
        forward(shard_id, target, current, prev, chain, old, new, lease, etag)

      # The tenant left `active` under us — nothing was marked, nothing to undo.
      {:error, {:not_active, _}} = err ->
        err

      # The chain became unbuildable between the pre-flight and here (a yank landed).
      # Leave the shard's status as it was (#23): `unmark_migrating/1` is conditional on the
      # row still being `migrating`, so it cannot resurrect a suspended or deleted tenant.
      {:error, _} = err ->
        _ = Directory.unmark_migrating(shard_id)
        err
    end
  end

  # THE LEDGER LEG OF THE VERSION STAMP, before anything is touched (admin follow-up 2026-10-01).
  # `Fathom.Migrator.Ledger` reads `django_migrations` by NAME and says whether the file's label is
  # what Django actually applied:
  #
  #   * consistent ⇒ replay from the label, as always;
  #   * provably BEHIND the label at exactly one earlier version ⇒ replay from THAT version, in
  #     order. Re-applying only the "missing" migrations on top of later ones would run DDL out of
  #     order; replaying from the real version runs it in the order it was authored, and each step
  #     is its own transaction on a temp copy, so DDL that turns out to be present already fails
  #     the step and publishes nothing;
  #   * anything else ⇒ refuse. Extra or unknown migrations, a partially applied release, or an
  #     ambiguous history cannot be repaired by a machine. Recorded on the row
  #     (`last_verify_status`) so `count_stamp_drift/0` and the API see it; the job quarantines.
  #
  # `:migration_ledger_check` is `:enforce` (default), `:warn` (log a mismatch and migrate from the
  # label anyway — the escape hatch for a fleet with known legacy drift) or `:off`.
  defp ledger_start(shard_id, old, current, target) do
    case ledger_mode() do
      :off ->
        {:ok, current}

      mode ->
        case Ledger.check_file(old) do
          {_label, :ok} ->
            {:ok, current}

          {_label, {:behind, k}} ->
            Logger.warning(
              "shard #{shard_id}: file says v#{current} but django_migrations was applied only " <>
                "through v#{k}; replaying v#{k + 1}..v#{target} in order from the real version"
            )

            :telemetry.execute([:fathom, :migrator, :ledger], %{count: 1}, %{result: :repaired})
            {:ok, k}

          {_label, {:mismatch, detail}} ->
            ledger_mismatch(shard_id, mode, current, detail, :before)
        end
    end
  end

  # The same check on the PRODUCT, beside `verify_migrated/2`: after the replay the ledger must be
  # exactly the target's. A replay that wrote the wrong bookkeeping rows is caught here, before the
  # flush publishes it.
  defp verify_ledger(shard_id, path, target) do
    case ledger_mode() do
      :off ->
        :ok

      mode ->
        case Ledger.check_file(path) do
          {^target, :ok} ->
            :ok

          {label, verdict} ->
            detail = %{label: label, verdict: verdict}

            with {:ok, _} <- ledger_mismatch(shard_id, mode, target, detail, :after),
                 do: :ok
        end
    end
  end

  defp ledger_mismatch(shard_id, :warn, version, detail, phase) do
    Logger.warning(
      "shard #{shard_id}: django_migrations disagrees with v#{version} (#{phase} the replay, " <>
        "#{inspect(detail)}); migrating anyway because :migration_ledger_check is :warn"
    )

    :telemetry.execute([:fathom, :migrator, :ledger], %{count: 1}, %{result: :warned})
    {:ok, version}
  end

  defp ledger_mismatch(shard_id, _enforce, version, detail, phase) do
    Logger.error(
      "shard #{shard_id}: django_migrations disagrees with v#{version} (#{phase} the replay, " <>
        "#{inspect(detail)}); refusing the migration — the shard stays on its current version"
    )

    _ = Directory.record_verification(shard_id, "ledger_mismatch")
    :telemetry.execute([:fathom, :migrator, :ledger], %{count: 1}, %{result: :refused})
    {:error, {:ledger_mismatch, detail}}
  end

  defp ledger_mode,
    do: Application.get_env(:fathom, :migration_ledger_check, :enforce)

  @doc false
  # Whether a shard stamped `current` has a buildable chain to `target`: exactly `run/3`'s pre-flight
  # answer, which depends on the release rows and the two versions and on nothing about the shard.
  # The rollout uses it to leave unbuildable versions out of its selection (audit 2026-11-22 #14).
  @spec chain_buildable?(non_neg_integer(), non_neg_integer()) :: boolean()
  #
  # A shard stranded ON a yanked version whose successor was captured without it is unbuildable too
  # (expert review 2026-12-01 #11): `run/3` refuses it with `:stranded_on_yanked`, so the rollout must
  # not keep offering it.
  def chain_buildable?(current, target),
    do:
      not Migrator.stranded_on_yanked?(current, target) and
        match?({:ok, _}, statement_chain(current, target))

  defp statement_chain(current, target) do
    versions = Enum.to_list((current + 1)..target//1)

    # ONE query for the whole chain, not one per version (expert review 2026-08-26 #22). The loop
    # below is unchanged in behaviour: `statement_steps/1` OMITS a version that is unreleased,
    # yanked, or still `requires_review` — exactly the versions `statement_step/1` returned `nil`
    # for — so the first such version still halts the chain with `{:unknown_version, v}` and the
    # shard is left untouched. Ascending order matters: the error must name the FIRST unavailable
    # version, which is what `shard_migration_job.ex` reports.
    #
    # statement_pairs, not statements: the replay has to BIND Django's parameter values, which
    # statement text alone discards. And a version's per-shard transform (#26) travels with its
    # DDL so `Copy.migrate_chain/4` can run it in the same transaction.
    steps = Migrator.statement_steps(versions)

    # A yanked version the template was provably walked back from before the next capture is
    # SKIPPED rather than halting the chain (expert review 2026-09-29 #16) — see
    # `Migrator.skippable_yanked/2` for why that is decidable and when it is not. Every other
    # unavailable version still halts, exactly as before. Queried ONLY when the chain has a hole, so
    # the healthy path keeps its constant query count (the 2026-08-26 #22 N+1 test pins it).
    skip =
      if map_size(steps) == length(versions),
        do: MapSet.new(),
        else: Migrator.skippable_yanked(current, target)

    Enum.reduce_while(versions, {:ok, []}, fn v, {:ok, acc} ->
      case Map.fetch(steps, v) do
        {:ok, {pairs, transform}} ->
          {:cont, {:ok, [{v, pairs, transform} | acc]}}

        :error ->
          if v in skip, do: {:cont, {:ok, acc}}, else: {:halt, {:error, {:unknown_version, v}}}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, Enum.reverse(acc)}
      {:error, _} = error -> error
    end
  end

  # NEVER CREATE A COPY OF A DELETED TENANT (expert review 2026-09-29 #20, the purge half).
  #
  # `run/3` refuses a tenant that is not active, and `mark_migrating` refuses one that left active
  # after `run/3` looked — but a job ALREADY past both keeps going, and `retain` is an unconditional
  # server-side copy to `<shard>@v`. A delete tombstones the tenant synchronously and purges storage
  # later (`DeleteJob`); a retain landing between purge's LIST and its DELETEs creates an object the
  # purge never saw and nothing will ever retire — a full copy of an erased tenant.
  #
  # The tombstone is always written BEFORE the purge starts, so checking it here, immediately before
  # the copy, refuses every retain that could land inside a purge except one whose check itself
  # predates the tombstone — a single S3 round trip that would have to span the delete call, the
  # job pickup and the purge's LIST. `Tenants.purge/1` sweeps a second time after writing its marker
  # for that remainder. The answer reuses `{:not_active, "deleted"}` so both jobs cancel it the way
  # they cancel a tenant `run/3` refused, without `mark_failed` overwriting the deleted status.
  # Covers the REVERT path too: it stays unguarded for a SUSPENDED tenant (an operator's restore),
  # but reverting a deleted one is never meaningful and its retain is the same leak.
  defp retain_unless_deleted(shard_id, version) do
    if Fathom.Tenants.Tombstones.tombstoned?(shard_id),
      do: {:error, {:not_active, "deleted"}},
      else: Storage.retain(shard_id, version)
  end

  defp forward(shard_id, target, current, prev, chain, old, new, lease, expected_etag) do
    # `current` is the FILE's version (`PRAGMA user_version`, read by `do_run/3`), which is what
    # the bytes we are about to retain actually are. `prev` is the DIRECTORY's stamp, kept only to
    # report a divergence (expert review 2026-08-24 #22).
    #
    # These used to be conflated: `Storage.retain(shard_id, prev)` copies the LIVE OBJECT — at file
    # version `current` — to `<shard>@prev`. When the two stamps disagree the retained object is
    # MISLABELLED, and `Storage.retain/2` overwrites any existing `<shard>@prev` unconditionally.
    #
    # The skew is reachable without anything exotic: a flush landing while
    # `cutover_with_retirement/3`'s Postgres transaction failed leaves file=v2 / directory=v1, and
    # if HEAD has since moved to v3 the next job takes THIS branch (not the crash-forward
    # `finalize/2` one) and writes v2 bytes into `<shard>@1`. A Postgres PITR produces the same skew
    # fleet-wide. A later `revert(3, 1)` then restores v2 bytes and stamps `schema_version = 1`, so
    # the tenant runs a v2 schema with a v1 directory stamp and v2 rows in `django_migrations` —
    # a three-way divergence the operator believes was undone. Silent, because the forward path
    # self-corrects by re-reading the file.
    if prev != current do
      Logger.warning(
        "shard #{shard_id}: directory says v#{prev} but the FILE is v#{current}; retaining and " <>
          "retiring against the file, which is what the bytes are. The directory stamp is stale — " <>
          "a failed cutover transaction or a Postgres PITR does this; run " <>
          "`mix fathom.directory` to reconcile."
      )
    end

    # shard_id is threaded so a version's per-shard transform (#26) knows whose data it is
    # backfilling. Passed for every migration, not only transform-carrying ones — the chain is
    # built from release rows, so which steps carry a transform is not knowable here.
    with :ok <- Copy.migrate_chain(old, new, chain, shard_id: shard_id),
         # VALIDATE THE PRODUCT BEFORE IT BECOMES THE TENANT'S TRUTH (expert review 2026-08-26 #8).
         #
         # This was the only durable-object producer in the system that did not check what it was
         # about to publish. Every other one does: the coordinator's periodic flush gates on
         # `quick_check` of the live file, the GDPR export refuses `{:corrupt_export, _}`, and the
         # restore drill verifies twice. `docs/migration.md`'s step 3 already SAYS "Validate, then
         # `Fathom.Directory.cutover/2` flips the shard's pointer" — the validate was missing.
         #
         # `Storage.pull/2` verifies Content-MD5/etag, so TRANSPORT corruption was caught; a logical
         # SQLite corruption already present in the source object was not. This path copies it
         # forward AND advances all three version stamps to say the shard is healthy at HEAD — the
         # divergence class `count_stamp_drift/0` exists to surface, arrived at through the forward
         # path rather than a PITR.
         #
         # The `VACUUM INTO` caveat AGENTS.md records does NOT apply here, and that is why this
         # check is worth having: the flush path's temp is a VACUUM product, which rewrites every
         # page and so repairs the page-level corruption a gate would look for. `Copy.copy_file/2`
         # is a plain `File.cp`, so `new` is a byte copy of the pulled source and `quick_check` on
         # it is meaningful. (`quick_check` still cannot see an index that disagrees with its table;
         # VACUUM copies such an index verbatim too — expert review 2026-10-15 #11.)
         #
         # Placed BEFORE `fence/2` and the flush, so a failure leaves the shard untouched at its old
         # version and the job retries — rather than after, where it would be reporting on bytes
         # already published.
         :ok <- verify_migrated(shard_id, new),
         :ok <- verify_ledger(shard_id, new, target),
         # RETAIN ONLY ONCE THE PRODUCT IS KNOWN GOOD (expert review 2026-11-07 #55). This was the
         # FIRST step of the chain — a server-side copy of the WHOLE object to `<shard>@current` —
         # ahead of the replay, `verify_migrated` and `verify_ledger`, the steps that decide whether
         # there will be a flush at all. A deterministic per-tenant failure (a foreign-key orphan, a
         # table the tenant already has, a transform error) therefore paid one full copy per attempt
         # (the job retries 5 times) and left an `@current` object nothing ever scheduled for
         # retirement: the retirement outbox is written only by a SUCCESSFUL cutover. It still
         # precedes the fence and the flush, and still follows the tombstone check it contains, so
         # the retained bytes are the live object the migrator has held the lease on since the pull
         # (a steal in between is caught by the fence and by the If-Match flush; the retained copy
         # of a stealer's bytes would be overwritten by the next attempt's retain). The crash-forward
         # machinery does not need the early retain: `mark_migrating/2` already wrote
         # `retaining_version` before this chain and `finalize/2` reads that intent.
         :ok <- retain_unless_deleted(shard_id, current),
         # Self-fence right before the clobbering flush: if we were superseded during the (long)
         # copy, abort instead of overwriting the new owner's object (finding #7).
         :ok <- fence(shard_id, lease),
         # The data flush itself is If-Match-fenced on the live object's etag at pull
         # time (round-2 expert review #5): the read-only `fence/2` above only proves the
         # LOCK is ours at THIS instant, but the migrator can then stall (the renewer loop
         # merely stops on failure) and a coordinator can steal + flush new bytes before
         # this PUT lands. An unconditional PUT would clobber the new owner's object with
         # a migrated copy of the OLD lineage, with zero error signal. If-Match turns that
         # into a 412 → :superseded, and the job retries from a fresh pull.
         {:ok, _new_etag, _carried} <- flush_fenced(shard_id, new, expected_etag),
         {:ok, _} <- cutover_with_retirement(shard_id, target, current) do
      Logger.info("shard #{shard_id}: migrated v#{current} -> v#{target}")
      {:ok, %{from: current, to: target}}
    else
      # `mark_migrating/1` runs just before this chain and had no counterpart, so a failure anywhere
      # in it left the row `migrating` forever. Every laggard/reconcile query filters
      # `status == "active"`, so the shard went invisible to every sweep until the hourly
      # `reclaim_stuck_migrating` picked it up — it self-healed an hour late instead of immediately.
      # Observed as `home-00001: v=0 status=migrating` after a replay hit "table already exists".
      #
      # Nothing was applied (the copy is to a temp file and the replay is one transaction), so the
      # shard really is back at its previous version and `active` is the truthful status.
      # `unmark_migrating/1` is conditional on the row still being `migrating`, so this cannot
      # resurrect a tenant deleted mid-copy or clobber a `migration_failed` quarantine.
      error ->
        _ = Directory.unmark_migrating(shard_id)
        error
    end
  end

  # Storage.flush/3 returns {:ok, etag, carried_lineage} | {:error, :superseded} | {:error, reason};
  # normalize into the with-chain (a bare :superseded aborts the migration cleanly). The third
  # element (expert review 2026-08-26 #33) is the object's lineage metadata and is discarded here:
  # only the shard COORDINATOR caches it, because only it holds the lease that makes the cache
  # sound. A migration copy is a one-off write.
  defp flush_fenced(shard_id, path, expected_etag) do
    Storage.flush(shard_id, path, expected_etag)
  end

  defp finalize(shard_id, target) do
    prev = retained_version_for_finalize(shard_id, target)

    # The target bytes have been live since the earlier attempt's flush, not since now — so the
    # stamp must not hide writes made on them in between (expert review 2026-10-08 #14).
    with {:ok, _} <- cutover_with_retirement(shard_id, target, prev, used_since_live: true) do
      {:ok, %{from: prev, to: target}}
    end
  end

  # finalize/2 is the CRASH-FORWARD path: a prior attempt flushed `target` and died before cutover,
  # so the DIRECTORY stamp never advanced and cannot say what that attempt RETAINED (expert review
  # 2026-09-05 #18). current_version/1 (the stale stamp) would name an object that is gone or holds
  # PRE-retained bytes, so cutover_with_retirement would record a `retained_version` a later revert
  # restores from — landing the tenant on an OLDER generation and silently discarding a version's
  # writes, while the correct backup sits ORPHANED in storage. forward/9 was already fixed (#22) to
  # retain and record against the FILE version; this makes the crash-forward path agree by asking
  # STORAGE what it actually holds: the highest retained `<shard>@v` below target (Storage.retain
  # overwrites <shard>@current and retirement deletes superseded ones, so the highest present @v is
  # the prior attempt's retained object). Fall back to the directory stamp only when no retained
  # object is present at all.
  #
  # THE RECORDED INTENT WINS (expert review 2026-09-29 #27). The storage heuristic above cannot tell
  # a prior attempt's `@N-1` from a revert's leftover `@N` backup (both are real `<shard>@v` objects),
  # so after a revert + a crashed N-1 → N+1 migration it picked the stale `@N`, recorded it and
  # scheduled its retirement, orphaning the real backup. `mark_migrating/2` now writes
  # `retaining_version` before the retain + flush; it is only absent for a row from before that
  # column, which keeps the heuristic as the fallback.
  defp retained_version_for_finalize(shard_id, target) when target > 0 do
    case Directory.get(shard_id) do
      {:ok, %{retaining_version: v}} when is_integer(v) and v < target -> v
      _ -> retained_version_from_storage(shard_id, target)
    end
  end

  defp retained_version_for_finalize(shard_id, _target), do: current_version(shard_id)

  defp retained_version_from_storage(shard_id, target) do
    Enum.find(
      (target - 1)..0//-1,
      current_version(shard_id),
      &Storage.version_present?(shard_id, &1)
    )
  end

  # The retirement outbox (expert review 2026-07-18 #5): cut the directory over to `cutover_to` AND
  # enqueue the retention deletion of `retire_version`'s `@version` object in ONE Postgres
  # transaction. Committed together, so a Postgres blip can never leave a shard cut over with its old
  # version's object never scheduled for deletion (previously the enqueue was a separate Oban.insert
  # in the job's perform — a blip there crashed the job, and its retry short-circuited on the
  # already-landed cutover to a bare `:ok` that skipped the enqueue, leaking the object indefinitely
  # with no self-heal). On failure NEITHER lands and the job retries the cutover.
  # `retire_version` is BOTH the version whose retirement is scheduled and the version now retained
  # — they are the same object, `<shard>@<retire_version>`, and recording it is what lets a fleet
  # revert know whether a shard can reach the requested target at all (expert review 2026-08-24
  # #16b). Written inside this transaction rather than beside it for the same reason the retirement
  # is: a `retained_version` that outlived a rolled-back cutover would point a revert at an object
  # the shard does not have.
  defp cutover_with_retirement(shard_id, cutover_to, retire_version, opts \\ []) do
    Repo.transaction(fn ->
      # An OLDER pending retirement of the same `@retire_version` (re-armed by `RetirementJob` after a
      # revert guard, or left from an earlier cycle) would fire before the fresh one and drop the
      # backup this cutover just retained: one live retirement per (shard, version) (audit 2026-11-22 #21).
      _ = RetirementJob.cancel_pending(shard_id, retire_version)

      with {:ok, row} <- Directory.cutover(shard_id, cutover_to, retire_version, opts),
           {:ok, _job} <- Oban.insert(RetirementJob.schedule_changeset(shard_id, retire_version)) do
        row
      else
        {:error, reason} -> Repo.rollback(reason)
      end
    end)
  end

  # --- helpers ---

  # A2 PEER RECOVERY GUARD (expert review 2026-10-15 #2, user decision Q2 = A). When the owner died
  # with an acked-but-unflushed tail, followers hold a replica FRESHER than the stored object, and
  # only a client cold open promotes it (`PromoteOnOpen`). `pull_live/2` goes straight to
  # `Storage.pull`, so a migration/revert reaching such a shard first would transform the STALE
  # object and flush it, and — the flush carrying no position stamp — no replica could ever override
  # it again: the acked tail is gone for good. So, holding the lease and before reading the object,
  # ask the cold-open predicate (read-only) and, when a replica may be ahead or the question can't
  # be answered, DEFER: the job snoozes and the next client cold-open runs the one tested promote
  # (the coordinator's flush then re-stamps, after which this check is a clean `:no`).
  #
  # NOT done here: promoting in place (Q2 = B, rejected: a second A2 writer). NOT keyed on
  # `Fleet.replicating?/0`: that is the SHIP gate; the predicate is the receive side's (a Follower
  # running and promote-on-open enabled), exactly what decides whether a client open would promote.
  # Gated off, it answers `:no` and this is a no-op, so single-node and replication-off fleets never
  # snooze here.
  defp refuse_if_replica_ahead(shard_id, lease) do
    case PromoteOnOpen.replica_ahead?(shard_id, Storage.floor_owners(lease)) do
      :no ->
        :ok

      :ahead ->
        Logger.warning(
          "shard #{shard_id}: a replica is ahead of the stored object; deferring the migration " <>
            "so a client cold open promotes it first"
        )

        {:retry, :replica_ahead}

      {:unknown, reason} ->
        {:retry, {:replica_check_unresolved, reason}}
    end
  end

  defp pull_live(shard_id, path) do
    # Keep the object etag (round-2 expert review #5): the forward flush If-Matches it so
    # a steal that lands between pull and flush is caught instead of clobbered.
    case Storage.pull(shard_id, path) do
      # The File.exists? guard already made this site safe against the #24 sentinel; the
      # explicit `{:absent, _}` now says so in the contract rather than by accident.
      {:ok, etag} -> if File.exists?(path), do: {:ok, etag}, else: {:error, :no_live_object}
      {:absent, _} -> {:error, :no_live_object}
      error -> error
    end
  end

  # Gated by the same `:verify_flush_integrity` switch as the coordinator's flush, so a deployment
  # that has deliberately turned page verification off is not silently opted back in on this path.
  #
  # Classifies with the coordinator's own `classify_integrity_failure/1` so "I could not check it"
  # is not reported as "it is corrupt": an open failure under fd pressure, a `:busy`, or a
  # `:query_timeout` on a large `quick_check` all used to take the corruption branch elsewhere and
  # the same distinction matters here. Both verdicts abort the migration, so the shard stays at its
  # old version either way; what differs is whether an operator is told the data is bad.
  defp verify_migrated(shard_id, path) do
    if Application.get_env(:fathom, :verify_flush_integrity, true) do
      # Whole-file `quick_check` on one dirty-IO thread: take a background-scan permit
      # (expert review 2026-10-29 #3). Busy is NOT corruption: it is passed through untouched so the
      # job snoozes (`ShardMigrationJob.transient?/1`) instead of logging a corrupt-copy error.
      case BackgroundScanGate.with_permit(fn -> Fathom.Shard.verify_integrity(path) end) do
        :ok ->
          :ok

        {:error, :background_scan_busy} = busy ->
          busy

        {:error, reason} ->
          Logger.error(
            "shard #{shard_id}: the MIGRATED copy failed quick_check (#{inspect(reason)}); " <>
              "refusing the cutover so the shard stays at its current version and the last good " <>
              "stored object remains authoritative"
          )

          {:error, {:migrated_copy_corrupt, reason}}
      end
    else
      :ok
    end
  end

  defp current_version(shard_id) do
    case Directory.get(shard_id) do
      {:ok, %{schema_version: v}} -> v
      :error -> 0
    end
  end

  # The live version plus its last-active/cutover timestamps (captured before a revert's
  # cutover overwrites them), for the revert backup, force-guard, and write-age warning.
  defp current_state(shard_id) do
    case Directory.get(shard_id) do
      {:ok, %{schema_version: v, last_active_at: la, cutover_at: co}} -> {v, la, co}
      :error -> {0, nil, nil}
    end
  end

  defp live_version(path) do
    {:ok, conn} = Connection.open(path)

    version =
      case Connection.query(conn, "PRAGMA user_version", []) do
        {:ok, %{rows: [[n]]}} -> n
        _ -> 0
      end

    Connection.close(conn)
    version
  end

  # Synchronous recorder flush, tolerant of the recorder being down (a control-plane
  # blip must not turn a revert into a crash — the guard then just sees the directory
  # as-is, no worse than before).
  #
  # Returns `:ok` or `:unknown` (expert review 2026-10-12 #35): a flush that timed out or hit a
  # down Recorder means the guard's inputs may lag the tenant's real activity, so the caller must
  # treat the write-age as UNKNOWN (refuse an unforced revert) rather than read a stale row.
  defp flush_recorder do
    _ = Fathom.Directory.Recorder.flush()
    :ok
  catch
    :exit, _ -> :unknown
  end

  # The guard's inputs, read AFTER a recorder flush; an unconfirmed flush blanks `last_active` so
  # `write_age_guard/4` fails closed with `:unknown_write_age`.
  defp guard_inputs(shard_id) do
    flushed = flush_recorder()
    {current, last_active, cutover_at} = current_state(shard_id)
    {current, if(flushed == :ok, do: last_active), cutover_at}
  end

  # THE WRITE-AGE GUARD ONLY SEES THE LIVE VERSION'S CUTOVER (expert review 2026-12-01 #5). A
  # non-adjacent fleet revert, `revert(3, 1)` on a shard that went 1 -> 2 -> 3, restores `<shard>@1`:
  # `landing_version/2` falls through to the requested version because the retained version (2) is
  # ABOVE it. Every write made while the shard sat on v2 is then discarded, and the guard says nothing:
  # it compares `last_active_at` with the v3 cutover, and a shard that was quiet since migrating to v3
  # passes. The warning even names the wrong object (`@3`, where the v2-era rows are in `@2`, which
  # retires on its own schedule), and `revert/3` yanks only `from_version`, so HEAD ends at v2 and the
  # rollout migrates the reverted shard straight back without those rows.
  #
  # The signal is already in the row: `retained_version` is the version this shard was on BEFORE its
  # last cutover, so a retained version strictly between the target and the live one means the restore
  # source skips a version the shard really lived on. Refused unless forced, per shard (the panel's
  # alternative, refusing the whole fleet call whenever a live release lies in between, blocks shards
  # it would not harm). NOT refused: a chain-jumper (retained BELOW the target: it never lived on the
  # skipped versions), a NULL retained version (unknowable, left to the existing paths), and a shard
  # already at or below the target (the completed-revert no-op the 1e075bb2 retry relies on).
  #
  # THE RETAINED VERSION MAY ALSO BE ABOVE THE LIVE ONE (2026-12-04 review #2). A revert's own cutover
  # records the version it left (`revert(3, 2)` on 1 -> 2 -> 3 leaves live = 2, retained = 3) and stamps
  # `last_active_at == cutover_at`, yet the live bytes are the old `@2` copy and still hold every write
  # made between the 1 -> 2 and 2 -> 3 cutovers. The next `revert(2, 1)` (the obvious way to step back
  # one version at a time after `revert(3, 1)` was refused) used to pass every check, the write-age guard
  # included, and discarded them unforced. A retained version above BOTH the target and the live version
  # is exactly that state (a forward cutover always records one below the live version). Given
  # `live > to`, "a retained version above the target, other than the live one" covers both cases:
  # below the live version (the 2026-12-01 #5 skip) and above it (this one).
  defp intermediate_guard(_shard_id, _to_version, true), do: :ok

  defp intermediate_guard(shard_id, to_version, false) do
    case Directory.get(shard_id) do
      {:ok, %{schema_version: live, retained_version: retained}}
      when is_integer(retained) and live > to_version and retained > to_version and
             retained != live ->
        {:error,
         {:intermediate_writes_discarded,
          %{
            shard_id: shard_id,
            live_version: live,
            retained_version: retained,
            to_version: to_version
          }}}

      _ ->
        :ok
    end
  end

  # Pre-flight for `revert/4` (expert review 2026-10-12 #13): the write-age guard's inputs all come
  # from the directory row, so a refusal needs no lease. Evaluated before `with_lease`, an unforced
  # revert of a shard that has been used since cutover no longer drains it, takes its lease and
  # pulls it before refusing (hourly, for every stranded shard, via `revert_stranded`). The
  # under-lease re-check in `do_revert/9` stays: the row can change between here and the lease.
  # A row already at `to_version` is the completed-revert no-op (a crashed-after-cutover retry);
  # it must still answer `:ok`, not be refused for activity that followed the revert.
  # Cost: a crash-forward retry (live already restored, directory still at the old version) whose
  # shard saw traffic since is refused here, where the in-lease path would finish it; force: true
  # finishes it, and that state needs a crash between restore and cutover.
  defp preflight_write_age(_shard_id, _to_version, true), do: :ok

  # NO Recorder flush here (expert review 2026-10-13 #39): the pre-flight used to flush too, so every
  # RevertJob flushed the Recorder (a synchronous Postgres write over an unbounded buffer) twice, once
  # here and once in `revert_under_lease/4`. An unflushed touch can only make this read OLDER than the
  # truth, i.e. it under-refuses, which is the documented safe direction: a stranded shard touched in
  # the last ~1 s is drained and then refused by the in-lease re-check, which flushes and is
  # authoritative. The pre-flight is an optimisation to refuse early, not the gate.
  defp preflight_write_age(shard_id, to_version, false) do
    case current_state(shard_id) do
      {^to_version, _, _} ->
        :ok

      {_current, last_active, cutover_at} ->
        write_age_guard(shard_id, last_active, cutover_at, false)
    end
  end

  # Per-operation lease owner so a forward and a revert on the same shard can't be merged by the
  # same-owner reclaim branch (finding #9) — the loser sees a foreign owner, gets {:held}, and
  # snoozes/retries after the winner releases.
  defp owner(token), do: "migrator@#{node()}@#{token}"
  defp ttl, do: Fathom.Shard.Storage.lease_ttl_ms()

  # A fresh operation token when the caller has no stable id (the direct lazy-migrate path); Oban
  # workers pass `job.id` instead so a snoozed/retried job reclaims its own lock.
  @doc false
  def make_token, do: System.unique_integer([:positive])

  defp temp_path(shard_id, suffix) do
    # Under the reaper-swept scratch dir (expert review 2026-10-12 #17).
    Path.join(
      Fathom.Shard.TempReaper.scratch_dir(),
      "#{shard_id}-#{suffix}-#{System.unique_integer([:positive])}.db"
    )
  end

  defp drop_temp(path), do: Fathom.FS.rm_db(path)
end
