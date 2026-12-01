defmodule Fathom.Migrator.ShardMigrationJob do
  @moduledoc """
  Oban worker that migrates one shard to a target version — a thin wrapper over
  `Fathom.Migrator.ShardMigration.run/2`.

  Unique per `shard_id` (so the lazy path and the sweep never migrate the same
  shard twice at once). The retained old version's `Fathom.Migrator.RetirementJob`
  is enqueued by the migration's cutover ATOMICALLY (the outbox, expert review
  2026-07-18 #5 — see `ShardMigration.cutover_with_retirement/3`), not here, so a
  Postgres blip can't leave a cut-over shard with an unscheduled retirement. A
  `{:retry, ...}` (shard busy / lease held) snoozes; an `{:error, ...}` retries
  with Oban's backoff and, once attempts are exhausted, quarantines the shard
  (`Directory.mark_failed/1`) so the rest of the rollout keeps converging.
  """
  use Oban.Worker,
    queue: :migrations,
    max_attempts: 5,
    unique: [
      keys: [:shard_id],
      # `period: :infinity` is NOT the default and its absence was a real hole (expert review
      # 2026-08-24 #23). A keyword list here MERGES into Oban's @unique_defaults, which sets
      # `period: 60` — only the bare `unique: true` gets `:infinity`. So dedup applied only
      # against jobs inserted in the last SIXTY SECONDS, while every long-lived state this worker
      # reaches is far longer: the snooze backoff caps at 60 s with jobs documented reaching
      # attempt 122, `:migration_stall_after_ms` is 10 minutes, and Lifeline's `rescue_after` is
      # asserted to be at least 60 MINUTES (see oban_config_test.exs) — and a row stranded in
      # `:executing` is by definition older than that when Lifeline finds it.
      #
      # Safe BECAUSE `:completed` is deliberately absent from the states below: an infinite period
      # blocks re-enqueue only while a job for that shard is genuinely pending, never forever after
      # one finishes. The panel's caution was `:suspended` — a permanently suspended job does block
      # indefinitely, which is the intended reading (a suspended job for that shard still exists).
      period: :infinity,
      states: [:scheduled, :available, :executing, :retryable, :suspended]
    ]

  require Logger

  alias Fathom.Directory
  alias Fathom.Migrator.ShardMigration
  @snooze_seconds 5

  # A snooze does NOT burn an attempt — Oban raises `max_attempts` alongside `attempt` — so a job
  # that can never acquire its lease retries forever in `scheduled` with an EMPTY `errors` array,
  # `failed: 0`, no quarantine, and nothing logged above `[info]`. Observed at attempt 122/127 while
  # a tenant sat permanently unmigratable (the 2026-08-04 rig straggler): the shard that could not
  # make progress for twenty minutes was indistinguishable from one about to succeed on its next
  # tick, and the deploy gate simply never converged with no explanation anywhere.
  #
  # Retrying forever is the RIGHT behaviour and is deliberately kept: `{:retry, _}` means busy or
  # lease-held, both of which legitimately clear, and cancelling would leave the shard behind
  # permanently even after the cause went away. What was wrong is that it was silent and unpaced.
  # So: back the interval off, and escalate past a stall threshold — the same shape as the
  # coordinator's consecutive-flush-failure escalation (`Fathom.Shard`'s `flush_failures`).
  @max_snooze_seconds 60
  @default_stall_after_ms :timer.minutes(10)

  # Bound the run under Lifeline's `rescue_after` (config.exs, 60 min) so a wedged job ends instead
  # of being rescued while its process is still alive (expert review 2026-10-13 #6). Oban's default
  # is :infinity. Pinned by test/fathom/oban_worker_timeout_test.exs.
  @impl Oban.Worker
  def timeout(_job), do: :timer.minutes(50)

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"shard_id" => shard_id, "target" => job_target}, id: id} = job) do
    # Expert review 2026-10-10 #31: the job is unique per shard, so a job queued at an OLD head
    # blocks the enqueue of a newer one (up to an hour, behind the snooze/backoff). Re-read HEAD at
    # perform time and take the higher: a stale-target job now migrates straight to the current head.
    # Never LOWER than the job's own target (a review ceiling / yank moving head down is the
    # pre-existing behaviour and stays so).
    target = max(job_target, Fathom.Migrator.head())

    # Pass the Oban job id as the migration-lease operation token: it's stable across this job's
    # retries/snoozes (so a snoozed job reclaims its own lock) and distinct from any RevertJob's,
    # so a forward and a revert on one shard can't merge (finding #9).
    case ShardMigration.run(shard_id, target, id) do
      :ok ->
        :ok

      # The migration's cutover already enqueued the old version's retention deletion atomically (the
      # retirement outbox, expert review 2026-07-18 #5), so a Postgres blip can't leave a cut-over
      # shard without a scheduled retirement — and this job's crash-forward retry (bare `:ok` above)
      # doesn't need to re-enqueue.
      {:ok, %{from: from}} ->
        # Expert review 2026-08-01 #43: one event per shard that actually moved, for a per-node
        # rollout-throughput dashboard. Emitted HERE and not on the bare `:ok` above, which is the
        # crash-forward retry of a shard some earlier attempt already cut over — counting it would
        # inflate the rate by the retry rate. The fleet-wide rate `Migrator.status/0` reports is
        # derived from `cutover_at` in Postgres instead, because a counter is node-local and dies
        # with the node (see `Fathom.Directory.count_cutovers_since/2`).
        :telemetry.execute(
          [:fathom, :migrator, :shard_migrated],
          %{count: 1},
          %{shard_id: shard_id, from: from, to: target}
        )

        :ok

      {:retry, reason} ->
        handle_retry(job, shard_id, target, reason)

      # A version this chain needs is unknown or YANKED (round-2 #23) — deterministic: it will
      # never exist again, so retrying burns attempts against nothing, and mark_failed would
      # QUARANTINE a shard that was never touched and is healthy at its old version (quarantine
      # also hides it from shards_at_version, so a later revert skips it too). Cancel without
      # marking; the shard stays a normal active citizen of whatever sweep applies next.
      #
      # `missing` is NOT necessarily the job's target. `head/0` is `max(version) WHERE NOT yanked`,
      # so yanking a MIDDLE version (say v4 of v1..v9) leaves HEAD at 9, and
      # `statement_chain(current, 9)` then needs v4 for every shard below it and answers
      # `{:error, {:unknown_version, 4}}`. The chain, not the target, is what is unbuildable.
      #
      # Expert review 2026-08-24 #15 claimed this clause was a PIN — that binding `target` here,
      # where `target` is already bound in the function head, matched only when the missing version
      # WAS the target, sending the intermediate case to `handle_error/3` and quarantining the
      # whole cold tail. That reading is wrong: a variable in an Elixir `case` pattern REBINDS,
      # pinning needs `^target`, and reverting this clause and running the intermediate scenario
      # returns `{:cancel, :unknown_version}` with the shard still `active` — verified, not
      # reasoned. What was genuinely wrong was the LOG, which named the missing version as the
      # "migration target" and sent an operator to look at the wrong one.
      {:error, {:unknown_version, missing}} ->
        Logger.warning(
          "shard #{shard_id}: cannot build the chain to v#{target} — v#{missing} is " <>
            "unknown/yanked; cancelling (shard untouched, not quarantined)"
        )

        # The panel's fair objection to a plain cancel — and the part of #15 that WAS right — is
        # that the shard is now permanently non-converging with NO durable record: it quietly stops
        # being migrated and nothing above [info] says so. A distinct directory status would be a
        # schema change; this makes the condition alertable now, and carries BOTH versions, because
        # when they differ it is the RELEASE GRAPH that is broken and not the shard.
        :telemetry.execute(
          [:fathom, :migrator, :unbuildable_chain],
          %{count: 1},
          %{shard_id: shard_id, target: target, missing: missing}
        )

        {:cancel, :unknown_version}

      # Suspended or deleted (expert review 2026-09-29 #20): a lifecycle state, not a migration
      # fault — cancel without retrying and WITHOUT `mark_failed`, which would overwrite the
      # `suspended`/`deleted` status. A resumed tenant is a laggard again and the next sweep picks it
      # up; a deleted one is never touched again.
      {:error, {:not_active, status}} ->
        Logger.info(
          "shard #{shard_id}: not migrating to v#{target} — tenant is #{inspect(status)}"
        )

        {:cancel, :not_active}

      # Nothing stored to migrate (expert review 2026-09-29 #31): the shard has never flushed.
      # Any Host-minted id registers an active v0 row, so this is routine, and `lazy_migrate/1`
      # already treats it as benign. Retrying cannot help and exhausting attempts QUARANTINED a
      # healthy shard. Cancel without `mark_failed`: once it flushes it is an ordinary laggard
      # and the next sweep picks it up.
      {:error, :no_live_object} ->
        Logger.info("shard #{shard_id}: not migrating to v#{target} — nothing stored yet")

        :telemetry.execute(
          [:fathom, :migrator, :no_live_object],
          %{count: 1},
          %{shard_id: shard_id, target: target}
        )

        {:cancel, :no_live_object}

      # Django's ledger disagrees with the version label in a way a machine cannot repair
      # (`Fathom.Migrator.Ledger`). Deterministic — the same bytes give the same verdict on every
      # retry — so quarantine now rather than burn four more attempts reaching the same answer.
      # The shard stays on its current version; `last_verify_status` already says why.
      # The file is ahead of HEAD on a YANKED release (expert review 2026-10-15 #25). `do_run`
      # aligned the directory stamp to the file, so the shard is a normal active citizen stranded
      # above HEAD that `revert_stranded/0` / a forced fleet revert can reach. Quarantining it (the
      # old `ahead_of_target` outcome) hid it from `shards_at_version` and left no repair path.
      {:error, {:stranded_on_yanked, version}} ->
        Logger.warning(
          "shard #{shard_id}: file is at yanked v#{version}, above HEAD; directory aligned, " <>
            "awaiting a revert (not quarantined)"
        )

        {:cancel, :stranded_on_yanked}

      {:error, {:ledger_mismatch, _detail}} ->
        Directory.mark_failed(shard_id)
        {:cancel, :ledger_mismatch}

      {:error, reason} ->
        if transient?(reason) do
          handle_retry(job, shard_id, target, {:transient, reason})
        else
          handle_error(job, shard_id, reason)
        end
    end
  end

  # Expert review 2026-10-10 #4: an environmental failure (S3/PG brownout, a lease that could not be
  # taken or drained, a fence that could not be confirmed) says nothing about the SHARD. These used
  # to burn one of 5 attempts (~4 min of Oban's default backoff) and then `mark_failed`, so any
  # five-minute brownout during a rollout quarantined a slice of healthy tenants — and `converged`
  # did not count the quarantine. They now snooze (no attempt burned, stall visibility as for a held
  # lease) and never count toward quarantine. Everything not listed here keeps counting: an unknown
  # error is more likely a property of the shard than of the weather.
  # Postgres condition names (Postgrex atoms) for a server that is shutting down, restarting, out of
  # connection slots, or dropped our session: environmental, retry later.
  @pg_transient_codes [
    :admin_shutdown,
    :crash_shutdown,
    :cannot_connect_now,
    :too_many_connections,
    :connection_failure,
    :connection_does_not_exist,
    :sqlclient_unable_to_establish_sqlconnection
  ]

  @doc false
  @spec transient?(term()) :: boolean()
  def transient?({tag, _}) when tag in [:lease_unavailable, :drain_failed, :fence_failed],
    do: true

  def transient?({:transient_lookup, _}), do: true

  # `S3.flush/6` refuses BEFORE any byte is sent when its lineage HEAD failed (audit 2026-11-28 #4),
  # and `flush_fenced/3` / `S3.restore/3` always do that HEAD. The wrapper says nothing about the shard:
  # the HEAD's own reason decides, exactly as a failed PUT's does. BEFORE the `{tag, exception}` clause
  # below, which would answer false for a wrapped `Req.TransportError` without falling through (audit
  # 2026-11-30 #2: a brownout burned attempts and quarantined healthy shards).
  def transient?({:lineage_head_failed, reason}), do: transient?(reason)

  def transient?({tag, status}) when is_atom(tag) and is_integer(status),
    do: s3_status?(tag, status)

  def transient?(%DBConnection.ConnectionError{}), do: true

  # Fix-review R3-3: transport-level failures from the S3 client (Req 0.7 raises/returns
  # `Req.TransportError`; the Mint layer's own struct can surface unwrapped) are the network being
  # unwell, not a property of the shard. Same for Postgres refusing/dropping connections.
  def transient?(%Req.TransportError{}), do: true
  def transient?(%Mint.TransportError{}), do: true

  def transient?(%Postgrex.Error{postgres: %{code: code}}) when code in @pg_transient_codes,
    do: true

  # An S3 call whose error payload is the exception itself, e.g. `{:s3_get, %Req.TransportError{}}`.
  def transient?({tag, %{__exception__: true} = e}) when is_atom(tag) do
    String.starts_with?(Atom.to_string(tag), "s3_") and transient?(e)
  end

  def transient?(reason) when reason in [:timeout, :closed, :econnrefused, :unavailable], do: true

  # No `BackgroundScanGate` permit within `:background_scan_wait_ms`: the node's dirty-IO scan budget
  # is spent on other migrations / drills (expert review 2026-10-29 #3). Says nothing about the shard.
  def transient?(:background_scan_busy), do: true
  def transient?(_), do: false

  # `{:s3_get_status, 503}` etc.: 5xx, 429 and 408 are the store being unwell; 4xx (404, 403, 412)
  # are answers about the object and stay deterministic.
  defp s3_status?(tag, status) do
    String.starts_with?(Atom.to_string(tag), "s3_") and (status >= 500 or status in [408, 429])
  end

  # Oban's retry delay for the errors that DO count (expert review 2026-10-10 #4). The default is
  # ~15 s growing to minutes within 5 attempts — five attempts spent in four minutes. 30 s doubling,
  # capped at 15 min, spreads the same attempts across about 7.5 minutes (30+60+120+240 s between the 5 attempts).
  @impl Oban.Worker
  def backoff(%Oban.Job{attempt: attempt}) do
    min(30 * Integer.pow(2, max(attempt - 1, 0)), 900)
  end

  # A deferral: the shard is busy or its lease is held. Keep retrying — both clear on their own —
  # but pace it and make a STALL visible.
  #
  # `inserted_at`, not the attempt count, is the operator-meaningful clock: "this shard has not been
  # able to migrate for 20 minutes" is actionable, "attempt 122" is not, and the attempt number also
  # moves for genuine errors. Past `:migration_stall_after_ms` the log goes to `[warning]` and
  # `[:fathom, :migrator, :migration_stalled]` fires every tick, so the condition is alertable and
  # `Migrator.status/0` can count it (see `stalled_shards/0`).
  defp handle_retry(
         %Oban.Job{attempt: attempt, inserted_at: inserted_at},
         shard_id,
         target,
         reason
       ) do
    stalled_for_ms = DateTime.diff(DateTime.utc_now(), inserted_at, :millisecond)
    snooze = snooze_seconds(attempt)

    if stalled_for_ms >= stall_after_ms() do
      Logger.warning(
        "shard #{shard_id}: migration to v#{target} STALLED — deferred for " <>
          "#{div(stalled_for_ms, 1000)}s over #{attempt} attempts (#{inspect(reason)}). The job " <>
          "keeps retrying (a snooze burns no attempt), so this will not surface as a failure: the " <>
          "shard serves normally and simply never converges. Check whether its lease is held by a " <>
          "coordinator that no longer exists (`Fathom.Shard.Storage.lease_holder/1`)."
      )

      :telemetry.execute(
        [:fathom, :migrator, :migration_stalled],
        %{stalled_for_ms: stalled_for_ms, attempt: attempt},
        %{shard_id: shard_id, target: target, reason: reason}
      )
    else
      Logger.info("shard #{shard_id}: migration deferred (#{inspect(reason)})")
    end

    {:snooze, snooze}
  end

  # Exponential, capped. A fleet-wide stall used to mean every stuck shard re-polling storage every
  # 5s forever; at the 300-tenant rig scale that is pure load against a condition that is not going
  # to clear on this tick. Capped rather than unbounded so a shard whose lease DOES free up is still
  # picked up promptly.
  #
  # Public (`@doc false`) because `RevertJob` paces its own busy/held deferrals the same way (expert
  # review 2026-10-08 #20).
  @doc false
  @spec snooze_seconds(integer()) :: pos_integer()
  def snooze_seconds(attempt) when attempt <= 1, do: @snooze_seconds

  def snooze_seconds(attempt) do
    min(@snooze_seconds * Integer.pow(2, min(attempt - 1, 8)), @max_snooze_seconds)
  end

  @doc false
  @spec stall_after_ms() :: non_neg_integer()
  def stall_after_ms,
    do: Application.get_env(:fathom, :migration_stall_after_ms, @default_stall_after_ms)

  defp handle_error(%Oban.Job{attempt: attempt, max_attempts: max}, shard_id, reason)
       when attempt >= max do
    Directory.mark_failed(shard_id)
    Logger.error("shard #{shard_id}: migration failed permanently (#{inspect(reason)})")
    {:cancel, reason}
  end

  defp handle_error(_job, shard_id, reason) do
    Logger.warning("shard #{shard_id}: migration error, will retry (#{inspect(reason)})")
    {:error, reason}
  end
end
