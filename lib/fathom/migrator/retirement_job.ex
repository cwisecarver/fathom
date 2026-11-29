defmodule Fathom.Migrator.RetirementJob do
  @moduledoc """
  Drops a shard's retained old version once the retention window has passed.
  Scheduled by the cutover transaction (`Fathom.Migrator.ShardMigration`, the retirement outbox)
  for `now + retention`; `Fathom.Migrator.ErasureSweepJob` RE-DRIVES any whose job was lost or
  exhausted (below). There is no S3 lifecycle rule behind it: nothing in `deploy/` or the durability
  runbook expires `<shard>@<version>` keys, so a retirement that never lands leaks a full copy of
  the tenant forever.

  ## Retry shape (expert review 2026-11-07 #54)

  `max_attempts: 10` with a capped exponential `backoff/1` (2 minutes doubling to a 3 hour cap,
  about 10 hours in all). Oban's default backoff (`15 + 2^attempt` seconds) exhausted five attempts in
  ~90 seconds, so any storage brownout longer than that discarded every retirement that started
  early in it — and a rollout schedules ALL its retirements for the same hours, 7 days later.

  ## Re-drive (expert review 2026-11-07 #54)

  A job can still end terminally (a brownout past ten hours, a permanent 403, a pruned discard), so
  `ErasureSweepJob` selects `shards.retained_version IS NOT NULL AND cutover_at` older than the
  retention window plus a day, with no live job of its own (`Directory.retirement_overdue/2`), and
  enqueues this worker for each (`redrive_changeset/2`). Idempotent: `drop_version` of an absent
  object is `:ok`, `Directory.clear_retained_version/2` is conditional, and `perform/1` already
  refuses a live version and an in-flight revert.

  ## No worker-level `unique:`, deliberately (expert review 2026-08-26 #36)

  Every other per-shard worker — `ShardMigrationJob`, `RevertJob`, `DeleteJob`, `RevokeJob`,
  `HandoffJob` — declares `unique: [keys: [:shard_id], period: :infinity, states: [...]]`, and
  `test/fathom/oban_config_test.exs` enumerates them to prove the dedup survives Oban's 60 s
  default. This job is absent from that list on purpose, so the omission is not mistaken for the
  same bug those five were fixed for:

    * a shard legitimately has SEVERAL retirements in flight at once (a forward migration retires
      `@v`, a later revert retires its backup `@v+1`), so uniqueness on `shard_id` alone would
      silently drop the second and leak it;
    * its work is a `drop_version` — idempotent, and an already-dropped object is a no-op; and
    * the cutover enqueues it from the transaction's outbox, not from a request path, so there is no
      "two callers race to enqueue" shape for a worker-level uniqueness to protect against. The one
      place that CAN double-enqueue — the re-drive sweep — excludes a row that already has a live
      job for its `(shard_id, version)` in its own selection query.
  """
  use Oban.Worker, queue: :retirement, max_attempts: 10

  import Ecto.Query, only: [from: 2]

  require Logger

  alias Fathom.Directory
  alias Fathom.Shard.Storage

  @retention_seconds 7 * 24 * 60 * 60

  # Retention window (seconds) a retired version's storage object is kept before this job drops it.
  @doc """
  An Oban changeset scheduling `version`'s storage object for deletion after the retention window.
  The migration/revert cutover `Oban.insert`s this INSIDE its Postgres transaction (the retirement
  outbox, expert review 2026-07-18 #5), so a committed cutover always carries a durable retirement
  enqueue — a Postgres blip can never leave a cut-over shard whose old `@version` object is never
  scheduled for deletion (a silent, un-self-healing storage leak).
  """
  @spec schedule_changeset(String.t(), non_neg_integer()) :: Ecto.Changeset.t()
  def schedule_changeset(shard_id, version),
    do: new(%{shard_id: shard_id, version: version}, schedule_in: @retention_seconds)

  @doc "The retention window, in seconds (a version's `@v` object is dropped this long after its cutover)."
  @spec retention_seconds() :: pos_integer()
  def retention_seconds, do: @retention_seconds

  @doc """
  A changeset for the re-drive sweep: due NOW. It carries no uniqueness of its own — the sweep's
  selection query (`Directory.retirement_overdue/2`) already excludes a `(shard_id, version)` with a
  live job, which is what lets it insert with `Oban.insert_all/1`.
  """
  @spec redrive_changeset(String.t(), non_neg_integer()) :: Ecto.Changeset.t()
  def redrive_changeset(shard_id, version), do: new(%{shard_id: shard_id, version: version})

  # 2 minutes doubling to a 3 hour cap (expert review 2026-11-07 #54). Oban's default,
  # `15 + 2^attempt` seconds, spent all five attempts inside ~90 s.
  @backoff_base_s 120
  @backoff_cap_s 3 * 60 * 60

  @impl Oban.Worker
  def backoff(%Oban.Job{attempt: attempt}) when attempt >= 1,
    do: min(@backoff_base_s * Integer.pow(2, attempt - 1), @backoff_cap_s)

  # Bound the run under Lifeline's `rescue_after` (config.exs, 60 min) so a wedged job ends instead
  # of being rescued while its process is still alive (expert review 2026-10-13 #6). Oban's default
  # is :infinity. Pinned by test/fathom/oban_worker_timeout_test.exs.
  @impl Oban.Worker
  def timeout(_job), do: :timer.minutes(50)

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"shard_id" => shard_id, "version" => version}} = job) do
    cond do
      # The version is LIVE again — a revert restored it after this drop was scheduled
      # (expert review #22). Its retained copy is the fleet's recovery point, not
      # garbage: dropping it would make the next revert 404 mid-sequence. Belt to the
      # RevertJob's cancel_retirement braces (this catches a drop already dequeued, or
      # one the cancel missed).
      version_live?(shard_id, version) ->
        {:cancel, :version_live}

      # A revert for this shard is in flight (expert review round-2 #17; broadened 2026-08-31 #8):
      # the directory still shows from_version until its cutover, so the live-guard above passes —
      # but the retained copy is that revert's restore source. This matches ANY in-flight RevertJob
      # for the shard, NOT one whose to_version equals `version`: a chain-jumper (a cold-tail shard
      # that walked v5 -> v9 in one job) carries the fleet TARGET as to_version while its restore
      # SOURCE is a LOWER landing version read from retained_version — so a to_version-keyed guard
      # misses exactly the retirement that drops that source and strands the shard on a yanked
      # version above head (it can neither forward-migrate nor revert, and revert_status reports it
      # as landed). Over-matching an unrelated retirement is the SAFE direction: RevertJob's
      # up-front cancel can't reach a retirement that already dequeued (executing is uncancellable),
      # so this side must check. Cancelled, not snoozed: if the revert lands the version is live
      # (drop would be wrong); if it fails, or the retirement was unrelated, the copy would leak, so
      # it RE-ARMS itself first (audit 2026-11-22 #21): the sweep (`ErasureSweepJob` via
      # `Directory.retirement_overdue/2`) can only re-drive the shard's CURRENT `retained_version`, so
      # an OLDER version's retirement (v1 after v1 -> v2 -> v3) was never retried and its copy leaked
      # for ever. If the revert then restores this version it is live and the re-armed job cancels
      # `:version_live`; if the revert is still queued at the next due date this branch re-arms again.
      revert_in_flight?(shard_id) ->
        rearm(shard_id, version)
        {:cancel, :revert_in_flight}

      true ->
        drop_and_forget(shard_id, version, job)
    end
  end

  # The column has to stop claiming a copy this job just deleted (expert review 2026-08-24 #16b).
  # `shards.retained_version` is what a fleet revert consults to decide whether a shard can reach
  # the requested target, so a stale value is worse than a null one: it sends the revert at
  # `<shard>@<version>` with confidence, and the absent-object path it lands in is the very thing
  # the column exists to let us avoid.
  #
  # ONLY when it still names the version we dropped. A retain that ran between the guards above and
  # this line has already moved it on, and clearing unconditionally would erase a live recovery
  # point's record while the object itself survives — a revert that would have worked is then
  # refused. Storage first: if the drop fails the object is still there and the column is still
  # true, so the order is the one where a partial failure leaves a consistent pair.
  #
  # A FAILED LAST ATTEMPT RE-ARMS INSTEAD OF DISCARDING (audit 2026-11-28 #15). The sweep can only
  # re-drive a shard's CURRENT `retained_version` (`Directory.retirement_overdue/2` keys on the
  # column, and every cutover overwrites it), so an OLDER version's retirement that ends terminally (a
  # brownout past ten hours, a permanent 403) was never named again and its full tenant copy leaked
  # until the tenant was deleted. Two releases inside a week is routine, and a rollout schedules all
  # its retirements for the same hours, so one long brownout exhausts many at once. The re-armed job is
  # due after the retention window again, and a permanent failure is loud (`Logger.error`), not an
  # immortal silent job.
  defp drop_and_forget(shard_id, version, %Oban.Job{attempt: attempt, max_attempts: max}) do
    case Storage.drop_version(shard_id, version) do
      :ok ->
        _ = Directory.clear_retained_version(shard_id, version)
        :ok

      error ->
        if attempt >= max do
          Logger.error(
            "retirement of #{shard_id}@#{version} failed #{attempt} times (#{inspect(error)}); " <>
              "re-arming it for the next retention window so the copy is not leaked"
          )

          rearm(shard_id, version)
        end

        error
    end
  end

  # Best-effort: a Postgres blip here must not turn a cancel into a crash; the worst case is the leak
  # this exists to close, no worse than before.
  defp rearm(shard_id, version) do
    _ = Oban.insert(schedule_changeset(shard_id, version))
    :ok
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  @doc """
  Cancel every PENDING (not yet executing) retirement of `version`'s retained copy for `shard_id`;
  returns how many. A forward cutover calls this in its own transaction before scheduling the fresh
  retirement for the copy it just retained, so a re-armed or stale older job cannot drop the new
  backup early (audit 2026-11-22 #21); a revert calls it for its landing version (restore source).
  """
  @spec cancel_pending(String.t(), non_neg_integer()) :: non_neg_integer()
  def cancel_pending(shard_id, version) do
    {:ok, n} =
      Oban.cancel_all_jobs(
        from(j in Oban.Job,
          where: j.worker == "Fathom.Migrator.RetirementJob",
          where: j.state in ["scheduled", "available", "retryable"],
          where: fragment("?->>'shard_id' = ?", j.args, ^shard_id),
          where: fragment("(?->>'version')::bigint = ?", j.args, ^version)
        )
      )

    n
  end

  defp version_live?(shard_id, version) do
    match?({:ok, %{schema_version: ^version}}, Directory.get(shard_id))
  end

  defp revert_in_flight?(shard_id) do
    Fathom.Repo.exists?(
      from(j in Oban.Job,
        where: j.worker == "Fathom.Migrator.RevertJob",
        where: j.state in ["scheduled", "available", "executing", "retryable", "suspended"],
        where: fragment("?->>'shard_id' = ?", j.args, ^shard_id)
      )
    )
  end
end
