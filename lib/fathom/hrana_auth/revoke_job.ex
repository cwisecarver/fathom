defmodule Fathom.HranaAuth.RevokeJob do
  @moduledoc """
  Revokes one shard's outstanding tokens, as the paced unit of
  `Fathom.HranaAuth.revoke_issued_before/2` (expert review 2026-08-01 #37).

  Per-shard rather than one job for the whole sweep, for two reasons: a partial failure retries only
  the shards that failed, and Oban's queue concurrency is the pacing mechanism — a fleet-wide
  credential revocation should not arrive as one synchronous burst of directory writes and
  LISTEN/NOTIFY broadcasts.

  Unique per shard while pending so an operator who runs the same cutoff twice (or a retry that
  overlaps a re-run) does not queue duplicate revokes. The underlying `revoke/1` is idempotent in
  effect — bumping an already-bumped floor is harmless — but a duplicate still costs a broadcast and
  a round of client disconnects.
  """
  use Oban.Worker,
    queue: :tokens,
    max_attempts: 5,
    unique: [
      keys: [:shard_id],
      # `period: :infinity` is LOAD-BEARING, not decoration (expert review 2026-08-24 #23, extended
      # by 2026-08-26 #36). A KEYWORD LIST in `unique:` merges into Oban's @unique_defaults and so
      # inherits `period: 60` — only a bare `unique: true` gets `:infinity`. Without this line the
      # dedup silently expires after SIXTY SECONDS, and `max_attempts: 5` with Oban's default
      # backoff puts attempt 3 well past that, so a re-issued job during a retry inserts a second
      # concurrent run. A row stranded in `:executing` by a dead node also stops deduping after a
      # minute — the wedge case Lifeline's `rescue_after` exists for, and `config/config.exs`
      # asserts this property of every per-shard worker by name.
      #
      # Safe BECAUSE `:completed` is deliberately absent from the states below: an infinite period
      # blocks re-enqueue only while a job for that shard is genuinely pending, never forever after
      # one finishes.
      period: :infinity,
      # Every incomplete state, matching ShardMigrationJob — omitting :suspended leaves a
      # uniqueness hole Oban warns about at compile time.
      states: [:scheduled, :available, :executing, :retryable, :suspended]
    ]

  require Logger

  # Bound the run under Lifeline's `rescue_after` (config.exs, 60 min) so a wedged job ends instead
  # of being rescued while its process is still alive (expert review 2026-10-13 #6). Oban's default
  # is :infinity. Pinned by test/fathom/oban_worker_timeout_test.exs.
  @impl Oban.Worker
  def timeout(_job), do: :timer.minutes(50)

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"shard_id" => shard_id}}) do
    case Fathom.HranaAuth.sweep_revoke(shard_id) do
      {:ok, version} ->
        Logger.info("hrana token revoke: #{shard_id} floor -> v#{version} (bulk sweep)")
        :ok

      {:skip, :freed_id} ->
        Logger.info(
          "hrana token revoke: #{shard_id} has no directory row and a storage floor; skipped"
        )

        {:cancel, :freed_id}

      # A shard that vanished between selection and execution (deleted tenant) is not a failure:
      # its tokens cannot be used against a shard that no longer exists.
      {:error, :invalid_shard_id} ->
        Logger.info("hrana token revoke: #{shard_id} is gone or invalid; nothing to revoke")
        {:cancel, :invalid_shard_id}

      {:error, _} = error ->
        error
    end
  end
end
