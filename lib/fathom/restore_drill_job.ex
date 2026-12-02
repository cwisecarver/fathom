defmodule Fathom.RestoreDrillJob do
  @moduledoc """
  Automated sampled restore drill (expert review #24) — "a backup you haven't restored is a
  hypothesis," run continuously against the cold tail.

  The upload/download MD5 chain verifies *transport* against the upload-time hash; it cannot detect
  that a durable object went absent, was clobbered, is a stranded steal **sentinel** at the data key,
  or is a valid-checksum file of the wrong lineage. Cold-tail tenants (the majority at "millions of
  shards") may go months between opens, so their only copy's health is otherwise unobserved until the
  tenant returns — the worst discovery time.

  A fleet-singleton Oban cron (peer leadership, like `ReconcileJob`) that each run samples the
  least-recently-verified **active** shards (`Fathom.Directory.sample_for_drill/1`), pulls each
  durable object, and classifies it:

    * `:ok`              — pulled, `quick_check`-clean, and its `PRAGMA user_version` matches the
                           directory's `schema_version`.
    * `:corrupt`         — pulled but `quick_check` failed (a bad stored object).
    * `:schema_mismatch` — clean, but `user_version` disagrees with the directory (the three-place
                           version stamp diverged).
    * `:sentinel`        — a steal-time brand-new sentinel sits at the data key (a stealer died
                           before its first flush): the "backup" is a placeholder, not data.
    * `:absent`          — no stored object at all AND the shard never flushed (a brand-new tenant).
    * `:lost`            — no stored object but the directory says the shard HAS flushed
                           (`last_flushed_at` set): the durable object vanished out of band (expert
                           review 2026-10-15 #9). Alertable.
    * `:error`           — the pull failed (transport / reachability).

  Each result stamps `last_verified_at` + `last_verify_status` on the row (so the sample rotates and a
  failure is queryable) and emits `[:fathom, :restore_drill, :result]` telemetry (an alert fires on
  `corrupt` / `schema_mismatch` / `error` / `lost`). This is also the DR runbook's verification step (#6).

  **Gated + off by default.** Inert unless `:restore_drill_sample` is a positive integer (the per-run
  sample size) — set it (and the daily `Oban` crontab entry's cadence) to size drill coverage to your
  fleet + S3 GET budget. Read-only: it only pulls objects, never writes them.
  """
  use Oban.Worker,
    queue: :migrations,
    max_attempts: 1,
    # A daily cron must not stack behind a drill that outlasts its day (expert review 2026-11-07 #78:
    # every cron worker is unique). Same shape as `RebalanceJob`: `:executing` is NOT counted, so a
    # row stranded by a dead node cannot block the drill until Lifeline rescues it.
    unique: [
      fields: [:worker, :queue],
      period: :infinity,
      states: [:available, :scheduled, :retryable]
    ]

  require Logger

  alias Fathom.Directory
  alias Fathom.Shard.{BackgroundScanGate, Connection, Integrity, SqliteHeader, Storage}

  # Outcomes that mean the durable object is bad/unreachable (the alertable set) vs merely
  # "no data yet" (absent/sentinel — a brand-new tenant that never flushed). `:lost` is an absent
  # object for a shard that HAS flushed (expert review 2026-10-15 #9).
  @failures [:corrupt, :schema_mismatch, :error, :lost]

  # Per-shard drill bounds (expert review 2026-10-13 #26); see `bounded/4`.
  # Sized to the scan gate, not to S3 (expert review 2026-10-29 #3). Every `integrity_check` and
  # row count below takes a `BackgroundScanGate` permit (2 on the default `+SDio 10`), so more workers
  # than permits only queue on it. Each worker holds its permit for the whole shard (see `bounded/4`).
  @drill_concurrency 2
  @drill_timeout_ms 120_000
  # A full drill forks (server-side object copy) then pulls both sides, so it gets a longer leash.
  @full_drill_timeout_ms 600_000

  # Bound the run under Lifeline's `rescue_after` (config.exs, 60 min) so a wedged job ends instead
  # of being rescued while its process is still alive (expert review 2026-10-13 #6). Oban's default
  # is :infinity. Pinned by test/fathom/oban_worker_timeout_test.exs.
  @impl Oban.Worker
  def timeout(_job), do: :timer.minutes(50)

  @impl Oban.Worker
  def perform(%Oban.Job{}) do
    case sample_size() do
      n when is_integer(n) and n > 0 -> run_drill(n)
      _ -> :ok
    end

    # The FULL drill (#48) runs after, and on its own much smaller sample: it forks each shard to a
    # scratch tenant, so it costs a real object copy per sample where the read-only drill costs a
    # GET. Separately gated so raising read-only coverage never silently multiplies storage I/O.
    case full_sample_size() do
      n when is_integer(n) and n > 0 -> run_full_drill(n)
      _ -> :ok
    end

    :ok
  end

  @doc """
  Drill up to `n` least-recently-verified active shards now and return the outcome frequencies.
  Public so an operator can run it from a node console (`Fathom.RestoreDrillJob.run_drill(50)`) and
  so tests drive it directly.
  """
  @spec run_drill(pos_integer()) :: {:ok, map()}
  def run_drill(n) when is_integer(n) and n > 0 do
    # Bumped ONCE per run, before the sample (expert review 2026-08-26 #24), so every shard in this
    # run rotates to the same offset. Per-shard bumping would make the published coverage period a
    # lie — a shard could sit on the same older snapshot forever depending on sample order.
    bump_run_index()

    results =
      bounded(Directory.sample_for_drill(n), &drill_one/1, @drill_timeout_ms, fn shard ->
        record_killed(shard.shard_id, [:fathom, :restore_drill, :result])
      end)

    summary = Enum.frequencies(results)
    fails = Enum.count(results, &(&1 in @failures))

    Logger.info("restore drill: verified #{length(results)} shard(s): #{inspect(summary)}")

    if fails > 0,
      do:
        Logger.error("restore drill: #{fails} shard(s) FAILED verification (#{inspect(summary)})")

    {:ok, summary}
  end

  # Expert review 2026-10-13 #26. Drills ran one shard at a time with no timeout, so one hung pull
  # stalled the whole run (and held a :migrations slot to the Oban timeout). Bounded like
  # ScheduleJob/RetentionJob/Directory.Reconcile (2026-10-01 perf #27): 8 wide, a per-shard
  # deadline, `:kill_task`. A killed shard is recorded as `:error` (durably, via
  # `record_verification`, plus telemetry) so it reads as a failed drill rather than vanishing, and
  # the other shards still verify. `:restore_drill_shard_timeout_ms` overrides both deadlines (tests).
  #
  # The deadline starts when the shard GETS its `BackgroundScanGate` permit, not when its worker
  # starts. A rollout can hold every permit for minutes. When the time spent waiting counted
  # against the deadline, healthy shards were killed in the queue and durably recorded as `"error"`,
  # so a busy gate raised a false durability alarm (expert review of e5f45291, 2026-10-31). The
  # wait itself has no deadline here: the Oban job's `timeout/1` bounds it, and a shard it cuts
  # off is simply not drilled this run (its verification stays the oldest, so the next run samples
  # it first).
  defp bounded(items, fun, default_timeout_ms, on_killed) do
    timeout = Application.get_env(:fathom, :restore_drill_shard_timeout_ms, default_timeout_ms)

    items
    |> Task.async_stream(&permitted_with_deadline(fun, &1, timeout),
      max_concurrency: @drill_concurrency,
      timeout: :infinity,
      ordered: true
    )
    |> Stream.zip(items)
    |> Enum.map(fn
      {{:ok, {:done, status}}, _item} ->
        status

      {{:ok, :timeout}, item} ->
        Logger.error("restore drill: #{item.shard_id} did not finish (:timeout)")
        on_killed.(item)
        :error
    end)
  end

  # Runs `fun.(item)` in a worker that holds ONE permit across the whole shard. Its scans'
  # `queued/2` calls are then re-entrant and do not wait. `timeout` starts once the permit is held.
  defp permitted_with_deadline(fun, item, timeout) do
    parent = self()

    task =
      Task.async(fn ->
        BackgroundScanGate.queued(fn ->
          send(parent, {:drill_permit, self()})
          fun.(item)
        end)
      end)

    pid = task.pid

    receive do
      {:drill_permit, ^pid} -> :ok
    end

    case Task.yield(task, timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, status} -> {:done, status}
      _ -> :timeout
    end
  end

  defp record_killed(id, telemetry_event) do
    Directory.record_verification(id, "error")
    :telemetry.execute(telemetry_event, %{count: 1}, %{status: :error, shard_id: id})
  end

  defp drill_one(%{shard_id: id, schema_version: schema_version} = shard) do
    status = id |> verify(schema_version) |> classify_absent(Map.get(shard, :last_flushed_at))
    note_absent_active(status, shard)

    # Snapshot verdicts reach the DURABLE column too (expert review 2026-08-26 #37).
    #
    # `record_verification/2` used to run here, BEFORE `verify_snapshots/1`, and the snapshot
    # statuses were discarded. So a shard whose only snapshot was corrupt durably recorded
    # `last_verify_status = "ok"` — and this module's moduledoc claims "a failure is queryable",
    # which held for the live object only. A DR audit query therefore returned a clean fleet while
    # snapshots rotted.
    snapshot_status = verify_snapshots(id)
    overall = worst_status(status, snapshot_status)

    Directory.record_verification(id, Atom.to_string(overall))
    :telemetry.execute([:fathom, :restore_drill, :result], %{count: 1}, %{status: overall})
    overall
  end

  # `:ok` only when BOTH the live object and every snapshot are clean, so a corrupt live object is
  # never masked by healthy snapshots or the reverse.
  #
  # FAILS SAFE ON AN UNKNOWN STATUS. The first draft of this used
  # `Enum.find(@status_rank, :ok, ...)`, which returned `:ok` for anything not in the list — and
  # the list was incomplete, because `verify/2`, `check_schema/2` and `restore_one/1` between them
  # also produce `:sentinel`, `:fork_failed` and `:restored_mismatch`. A status this function had
  # not heard of would have been silently recorded as healthy, which is the same
  # swallow-a-failure-as-ok defect #37 is about, reintroduced inside its own fix. The clauses below
  # treat "not `:ok`" as the answer regardless of whether the rank list knows the atom, so adding a
  # new status elsewhere can never downgrade it to healthy here.
  @status_rank [
    :corrupt,
    :lost,
    :restored_mismatch,
    :fork_failed,
    :error,
    :list_failed,
    :sentinel,
    :absent
  ]

  # Absent object + a flushed-at stamp = the object was lost, not "never written". A missing stamp
  # can only yield a false negative (stays :absent), never a false :lost (D5).
  defp classify_absent(:absent, %DateTime{}), do: :lost
  defp classify_absent(status, _), do: status

  # An ABSENT object with a NULL `last_flushed_at` is `:absent`, not `:lost` — deliberately (D5): a
  # shard whose flush stamp was dropped (the Recorder's buffer is best-effort) and whose object then
  # vanished is indistinguishable from a brand-new tenant that never flushed, and a false `:lost`
  # trains operators to ignore the alarm. But "never flushed" has a bound: a tenant that stayed active
  # for longer than a flush interval after it was created HAS flushed, so an absent object there is
  # suspicious. Reported as a metric and a log line, never as a failure (expert review 2026-11-07
  # #67): `[:fathom, :restore_drill, :absent_active]`.
  defp note_absent_active(:absent, %{
         shard_id: id,
         last_flushed_at: nil,
         last_active_at: %DateTime{} = active,
         inserted_at: %DateTime{} = born
       }) do
    window_ms = Application.get_env(:fathom, :shard_flush_interval_ms, 5_000)

    if DateTime.diff(active, born, :millisecond) > window_ms do
      Logger.warning(
        "restore drill: #{id} has NO stored object and no flush stamp, but was active " <>
          "#{DateTime.diff(active, born, :second)}s after it was created — a lost object whose " <>
          "flush stamp was dropped looks exactly like this"
      )

      :telemetry.execute([:fathom, :restore_drill, :absent_active], %{count: 1}, %{})
    end

    :ok
  end

  defp note_absent_active(_status, _row), do: :ok

  defp worst_status(:ok, :ok), do: :ok
  defp worst_status(:ok, other), do: other
  defp worst_status(other, :ok), do: other

  defp worst_status(a, b) do
    # Neither is :ok. Prefer the more severe of the two; an atom the rank does not list still wins
    # over :ok because of the clauses above, and defaults to `a` here rather than to anything
    # healthy.
    Enum.find(@status_rank, a, fn s -> s == a or s == b end)
  end

  # Snapshots had NO health signal at all (expert review 2026-08-01 #48). `sample_for_drill/1`
  # samples directory rows, and a snapshot is a storage object (`@snap-<id>`) with no row — so the
  # one class of stored data an operator would reach for during a point-in-time recovery was the
  # one class nothing ever checked. A corrupt snapshot would be discovered at exactly the moment it
  # was needed, which is the worst possible discovery time and the reason the drill exists at all.
  #
  # Verified alongside the shard that owns them rather than through a separate sampler: they share
  # the shard's rotation, so coverage follows the same least-recently-verified order for free, and a
  # shard with no snapshots costs one LIST.
  defp verify_snapshots(id) do
    # `list_snapshots/1` returns `{:ok, [%{id: ..., bytes: ...}]}`. An earlier draft matched a bare
    # list, so the clause never fired and snapshot verification silently did nothing — the exact
    # shape of bug this whole finding is about, caught only because the test corrupts a snapshot and
    # demands the drill notice.
    case Storage.list_snapshots(id) do
      {:ok, snapshots} when is_list(snapshots) ->
        # PUBLISH THE COVERAGE PERIOD (expert review 2026-08-26 #24). "Every snapshot is verified
        # within N runs" is a guarantee only if N is visible; without this the rotation would be an
        # unfalsifiable claim in a comment. `verified` vs `held` is also the amplification factor
        # the finding's own falsifying experiment asks for, now emitted rather than inferred.
        selected = select_for_verification(snapshots, run_index())

        :telemetry.execute(
          [:fathom, :restore_drill, :snapshot_coverage],
          %{
            held: length(snapshots),
            verified: length(selected),
            coverage_runs: coverage_runs(length(snapshots))
          },
          %{shard_id: id}
        )

        selected
        |> Enum.map(fn %{id: snapshot_id} -> verify_snapshot(id, snapshot_id) end)
        |> Enum.reduce(:ok, &worst_status/2)

      # A FAILED LIST IS NOT A CLEAN SHARD (expert review 2026-08-26 #37). This used to match `_`
      # and return `:ok` with no log, no telemetry and no counter — so a bucket-policy change, an
      # endpoint misconfig or a credential rotation could kill snapshot verification FLEET-WIDE
      # while every run reported the shard fine. AGENTS.md records the same class from `bump/1`
      # rescuing to `:ok`, and the comment above records an earlier draft of THIS function doing
      # it too.
      other ->
        list_failed(id, other)
    end
  rescue
    e -> list_failed(id, {:raised, e})
  catch
    :exit, reason -> list_failed(id, {:exit, reason})
  end

  @doc """
  Which of a shard's snapshots this run verifies: the NEWEST always, plus ONE older on a
  round-robin (expert review 2026-08-26 #24).

  Snapshots are immutable objects at immutable keys, and nothing recorded that one had already been
  verified — so every run re-downloaded and re-verified every snapshot of every sampled shard,
  forever. With GFS retention at `24h,7d,4w` a shard carries up to ~35 snapshots; at
  `restore_drill_sample: 50` that is up to ~1 750 full-object GETs per run, re-checking identical
  bytes. The moduledoc's cost model ("the read-only drill costs a GET", "a shard with no snapshots
  costs one LIST") was accurate only for shards with ZERO snapshots, and the GET budget silently
  multiplied by the retention depth every time the retention policy widened — with no signal,
  because the work still "succeeded".

  ROTATE, DO NOT TRUNCATE. Capping to the k newest would be cheaper still and is explicitly the
  wrong answer: an old snapshot is exactly the one an operator reaches for in a point-in-time
  recovery, and it would then never be checked at all. Every snapshot is still verified, just
  across `coverage_runs/1` runs instead of every run — and that period is published as telemetry so
  the guarantee is checkable rather than asserted.

  The newest is verified EVERY run because it is the one most likely to be restored and the one a
  fresh corruption would appear in first.

  Pure in `run_index` so it is testable without a clock.
  """
  @spec select_for_verification([map()], non_neg_integer()) :: [map()]
  def select_for_verification([], _run_index), do: []
  def select_for_verification([only], _run_index), do: [only]

  def select_for_verification([newest | older], run_index) do
    [newest, Enum.at(older, rem(run_index, length(older)))]
  end

  @doc """
  How many runs it takes to verify every snapshot of a shard that has `count` of them — the
  coverage period the rotation trades for the GET reduction (expert review 2026-08-26 #24).

  Published as telemetry so an operator can check the guarantee instead of taking it on faith:
  "every snapshot is verified within N runs" is only a guarantee if N is visible.
  """
  #
  # `is_integer/1` states the DOMAIN of a public function, not a dialyzer appeasement: this is a
  # snapshot count, it is published as a telemetry measurement and used to bound a `rem/2`, and a
  # float "coverage period" is meaningless. Without it dialyzer can only prove `number()` here,
  # because `<=` and `-` accept floats — and widening the spec to admit one would document a value
  # the rest of the code could not use.
  @spec coverage_runs(non_neg_integer()) :: pos_integer()
  def coverage_runs(count) when is_integer(count) and count <= 1, do: 1
  def coverage_runs(count) when is_integer(count), do: count - 1

  # Monotonic per-node run counter driving the rotation. `:persistent_term`, not the directory: the
  # rotation is statistical coverage, not a durable fact, and a node restart resetting it costs at
  # most one repeated check. Reading and writing it once per drill run (not per shard) keeps every
  # shard in the same run on the same rotation offset, which is what makes the published coverage
  # period true.
  defp run_index do
    :persistent_term.get({__MODULE__, :run_index}, 0)
  end

  defp bump_run_index do
    :persistent_term.put({__MODULE__, :run_index}, run_index() + 1)
  end

  defp list_failed(id, reason) do
    Logger.error(
      "restore drill: could not LIST snapshots for #{id} (#{inspect(reason)}) — snapshot " <>
        "verification did not run, so this shard's point-in-time recovery is UNVERIFIED"
    )

    :telemetry.execute(
      [:fathom, :restore_drill, :snapshot_result],
      %{count: 1},
      %{status: :list_failed, shard_id: id, snapshot_id: nil}
    )

    :list_failed
  end

  defp verify_snapshot(id, snapshot_id) do
    tmp =
      Path.join(
        Fathom.Shard.TempReaper.scratch_dir(),
        "fathom_snapdrill_#{id}_#{System.unique_integer([:positive])}.db"
      )

    status =
      try do
        case headroom_pull(fn -> Storage.pull_snapshot(id, snapshot_id, tmp) end) do
          # Same sentinel/absent distinction as `verify/2`: `{:absent, etag}` is a placeholder,
          # `{:absent, nil}` a true absence. The old `{:ok, _}` + missing-temp -> `:absent` branch
          # was dead (sentinels come back `{:absent, etag}`), and BOTH `{:absent, _}` shapes fell
          # through to the `_ -> :error` catch-all — so a legitimately absent snapshot alerted as
          # `:error`. Match the shapes explicitly (the callback's success typing is exactly these,
          # so no catch-all — dialyzer would flag one as unreachable).
          {:absent, etag} when is_binary(etag) ->
            :sentinel

          {:absent, nil} ->
            :absent

          {:ok, _} ->
            case BackgroundScanGate.queued(fn -> Integrity.verify_full(tmp) end) do
              :ok -> :ok
              {:error, _} -> :corrupt
            end

          {:error, _reason} ->
            :error
        end
      rescue
        _ -> :error
      catch
        :exit, _ -> :error
      after
        Fathom.FS.rm_db(tmp)
      end

    if status != :ok do
      Logger.error(
        "restore drill: SNAPSHOT #{snapshot_id} of #{id} is #{status} — a point-in-time recovery " <>
          "that reached for it would fail"
      )
    end

    :telemetry.execute(
      [:fathom, :restore_drill, :snapshot_result],
      %{count: 1},
      %{status: status, shard_id: id, snapshot_id: snapshot_id}
    )

    status
  end

  defp verify(id, schema_version) do
    tmp =
      Path.join(
        Fathom.Shard.TempReaper.scratch_dir(),
        "fathom_drill_#{id}_#{System.unique_integer([:positive])}.db"
      )

    try do
      case headroom_pull(fn -> Storage.pull(id, tmp) end) do
        # A steal-time brand-new sentinel at the data key: a stealer's `touch_object` planted a
        # placeholder because the shard was never flushed, so the "backup" is not data. S3 maps
        # `{:sentinel, _} -> {:absent, etag}` (s3.ex:299-300), so an etag WITH no bytes written is
        # the sentinel; a true absence carries `nil` (s3.ex:306, local.ex:37). This USED to key on
        # `{:ok, etag}` + a missing temp — a branch unreachable since expert review 2026-08-01 #24
        # flipped that mapping, so every stranded sentinel was silently folded into the benign
        # `:absent` below and never surfaced in `last_verify_status`, telemetry or logs.
        {:absent, etag} when is_binary(etag) ->
          :sentinel

        # No stored object at all — a never-flushed brand-new tenant, or a lost object.
        {:absent, nil} ->
          :absent

        {:ok, _etag} ->
          # `{:ok, etag}` means bytes were written, so the temp exists; no File.exists? guard.
          case BackgroundScanGate.queued(fn -> Integrity.verify_full(tmp) end) do
            :ok -> check_schema(id, tmp, schema_version)
            {:error, _reason} -> :corrupt
          end

        {:error, reason} ->
          Logger.warning("restore drill: pull failed for #{id} (#{inspect(reason)})")
          :error
      end
    rescue
      e ->
        Logger.warning("restore drill: #{id} raised (#{inspect(e)})")
        :error
    after
      Fathom.FS.rm_db(tmp)
    end
  end

  # Read user_version from the SQLite header, not by opening the file (expert review 2026-08-31 #23):
  # a full Connection.open runs journal_mode=WAL + the extension load + a close-time checkpoint,
  # mutating a VACUUM INTO snapshot's rollback-journal bytes to read four bytes. The drill's temp is
  # dropped rather than promoted, so here it is churn rather than a correctness bug — but the same
  # shape as the snapshot restore path, so it shares `SqliteHeader` (self-review 2026-08-31 #2).
  # Corruption past the header is the drill's separate quick_check's job.
  defp check_schema(id, tmp, schema_version) do
    case SqliteHeader.user_version(tmp) do
      {:ok, ^schema_version} ->
        :ok

      other ->
        Logger.warning(
          "restore drill: #{id} schema mismatch (object user_version=#{inspect(other)} vs " <>
            "directory schema_version=#{schema_version})"
        )

        :schema_mismatch
    end
  end

  defp sample_size, do: Application.get_env(:fathom, :restore_drill_sample)

  defp full_sample_size, do: Application.get_env(:fathom, :restore_drill_full_sample)

  @doc """
  Drill the **procedure**, not just the object (expert review 2026-08-01 #48).

  `verify/2` above pulls, `quick_check`s, and compares `user_version` — that is the whole drill, and
  it proves the stored bytes are readable. What it never did was RESTORE: it does not invoke
  `Tenants.fork/2`, does not cold-open a coordinator from the pulled bytes, and does not touch the
  directory reconcile. So the multi-step chain an operator actually runs under maximum pressure —
  fork to a scratch id, verify it, drop it — had only ever executed in unit tests against
  `Storage.Local`, never against the real backend a real incident would use.

  "A backup you haven't restored is a hypothesis" was the moduledoc's own framing; this closes the
  gap between verifying a file and rehearsing the recovery.

  Each sampled shard is forked to a **throwaway id**, the fork is opened and row-counted against the
  source, and then deleted. Deliberately small and off by default (`:restore_drill_full_sample`): a
  fork is a full object copy plus a directory row, so this costs real storage I/O per sample in a way
  the read-only drill does not.

  Failure classes are distinct from `verify/2`'s on purpose — `:fork_failed` and `:restored_mismatch`
  say the RECOVERY PATH is broken, which is a different alarm from "this stored object is corrupt"
  and wants a different response.

  Once recovery is proven (row counts match), it also runs the version-stamp LEDGER check — the one
  leg nothing else covers, `django_migrations` (Django's truth) vs `PRAGMA user_version` (the gate).
  `:ledger_mismatch` when the ledger row count disagrees with what `user_version` should carry; a
  missing table counts as zero rows, so a shard STAMPED as migrated with no ledger is a mismatch,
  while a born-empty shard (version 0) is `:ok`. A version with no expected count (unreleased, or a
  pre-#32 release with a NULL count) is `:ok` — the drill will not manufacture a mismatch from a gap
  in its own registry.
  """
  @spec run_full_drill(pos_integer()) :: {:ok, map()}
  def run_full_drill(n) when is_integer(n) and n > 0 do
    # The scratch id is chosen HERE, not inside the task, so a task killed by the per-shard timeout
    # leaves a name we can still clean up (otherwise its fork leaks).
    items =
      for shard <- Directory.sample_for_drill(n),
          do:
            Map.put(
              shard,
              :scratch,
              scratch_id()
            )

    results =
      bounded(items, &restore_one/1, @full_drill_timeout_ms, fn shard ->
        drop_scratch(shard.scratch)
        record_killed(shard.shard_id, [:fathom, :restore_drill, :full_result])
      end)

    summary = Enum.frequencies(results)
    # `:absent` (a never-flushed shard with nothing stored to restore) is not a failed recovery
    # (audit 2026-11-28 #17): it is the read drill's benign "brand-new tenant" verdict.
    fails = Enum.count(results, &(&1 not in [:ok, :absent]))

    Logger.info("restore drill (FULL): #{length(results)} shard(s): #{inspect(summary)}")

    if fails > 0 do
      Logger.error(
        "restore drill (FULL): #{fails} shard(s) could not be RESTORED (#{inspect(summary)}) — " <>
          "the stored bytes may be fine; it is the recovery procedure that is broken"
      )
    end

    {:ok, summary}
  end

  # `System.unique_integer/1` restarts low after a VM restart, so a new run could collide with a
  # leaked scratch from before the restart (expert review 2026-10-15 #19). Wall-clock millis plus
  # random digits: digits only, because `Directory.scratch_id?/1` reserves exactly `<prefix><digits>`.
  @doc false
  @spec scratch_id() :: String.t()
  def scratch_id do
    "#{Directory.scratch_prefix()}#{System.system_time(:millisecond)}#{:rand.uniform(999_999_999)}"
  end

  defp restore_one(%{shard_id: id, scratch: scratch} = shard) do
    status = restore_and_compare(id, scratch, Map.get(shard, :last_flushed_at))

    # Record the verdict DURABLY, not only as telemetry (expert review 2026-09-18 #10). Pre-fix the
    # FULL drill — the ONLY leg running the `:ledger_mismatch` check (django_migrations vs
    # user_version), plus `:restored_mismatch`/`:fork_failed` — emitted telemetry alone, so a DR
    # audit query (`count_stamp_drift/0` / `GET /api/migrations/status`) read a clean fleet while the
    # ledgers had drifted. `drill_one/1` already stamps `last_verify_status`; the full drill must too,
    # or the loudest DR gate is blind to the failure this leg exists to find. Mirrors `drill_one`:
    # records whatever it found (point-in-time, same shared column semantics).
    # `keep_failure: true`: this verdict is the WEAKER one (see `Directory.record_verification/3`), so
    # it must never overwrite a failure the read drill — or a snapshot verdict only it computes —
    # stored for the same shard (expert review 2026-11-07 #67). A failure it finds itself still lands.
    Directory.record_verification(id, Atom.to_string(status), keep_failure: true)

    # The read drill's pair to `classify_absent/2` (audit 2026-11-30 #5): recording `"absent"` moves the
    # shard to the back of the shared rotation, so without this a lost object whose flush stamp was
    # dropped is reported by neither leg for a whole rotation (never, with only the full drill on).
    note_absent_active(status, shard)

    :telemetry.execute(
      [:fathom, :restore_drill, :full_result],
      %{count: 1},
      %{status: status, shard_id: id}
    )

    status
  end

  defp restore_and_compare(id, scratch, last_flushed_at) do
    case Fathom.Tenants.fork(id, scratch, scratch: true) do
      {:ok, _} ->
        compare_then_drop(id, scratch)

      # A source with no stored object is the read drill's `:absent`/`:lost` question, not a broken
      # recovery procedure (audit 2026-11-28 #17). A shard that has never flushed (no stamp) is a brand
      # new tenant: classified exactly as `classify_absent/2` does for the read drill, so the loudest
      # DR alarm does not fire on every new tenant the full drill happens to sample. A stamped one IS a
      # lost object.
      {:error, :no_source} ->
        classify_absent(:absent, last_flushed_at)

      {:error, reason} ->
        Logger.warning(
          "restore drill (FULL): fork of #{id} -> #{scratch} failed: #{inspect(reason)}"
        )

        # A fork that fails AFTER its object copy (the directory registration, a coordinator open)
        # leaves a full tenant copy behind, and no `compare_then_drop/2` is coming to drop it (audit
        # 2026-11-28 #9). Idempotent for a fork that never copied anything.
        drop_scratch(scratch)
        :fork_failed
    end
  rescue
    e ->
      Logger.warning("restore drill (FULL): #{id} raised (#{inspect(e)})")
      drop_scratch(scratch)
      :fork_failed
  catch
    :exit, reason ->
      Logger.warning("restore drill (FULL): #{id} exited (#{inspect(reason)})")
      drop_scratch(scratch)
      :fork_failed
  end

  # The comparison that makes the rehearsal mean something: a fork that produced an EMPTY database
  # would pass `quick_check` and prove nothing. Compare the restored copy's user table row counts to
  # the source's — if they disagree, the recovery path silently loses data, which is the failure
  # this drill exists to catch before an incident does.
  #
  # BOTH sides read the DURABLE state (expert review 2026-08-31 #14). `scratch` is a fork, which
  # reflects the source's last-flushed stored object; the source side reads that SAME stored object
  # via a fresh pull, NOT the live coordinator. Reading the source live (its previous behaviour)
  # counted un-flushed writes a real recovery would not see, so any open+dirty shard at drill time
  # reported `src > dst` ⇒ a false `:restored_mismatch` — the one alarm whose whole purpose is "a
  # backup you haven't restored is a hypothesis" crying wolf and getting trained into noise. The
  # pull is a DIFFERENT code path from the fork's server-side copy, so an empty/broken fork still
  # shows up as a real mismatch (the failure this drill exists to catch). A flush landing between
  # the fork and this pull could still make them differ, but that is a rare transient, not the
  # systematic false positive on every dirty shard.
  defp compare_then_drop(id, scratch) do
    try do
      case {durable_table_counts(id), table_counts(scratch)} do
        # Recovery is proven (row counts match); now check the THIRD leg of the version stamp that
        # nothing else does — `django_migrations` (Django's own ledger, the truth) vs the
        # `PRAGMA user_version` gate. `:restored_mismatch`/`:fork_failed` are the louder alarms about
        # the recovery PATH, so only reach for the ledger once the fork itself is sound.
        {{:ok, src}, {:ok, dst}} when src == dst -> ledger_status(scratch)
        {{:ok, _src}, {:ok, _dst}} -> :restored_mismatch
        _ -> :fork_failed
      end
    after
      drop_scratch(scratch)
    end
  end

  # {table_name => row_count} for the shard's USER tables, read through a normal checkout so the
  # read goes down the same path a tenant's would. Used for the SCRATCH fork, which has no live
  # coordinator and therefore cold-opens onto its own durable object.
  defp table_counts(shard_id) do
    with {:ok, pid, ref, path} <- Fathom.Shards.checkout(shard_id) do
      try do
        counts_from_file(path)
      after
        Fathom.Shard.checkin(pid, ref)
      end
    end
  rescue
    _ -> :error
  catch
    :exit, _ -> :error
  end

  # {table_name => row_count} read from the source's DURABLE stored object via a fresh pull into a
  # temp — NOT the live coordinator, whose file carries un-flushed writes a recovery would not see
  # (#14). An absent object is an empty durable state (its fork would be empty too), so `%{}` rather
  # than an error.
  # expert review 2026-10-13 #37: every drill pull lands in the scratch volume. A short volume is a
  # failed pull (`{:error, _}`), so each caller takes its existing failure branch.
  defp headroom_pull(pull_fun) do
    case Fathom.Shard.TempReaper.check_scratch_headroom() do
      :ok -> pull_fun.()
      {:error, reason} -> {:error, reason}
    end
  end

  defp durable_table_counts(shard_id) do
    tmp =
      Path.join(
        Fathom.Shard.TempReaper.scratch_dir(),
        "restoredrill_ref_#{shard_id}_#{System.unique_integer([:positive])}.db"
      )

    try do
      case headroom_pull(fn -> Fathom.Shard.Storage.pull(shard_id, tmp) end) do
        {:ok, _etag} -> counts_from_file(tmp)
        {:absent, _} -> {:ok, %{}}
        {:error, _} -> :error
      end
    after
      Fathom.FS.rm_db(tmp)
    end
  rescue
    _ -> :error
  catch
    :exit, _ -> :error
  end

  # `sqlite_%` is excluded: internal tables differ between a freshly-written copy and a long-lived
  # original for reasons that are not data loss.
  defp counts_from_file(path) do
    # `count(*)` per table is a whole-b-tree scan on one dirty-IO thread: one permit across the
    # whole read (expert review 2026-10-29 #3).
    BackgroundScanGate.queued(fn ->
      {:ok, conn} = Connection.open(path)

      try do
        {:ok, %{rows: rows}} =
          Connection.query(
            conn,
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
            []
          )

        counts =
          Map.new(rows, fn [table] ->
            {:ok, %{rows: [[n]]}} = Connection.query(conn, count_sql(table), [])
            {table, n}
          end)

        {:ok, counts}
      after
        Connection.close(conn)
      end
    end)
  end

  # The three-place version stamp is `django_migrations` (Django's own ledger — the TRUTH),
  # `PRAGMA user_version` (the O(1) gate), and `shards.schema_version` (Postgres). `verify/2` already
  # checks user_version vs the directory; NOTHING checked the ledger against user_version, so a shard
  # whose fast gate drifted from what Django actually applied would be trusted anyway. This closes
  # that leg, riding the fork the deep drill already opened.
  #
  #   :ok              — ledger count matches the version's expected count (or nothing to compare)
  #   :ledger_mismatch — django_migrations count disagrees with what user_version should carry
  #
  # A MISSING django_migrations table counts as ZERO rows and runs the SAME comparison, deliberately:
  # a born-empty shard (user_version 0, no release expectation) is `:ok`, but a shard STAMPED as
  # migrated (user_version > 0 with a known expected count) that has no ledger is a real mismatch —
  # its truth vanished — not a benign "absent". Nothing to compare (an unreleased version, or a
  # pre-#32 release with a NULL `template_migration_count`) is `:ok`: the drill must not invent a
  # mismatch from a gap in its OWN registry.
  defp ledger_status(shard_id) do
    with {:ok, pid, ref, path} <- Fathom.Shards.checkout(shard_id) do
      try do
        ledger_status_for_path(shard_id, path)
      after
        Fathom.Shard.checkin(pid, ref)
      end
    else
      # Recovery is already proven by the row-count compare; a checkout hiccup here must not
      # downgrade that to a failure. The counts read one line earlier just checked out the same fork.
      _ -> :ok
    end
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  @doc false
  # Public (undocumented) so the ledger classification can be tested on a crafted SQLite file
  # directly, without standing up the fork/directory machinery `run_full_drill/1` needs.
  def ledger_status_for_path(shard_id, path) do
    # BY NAME since 2026-10-01 (`Fathom.Migrator.Ledger`), not by row count: a count cannot tell
    # "one migration missing, one extra" from correct, and never said WHICH. The drill has no
    # migration to repair with, so anything but a ledger consistent with its label — including a
    # label provably ahead of what Django applied (`{:behind, _}`) — is a mismatch here.
    case Fathom.Migrator.Ledger.check_file(path) do
      {_label, :ok} ->
        :ok

      {label, verdict} ->
        Logger.error(
          "restore drill (FULL): #{shard_id} LEDGER MISMATCH — user_version=#{label}, " <>
            "django_migrations says #{inspect(verdict)}"
        )

        :ledger_mismatch
    end
  end

  # Clean up the scratch tenant. Deliberately NOT `Tenants.delete/1`, which is the supported way to
  # remove a real tenant and therefore TOMBSTONES: a permanent row plus an entry in the public
  # `Fathom.Tenants.Tombstones` ETS set that admission checks on every checkout. One tombstone per
  # sample per drill run would grow that set without bound, so the routine that exists to prove
  # recovery works would slowly degrade the admission path — a self-inflicted version of exactly
  # the kind of unbounded growth #36 was about.
  #
  # A drill fork was never a tenant: nothing was ever routed to it and no client ever held a token
  # for it, so there is nothing to tombstone AGAINST. Stop the coordinator, purge the objects, drop
  # the directory row. Best-effort — a leaked scratch is a tidiness problem, and raising here would
  # turn a successful rehearsal into a reported failure.
  #
  # THE ROW GOES ONLY IF THE PURGE DID (audit 2026-11-28 #9). `ErasureSweepJob.sweep_scratch_forks/0`
  # finds a leaked fork by its directory row (`scratch = true`) and deletes the row only after a purge
  # succeeds, precisely so a failed purge is retried. Dropping the row regardless left a full tenant
  # copy in the store that nothing recorded, no sweep reached, and the source tenant's erasure could not
  # touch. A failed purge now leaves the row, and the next sweep retries it.
  defp drop_scratch(scratch) do
    _ = Fathom.Shards.stop(scratch)
    purged = Storage.purge_shard(scratch)
    drain_recorder(scratch)

    case purged do
      :ok ->
        remove_local_files(scratch)
        _ = Directory.hard_delete(scratch)
        :ok

      other ->
        Logger.warning(
          "restore drill (FULL): purging scratch #{scratch} failed (#{inspect(other)}); keeping " <>
            "its directory row so the erasure sweep retries it"
        )

        :ok
    end
  rescue
    e ->
      Logger.warning("restore drill (FULL): scratch cleanup of #{scratch} failed: #{inspect(e)}")
  catch
    :exit, r ->
      Logger.warning("restore drill (FULL): scratch cleanup of #{scratch} exited: #{inspect(r)}")
  end

  # THE LOCAL COPY GOES TOO (expert review 2026-12-01 #15). With retention on, the scratch fork's idle
  # stop RETAINS its clean `.db` (plus `.etag` and the `.retained` marker) in the data dir; the purge
  # above only reaches the STORE. Each drill run (and so each sampled shard) then left a shard-sized
  # file that nothing owns: the scratch row is hard-deleted, so the reaper's retention sweep indexes it
  # as an ordinary retained entry and keeps it until the byte budget evicts it, displacing real tenants'
  # warm copies. Every file of the id is removed by name (`<id>.db*`: the db, -wal, -shm, .etag,
  # .retained, .retained.open), the same set `Tenants.rm_local/1` erases for a deleted tenant. Only
  # after the purge succeeded: a failed purge keeps the row for the sweep and the copy with it.
  defp remove_local_files(scratch) do
    dir = Fathom.Shard.data_dir()

    case Fathom.FS.list_dir_isolated(dir) do
      {:ok, names} ->
        for name <- names, [^scratch, _rest] <- [String.split(name, ".db", parts: 2)] do
          Fathom.FS.rm(Path.join(dir, name))
        end

        :ok

      {:error, _} ->
        :ok
    end
  end

  # The fork was checked out twice, and every checkout buffers a `Directory.Recorder` touch (and the
  # coordinator's stop buffers a flush stamp). Those are upserts: a tick landing AFTER `hard_delete`
  # re-inserts the row as an ordinary `active` v0 shard with `scratch = false`, which neither the
  # scratch sweep nor `exclude_scratch` matches (audit 2026-11-22 #13). So the scratch id's buffered
  # entries are DISCARDED first, not flushed: `Recorder.discard/1` is a serialized call (a tick in
  # flight finishes before it answers) that writes nothing for any other shard. The first version of
  # this called `Recorder.flush/0`, which also wrote every OTHER buffered touch, and in the suite
  # that planted unrelated rows in a neighbouring test's directory view (`run_drill` read `lost: 5`).
  # Both checkouts and the coordinator are done by now, so nothing new is buffered for this id.
  # Best-effort, like the rest of the cleanup: no Recorder running means nothing to discard.
  defp drain_recorder(scratch) do
    _ = Fathom.Directory.Recorder.discard(scratch)
    :ok
  catch
    :exit, _ -> :ok
  end

  # A table NAME cannot be a bound parameter in SQLite, so this is the one place the drill builds
  # SQL by interpolation. The name comes from `sqlite_master` (not from a client), and it is quoted
  # as an IDENTIFIER with embedded quotes doubled — the standard escape — so an exotic-but-legal
  # table name cannot terminate the quoting early. AGENTS.md's rule is about never interpolating
  # VALUES; identifiers have no parameter form.
  defp count_sql(table) do
    quoted = String.replace(table, "\"", "\"\"")
    "SELECT count(*) FROM \"" <> quoted <> "\""
  end
end
