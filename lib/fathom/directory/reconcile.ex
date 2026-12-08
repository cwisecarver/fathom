defmodule Fathom.Directory.Reconcile do
  @moduledoc """
  Cross-store DR reconciliation (expert review 2026-07-19 #6). Fathom's correctness state is split
  across two stores that can be restored independently: the Postgres **directory** and object
  **storage** (shard bytes, tombstones, token floors). A Postgres point-in-time restore rolls the
  directory back and can desync it from storage — resurrecting deleted tenants, un-revoking tokens,
  and rewinding `schema_version` so the laggard sweep replays a migration onto an already-migrated
  file and quarantines it.

  This sweep realigns the directory to the authoritative durable facts in storage, and is the
  DR-completion step: **run it (with `--fix`) after a Postgres restore, before reopening traffic.**
  It reconciles four facts, each already backstopped in storage:

    * **`schema_version`** ← the shard file's `PRAGMA user_version`. The file lives in storage (not
      Postgres), so its version survives a directory restore and is the source of truth.
    * **`token_version`** ← the durable revocation floor (`Storage.read_token_floor/1`, #6b). Raised,
      never lowered, so a restore can't un-revoke. The OTHER direction too (expert review 2026-11-07
      #30): a directory that is ahead of its storage mirror (the revoke-time mirror write is
      best-effort) is written back to storage, monotonically — including for `deleted` rows, whose
      floor is what keeps a reused id from inheriting the old holder's tokens.
    * **deleted status** ← the durable tombstones (`Storage.tombstoned_ids/0`, #6a). A storage
      tombstone with no `deleted` directory row is re-tombstoned.
    * **`retained_version`** ← the retained `<shard>@<version>` copy. A pointer to a copy storage no
      longer holds is cleared (the copy's presence is the fact, and a PITR can resurrect a pointer
      that `RetirementJob` already retired). An unreachable store is reported, never cleared.

  Suspension state is **not** recoverable from a Postgres PITR: a restored directory can show a
  tenant active that was suspended after the restore point, and nothing here reconciles it. A PITR
  is not a supported DR path for suspension state (expert review 2026-10-15 #24, decision D15): the
  operator must re-apply any suspension made after the restore point.

  Storage objects with no directory row (orphans) are not reported yet: finding them needs a
  paginated listing of every shard object in both backends, which is parked (expert review
  2026-10-15 #24).

  `run/1` returns a list of finding maps; with `fix: true` it applies the corrections. Read-only by
  default (a dry run). `deleted` rows are skipped for the object/version checks (their file is gone).
  Operator tooling — pulls each shard's object to read its header — so scope with `:limit` or run off
  the hot path.
  """

  alias Fathom.Directory
  alias Fathom.Shard.Storage
  alias Fathom.Tenants

  # Rows reconciled at once. Each is a couple of small ranged reads (expert review 2026-10-12 #19),
  # so this is bounded well under the HTTP pool; the old serial whole-object pull took
  # rows x (RTT + object size / bandwidth) in the one run that has to finish before traffic reopens.
  @default_concurrency 16
  # Per row: a ranged GET plus the token-floor read. Never `:infinity`.
  @row_timeout_ms 60_000

  @type finding :: %{
          required(:shard_id) => String.t(),
          required(:kind) => atom(),
          optional(any) => any
        }

  @spec run(keyword()) :: [finding()]
  def run(opts \\ []) do
    fix? = Keyword.get(opts, :fix, false)
    # Perf review 2026-10-14 #31: the DR-completion run is bounded by rows / concurrency x per-row
    # RTT, and it must finish before traffic reopens, so at 1M+ shards 16 is a floor an operator
    # needs to raise (`--concurrency N`). Keep it under the HTTP pool.
    concurrency = max(Keyword.get(opts, :concurrency) || @default_concurrency, 1)

    # Stream, don't materialize (expert review 2026-07-24 #15). a materializing read of the whole table loaded EVERY row
    # as a struct and `:limit` was then applied in Elixir — so `--limit 100` still pulled the whole
    # table, and at fleet scale that is hundreds of MB in one process: an OOM, not a slow query.
    # This is the documented DR-completion step ("run it with --fix after a Postgres restore, before
    # reopening traffic"), so it failed exactly when the fleet was already down.
    # Chunked so a task that exits (timeout/kill) can be attributed to its row: `async_stream`
    # reports `{:exit, reason}` without the input, and "skipped silently" made a brownout look like
    # a clean fleet (expert review 2026-10-12 #6).
    findings =
      Directory.all_paged()
      |> apply_limit(Keyword.get(opts, :limit))
      |> Stream.chunk_every(concurrency * 4)
      |> Enum.flat_map(fn rows ->
        rows
        |> Task.async_stream(&reconcile_row(&1, fix?),
          max_concurrency: concurrency,
          timeout: @row_timeout_ms,
          on_timeout: :kill_task,
          ordered: true
        )
        |> Enum.zip(rows)
        |> Enum.flat_map(fn
          {{:ok, findings}, _row} ->
            findings

          {{:exit, reason}, row} ->
            [%{shard_id: row.shard_id, kind: :unreadable, fact: :row, reason: unreadable(reason)}]
        end)
      end)

    findings ++ reconcile_tombstones(deleted_ids(), fix?)
  end

  # The deleted set comes from its own indexed query rather than from the walked rows. Two reasons:
  # the stream is consumed once (rebuilding the set would mean a second full walk), and under
  # `:limit` the old shape only saw the deleted rows inside the limit window, so a storage tombstone
  # whose directory row fell outside it was reported as missing. This selects ids only — binaries,
  # not structs — and is served by `shards_deleted_index`.
  defp deleted_ids, do: MapSet.new(Directory.deleted_shard_ids())

  defp apply_limit(stream, n) when is_integer(n) and n > 0, do: Stream.take(stream, n)
  defp apply_limit(stream, _), do: stream

  # A deleted row's object is purged — nothing to read; it's covered by the tombstone check instead.
  # Its token floor is NOT covered by anything else, though: `Tenants.delete/1` raises the floor so a
  # reused id cannot inherit the old holder's tokens, and the mirror in storage is what a hard-deleted
  # row leaves behind (expert review 2026-11-07 #1/#30). Backfill that one direction (never raise the
  # directory from storage on a row nothing mints from); a row never raised has nothing to mirror.
  defp reconcile_row(%{status: "deleted", token_version: v} = row, fix?)
       when is_integer(v) and v > 1,
       do: reconcile_token(row, fix?, false)

  defp reconcile_row(%{status: "deleted"}, _fix?), do: []

  defp reconcile_row(row, fix?) do
    reconcile_schema(row, fix?) ++
      reconcile_token(row, fix?, true) ++ reconcile_retained(row, fix?)
  end

  # `retained_version` names the retained `<shard>@<version>` copy that a revert restores from. A
  # Postgres PITR can roll the directory back to a moment when that pointer was still set, after
  # `RetirementJob` had already dropped the copy from storage, so a revert would aim at an object
  # that is not there. The copy's presence is the authoritative fact, so a pointer to an absent copy
  # is cleared (conditionally: `clear_retained_version/2` only clears while the column still names
  # that version). A store error is `:unreadable`, never a clear: the copy may well be there.
  defp reconcile_retained(%{retained_version: nil}, _fix?), do: []

  defp reconcile_retained(row, fix?) do
    version = row.retained_version

    case Storage.version_state(row.shard_id, version) do
      :present ->
        []

      :absent ->
        fixed? = fix? and Directory.clear_retained_version(row.shard_id, version) == :ok
        [%{shard_id: row.shard_id, kind: :retained_drift, version: version, fixed: fixed?}]

      {:error, reason} ->
        [%{shard_id: row.shard_id, kind: :unreadable, fact: :retained, reason: reason}]
    end
  end

  defp reconcile_schema(row, fix?) do
    case stored_user_version(row.shard_id) do
      :missing ->
        [%{shard_id: row.shard_id, kind: :missing_object}]

      {:ok, uv} when is_integer(uv) and uv != row.schema_version ->
        fixed? =
          fix? and match?({:ok, _}, Directory.reconcile_schema_version(row.shard_id, uv))

        [
          %{
            shard_id: row.shard_id,
            kind: :schema_drift,
            from: row.schema_version,
            to: uv,
            fixed: fixed?
          }
        ]

      {:error, reason} ->
        [%{shard_id: row.shard_id, kind: :unreadable, fact: :schema, reason: reason}]

      _ ->
        []
    end
  end

  # Both directions of the floor, each one-sided (expert review 2026-11-07 #30):
  #
  #   * storage > directory → raise the directory (a PITR rewound it; never lowers).
  #   * storage < directory (or absent) while the directory has been raised → backfill storage. The
  #     mirror is written best-effort at revoke/rotate time, so a store blip leaves it stale — and a
  #     stale mirror is exactly what a later PITR would faithfully restore the directory to, un-revoking
  #     tokens. This direction did not exist; the comment in `HranaAuth` claiming "the reconcile sweep
  #     backfills it" was false. `put_token_floor/2` is monotonic, so a racing revoke can't be lowered.
  #
  # A directory at the default 1 has nothing to mirror (the floor is only ever written on a bump).
  defp reconcile_token(row, fix?, directory_may_rise?) do
    current = row.token_version || 0

    case Storage.read_token_floor(row.shard_id) do
      {:ok, floor} when directory_may_rise? and is_integer(floor) and floor > current ->
        fixed? = fix? and Directory.raise_token_version(row.shard_id, floor) == 1
        [%{shard_id: row.shard_id, kind: :token_drift, from: current, to: floor, fixed: fixed?}]

      {:ok, floor} when current > 1 and (is_nil(floor) or floor < current) ->
        fixed? = fix? and Storage.put_token_floor(row.shard_id, current) == :ok

        [
          %{
            shard_id: row.shard_id,
            kind: :token_backfill,
            from: floor,
            to: current,
            fixed: fixed?
          }
        ]

      {:error, reason} ->
        [%{shard_id: row.shard_id, kind: :unreadable, fact: :token, reason: reason}]

      _ ->
        []
    end
  end

  defp reconcile_tombstones(deleted, fix?) do
    case Storage.tombstoned_ids() do
      {:ok, ids} ->
        for id <- ids, not MapSet.member?(deleted, id) do
          fixed? = fix? and match?({:ok, _}, Directory.tombstone(id))
          %{shard_id: id, kind: :orphan_tombstone, fixed: fixed?}
        end

      {:error, reason} ->
        [%{shard_id: "(tombstones)", kind: :unreadable, fact: :tombstones, reason: reason}]
    end
  end

  defp unreadable(:timeout), do: :timeout
  defp unreadable(reason), do: reason

  # The stored object's header `user_version`, via a RANGED read (`Storage.object_user_version/1`)
  # instead of pulling the whole object to a scratch file (expert review 2026-10-12 #19: at fleet
  # scale a DR sweep downloaded every shard in full, serially, to read four bytes). `:missing` when
  # the object is absent (a dangling directory row, or a steal sentinel — `{:absent, _}` never reads
  # as a version 0, expert review 2026-08-01 #24). Best-effort: a storage error yields
  # `{:error, _}`, which reconcile_schema reports as an `:unreadable` finding (never a false drift,
  # and never a silent skip: expert review 2026-10-12 #6). `{:header_unreachable, _}` takes the same
  # full-pull fallback as `Tenants.copied_version/1`.
  defp stored_user_version(shard_id) do
    case Tenants.copied_version(shard_id) do
      {:ok, uv} -> {:ok, uv}
      {:error, :dst_object_missing} -> :missing
      {:error, reason} -> {:error, reason}
    end
  end
end
