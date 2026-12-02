defmodule Fathom.Migrator.Copy do
  @moduledoc """
  Builds a shard's next version: copy the old database file, then replay the
  version's captured Django SQL onto the copy and stamp the version.

  The captured statements (DDL plus Django's own `INSERT INTO django_migrations`
  bookkeeping) are replayed verbatim in a single transaction, so the new file ends
  up exactly as if Django had migrated the shard directly — its `django_migrations`
  table stays consistent for free. `PRAGMA user_version = N` is stamped after the
  commit as an O(1) version gate (and the crash-recovery signal). On any replay
  error the transaction rolls back, leaving the copy at the old schema.
  """
  alias Fathom.Migrator.{RowCounts, Transform}
  alias Fathom.Shard.{BackgroundScanGate, Connection}

  require Logger

  @doc """
  Copies `source_path` to `dest_path`, replays `statements` onto the copy, and
  stamps `PRAGMA user_version = version`. Returns `:ok` or `{:error, reason}`
  (leaving `dest_path` at the old schema on a replay error).
  """
  @typedoc """
  One replayable statement: the SQL and the values to BIND to it, never interpolated.

  The pair is the whole point. Django sends parameterized SQL — its bookkeeping row is
  `INSERT INTO django_migrations … VALUES (?, ?, ?)` — and storing the text alone made every
  replay bind NULL and die on `django_migrations.app NOT NULL`, so no captured migration could be
  replayed onto a tenant at all (fixed in `beff929`). That fix changed `replay_each/2`, the
  capture, the release row and every caller — but not this spec, which still said `[String.t()]`.
  Dialyzer caught it from `Fathom.Bench`, which passes pairs and was therefore reported as a call
  that "will not succeed".
  """
  @type statement :: {String.t(), [term()]}

  @spec migrate(Path.t(), Path.t(), non_neg_integer(), [statement()]) :: :ok | {:error, term()}
  def migrate(source_path, dest_path, version, statements),
    do: migrate_chain(source_path, dest_path, [{version, statements}])

  @doc """
  Copies `source_path` to `dest_path` and replays a CHAIN of versions in order
  (round-2 #9: a multi-step laggard must apply every intermediate version's
  statements, not just the target's). Each step runs in its own transaction and
  stamps its `user_version` after commit, so a failure mid-chain leaves the copy
  at the last fully-applied version — never half a step. Returns `:ok` or
  `{:error, reason}`; `{:error, :background_scan_busy}` when the replay could not get a
  `Fathom.Shard.BackgroundScanGate` permit in time (nothing replayed; the caller retries later).

  A step is `{version, statements}` or, since expert review 2026-08-01 #26,
  `{version, statements, transform}` — the name of a module implementing
  `Fathom.Migrator.Transform`, run **inside the same transaction, after the DDL**.

  `opts[:shard_id]` is passed to the transform so it knows whose data it is operating on. It is
  REQUIRED when any step carries a transform: a backfill that does not know its tenant is either
  wrong or does not need to be a transform at all, and defaulting it to `nil` would hide the
  mistake behind a `nil` argument.
  """
  @spec migrate_chain(Path.t(), Path.t(), [tuple()], keyword()) :: :ok | {:error, term()}
  def migrate_chain(source_path, dest_path, chain, opts \\ []) do
    shard_id = Keyword.get(opts, :shard_id)

    with :ok <- validate_transforms(chain, shard_id),
         :ok <- copy_file(source_path, dest_path) do
      # Only the SQLite portion (replay + fold) holds the permit, never the file copy above: it is
      # the part that parks a dirty-IO thread per statement (`INSERT ... SELECT`, `CREATE INDEX`,
      # the TRUNCATE fold) for as long as the shard is big. `{:error, :background_scan_busy}` if no
      # permit came free within `:background_scan_wait_ms`; the migration job snoozes on it, and the
      # copy at `dest_path` is discarded like any other failed attempt (expert review 2026-10-29 #3).
      BackgroundScanGate.with_permit(fn -> replay_chain(dest_path, chain, shard_id) end)
    end
  end

  defp replay_chain(dest_path, chain, shard_id) do
    # SERVING CONFIGURATION ON PURPOSE — a `purpose: :scratch` handle was built, MEASURED, and
    # REVERTED (expert review 2026-08-26 #29). Do not rebuild it without new evidence.
    #
    # The finding is right about the mechanism: this destination is a temp file that gets
    # uploaded and then `drop_temp`'d, so it pays `synchronous=FULL`'s WAL fsync per commit
    # plus a `wal_checkpoint(TRUNCATE)` main-DB fsync per chain step (one per chain since 2026-10-01 #30) for bytes deleted seconds
    # later. The fix (`journal_mode=MEMORY`, `synchronous=OFF`, no checkpoint) was implemented
    # and run through the audit's own falsifying experiment.
    #
    # MEASURED: `copy_keystone_rows_per_s` 2 994 909 without vs 2 977 254 with — **-0.6%**,
    # inside noise. The audit's own instruction for that outcome is "the copy is dominated by
    # `File.cp` plus the S3 round trips, this is not the bottleneck — bank that and stop".
    #
    # Two reasons it stayed reverted rather than shipping as a free win. The metric is
    # single-threaded and one chain step, so it cannot see the finding's ACTUAL claim (fsync
    # pressure at 10 concurrent migration workers) — the number proves no throughput win, not
    # no fsync reduction. And dropping the checkpoint introduces a coupling that did not exist
    # before: it is only safe BECAUSE `journal_mode=MEMORY` leaves no `-wal` to fold, so a
    # future caller opening this path with the serving configuration would silently upload an
    # incomplete file. Paying a new correctness coupling for an unmeasurable gain is the wrong
    # trade; if the concurrency claim is ever measured on the rig, this becomes worth it again.
    with {:ok, conn} <- Connection.open(dest_path),
         # FOREIGN KEYS OFF FOR THE REPLAY, AS DJANGO HAS THEM (expert review 2026-09-29 #15).
         # `Connection.open` turns them ON (2026-07-14 #2) and its escape hatch is a client sending
         # `PRAGMA foreign_keys=OFF` on its own stream — but the replay has no client, and Django's
         # SQLite schema editor issues that pragma BEFORE `BEGIN`, so it is never in the captured
         # buffer. With FKs enforced, Django's table rebuild (CREATE new__x / INSERT…SELECT / DROP
         # TABLE x / RENAME) counts a deferred violation for every child row that references `x` at
         # the DROP, and COMMIT fails — every AlterField/RemoveField on a referenced model, on every
         # POPULATED tenant (empty ones pass, which is why capture on the template never saw it).
         # Must be set outside a transaction; SQLite ignores it inside one. Integrity is re-checked
         # per step below, as Django's `check_constraints()` does.
         :ok <- Connection.exec(conn, "PRAGMA foreign_keys=OFF"),
         :ok <- harden_replay(conn) do
      try do
        with :ok <-
               Enum.reduce_while(chain, :ok, fn step, :ok ->
                 {version, statements, transform} = normalize_step(step)

                 case replay(conn, version, statements, transform, shard_id) do
                   :ok -> {:cont, :ok}
                   {:error, _} = error -> {:halt, error}
                 end
               end) do
          # ONE fold for the whole chain, after the last step (expert review 2026-10-01 #30), so the
          # copy is a complete single file to flush. It used to run after EVERY step, writing and
          # fsyncing the main DB K times for a K-step chain — for a temp file nobody reads between
          # steps: `ShardMigration.forward` discards it on any error. MEASURED (49 MB shard, 10-step
          # table-rebuild chain, 3 runs each): 1,124-1,145 ms per-step vs 917-935 ms once, -18%;
          # single-step migrations are unchanged. Each step still commits and stamps its own
          # `user_version`, so a mid-chain failure still leaves the copy at the last applied step.
          fold_wal(conn)
        end
      after
        Connection.close(conn)
      end
    end
  end

  # THE REPLAY HANDLE'S TWO LIMITS (expert review 2026-12-01 #1). The replay runs on a plain handle
  # (no tenant authorizer: replay is DDL, and `VACUUM INTO` is an internal ATTACH), and every
  # replayed step INSERTs into `django_migrations`, so a tenant's own `AFTER INSERT` trigger on that
  # table ran inside fathom's process with SQLite's defaults: no statement deadline and a 1e9-byte
  # length limit. Probed: one `printf('%.*c', 900000000, 'x')` took RSS from 153 MB to 1.3 GB, and a
  # cross-join trigger ran past 20 s, holding a dirty-IO thread and a BackgroundScanGate permit. A few
  # planted shards migrating on the 10 `:migrations` workers is a node-wide OOM.
  #
  #   * the deadline is `fathom_backstop`, per TOP-LEVEL statement (a trigger body is inside its
  #     statement), set once and before any replayed SQL. The default is half the migration job's own
  #     50-minute timeout, because a legitimate Django table rebuild of a large shard is ONE
  #     INSERT…SELECT and must fit. It bounds the hostile case; it does not make it cheap.
  #   * the length limit is the tenant's own (64 MiB), through `fathom_limit_length`, which can only
  #     lower. A row over it (written before the 2026-10-10 #2 cap) fails the rebuild step loudly
  #     (`string or blob too big`) and quarantines the shard; `:replay_limit_length` raises it.
  #
  # NOT done, deliberately: turning triggers off on this handle. A template's own trigger effects
  # are not in the captured statement buffer, so replay is what reproduces them on a tenant, and a
  # data migration that relies on one would silently diverge. That trades one risk for another and
  # is parked for the operator (progress log 2026-12-01 #1).
  #
  # A missing extension (a dev build without cargo) is logged, not fatal, like the tenant backstop.
  defp positive_int_env(key, default) do
    case Application.get_env(:fathom, key, default) do
      n when is_integer(n) and n > 0 -> n
      _ -> default
    end
  end

  defp harden_replay(conn) do
    # Positive integers only: the values are spliced into SQL text (the extension functions take a
    # literal), so a wrong type from a future env wiring must fall back, never become SQL.
    deadline = positive_int_env(:replay_statement_timeout_ms, 1_800_000)
    length = positive_int_env(:replay_limit_length, 64 * 1024 * 1024)

    case Connection.exec(
           conn,
           "SELECT fathom_backstop(#{deadline}); SELECT fathom_limit_length(#{length})"
         ) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning(
          "migration replay handle runs without its deadline/length limits: #{inspect(reason)}"
        )

        :ok
    end
  end

  # The fold's RESULT is checked, not just its return code (expert review 2026-10-08 #25). The
  # pragma "succeeds" when it could not finish — a reader still holding a snapshot makes it return
  # `busy = 1`, with the frames past that reader's mark left in the WAL — and since the fold moved to
  # once per chain (60c0b99) it is the only thing that puts the whole chain into the main file before
  # the main file alone is uploaded. `verify_migrated` and `verify_ledger` read THROUGH the WAL, so
  # they pass on exactly that incomplete file, and all three version stamps would then claim a
  # migration the uploaded bytes do not hold. The likely culprit is a `Transform` that leaves a
  # statement or a second connection open; failing the chain discards the copy, as any step failure does.
  defp fold_wal(conn) do
    case Connection.query(conn, "PRAGMA wal_checkpoint(TRUNCATE)", []) do
      {:ok, %{rows: [[0, log, log]]}} -> :ok
      {:ok, %{rows: [row]}} -> {:error, {:wal_fold_incomplete, row}}
      {:error, reason} -> {:error, {:wal_fold_failed, reason}}
    end
  end

  # Resolve every transform BEFORE copying a file or opening a connection. A rollout that is going
  # to fail on an unregistered module should fail before it has done any work, not after the copy.
  defp validate_transforms(chain, shard_id) do
    chain
    |> Enum.map(&normalize_step/1)
    |> Enum.filter(fn {_v, _s, transform} -> transform not in [nil, ""] end)
    |> case do
      [] ->
        :ok

      steps ->
        cond do
          is_nil(shard_id) ->
            {:error, {:transform_requires_shard_id, Enum.map(steps, &elem(&1, 0))}}

          true ->
            Enum.reduce_while(steps, :ok, fn {version, _s, transform}, :ok ->
              case Transform.resolve(transform) do
                {:ok, module} ->
                  if Transform.valid?(module),
                    do: {:cont, :ok},
                    else: {:halt, {:error, {:invalid_transform, version, transform}}}

                {:error, reason} ->
                  {:halt, {:error, {reason, version, transform}}}
              end
            end)
        end
    end
  end

  defp normalize_step({version, statements}), do: {version, statements, nil}
  defp normalize_step({version, statements, transform}), do: {version, statements, transform}

  # Runs the version's per-shard transform inside the open transaction (#26). `nil` is the
  # overwhelmingly common case — a DDL-only version — and costs one pattern match.
  #
  # The module was already resolved and validated by `validate_transforms/2` before any file was
  # copied; re-resolving here rather than threading the module through keeps the step tuple a plain
  # data shape (it comes from a Postgres row) at the cost of one list lookup per version.
  defp run_transform(_conn, transform, _shard_id, _version) when transform in [nil, ""], do: :ok

  defp run_transform(conn, transform, shard_id, version) do
    with {:ok, module} <- Transform.resolve(transform) do
      case module.run(conn, shard_id) do
        :ok ->
          :ok

        {:error, reason} ->
          {:error, {:transform_failed, version, transform, reason}}

        other ->
          # A transform that returns something else has a bug, and treating an unrecognized value
          # as success would commit a half-done backfill.
          {:error, {:transform_bad_return, version, transform, other}}
      end
    else
      {:error, reason} -> {:error, {reason, version, transform}}
    end
  rescue
    e -> {:error, {:transform_raised, version, transform, Exception.message(e)}}
  end

  defp copy_file(source_path, dest_path) do
    File.mkdir_p!(Path.dirname(dest_path))
    File.cp(source_path, dest_path)
  end

  defp replay(conn, version, statements, transform, shard_id) do
    # BEFORE `BEGIN`: the copy is private to this job, so nothing can change it in between, and a
    # scan that fails here (see `count_snapshot/1`) leaves no transaction for SQLite to abort.
    {:ok, counts_before} = count_snapshot(conn)

    result =
      with :ok <- Connection.exec(conn, "BEGIN"),
           {:ok, sequences} <- sequence_snapshot(conn),
           :ok <- replay_each(conn, statements),
           # INSIDE the transaction, AFTER the DDL: the backfill needs the columns the DDL just
           # added, and a transform that failed must roll back the DDL with it rather than leaving
           # the shard with a new column and no data in it.
           :ok <- run_transform(conn, transform, shard_id, version),
           # After the DDL and the transform, before the integrity check and the COMMIT: a table
           # rebuild (`CREATE new__x` / `INSERT…SELECT` / `DROP x` / `RENAME`) has just lowered the
           # AUTOINCREMENT high-water marks, and this puts them back.
           :ok <- restore_sequences(conn, sequences),
           # Last of the data checks, so a step that rolls back for any other reason never pays the
           # second scan; before COMMIT, so a lossy replay is rolled back, not shipped.
           :ok <- verify_row_counts(conn, version, statements, transform, counts_before),
           :ok <- foreign_key_check(conn, version),
           :ok <- Connection.exec(conn, "COMMIT") do
        :ok
      else
        {:error, _reason} = error ->
          Connection.exec(conn, "ROLLBACK")
          error
      end

    # Not transactional, so after the commit. The WAL fold happens once, after the whole chain
    # (`migrate_chain/4`).
    with :ok <- result do
      Connection.exec(conn, "PRAGMA user_version = #{version}")
    end
  end

  # AUTOINCREMENT HIGH-WATER MARKS SURVIVE A TABLE REBUILD (expert review 2026-11-07 #64).
  #
  # `id INTEGER PRIMARY KEY AUTOINCREMENT` promises ids are never reused, via the `sqlite_sequence`
  # row of the table. Django's SQLite schema editor rebuilds a table for most AlterField/RemoveField
  # (`CREATE new__x` / `INSERT INTO new__x SELECT …` / `DROP TABLE x` / `RENAME new__x`), and the
  # rebuilt table's sequence is the MAX id that was copied, not the old high-water mark: a tenant
  # that had ids 1..3 and deleted 3 has `seq = 3`, and after the rebuild `seq = 2`, so the next
  # INSERT hands out id 3 AGAIN. `quick_check`, `foreign_key_check` and the ledger all pass, and
  # nothing in the engine compared a sequence, so a fleet-wide replay re-opened deleted-tail ids
  # (payment references, URLs a tenant already exported) with no signal. Plain Django-on-SQLite
  # does the same, so this is parity with the template's own behaviour — but it is silent
  # fleet-wide, and the fix is cheap and strictly one-directional.
  #
  # Snapshot `sqlite_sequence` at the top of the step's transaction; before COMMIT, for every table
  # that still exists and whose mark went DOWN (or whose row vanished), restore it to the old mark
  # (`seq < old` only: a mark the step legitimately advanced is never lowered). `sqlite_sequence`
  # is an ordinary writable table inside a transaction. Not restored: a table the step dropped for
  # good (nothing to protect — and re-inserting its row would invent one). A table DROPPED AND
  # CREATED AGAIN under the same name inherits the old mark; that only skips ids, never reuses
  # them, and is indistinguishable here from a rebuild.
  #
  # The review's other half, per-table row-count conservation, is `verify_row_counts/5` below.
  defp sequence_snapshot(conn) do
    case Connection.query(
           conn,
           "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'",
           []
         ) do
      {:ok, %{rows: []}} ->
        {:ok, %{}}

      {:ok, %{rows: [_ | _]}} ->
        with {:ok, %{rows: rows}} <-
               Connection.query(conn, "SELECT name, seq FROM sqlite_sequence", []) do
          {:ok, Map.new(rows, fn [name, seq] -> {name, seq} end)}
        end

      {:error, _} = error ->
        error
    end
  end

  # ROW COUNTS ARE CONSERVED (expert review 2026-11-07 #64, second half): see
  # `Fathom.Migrator.RowCounts` for what a step may change and how a `Transform` declares or opts out.
  # `nil` is the snapshot when `:verify_flush_integrity` is off.
  #
  # A scan that CANNOT RUN (a corrupt page: "database disk image is malformed") skips the check
  # instead of failing the step with that raw error, and runs outside the transaction because
  # SQLite may abort the transaction on a corrupt page: `ShardMigration.verify_migrated/2` runs
  # `quick_check` next and refuses the copy with the typed `{:migrated_copy_corrupt, _}` the operator
  # alert keys on, which this must not pre-empt (`shard_migration_test.exs`, "a corrupt stored
  # object is refused before cutover").
  defp count_snapshot(conn) do
    with true <- RowCounts.enabled?(),
         {:ok, snapshot} <- RowCounts.snapshot(conn) do
      {:ok, snapshot}
    else
      _ -> {:ok, nil}
    end
  end

  defp verify_row_counts(_conn, _version, _statements, _transform, nil), do: :ok

  defp verify_row_counts(conn, version, statements, transform, before) do
    module =
      case Transform.resolve(transform) do
        {:ok, module} -> module
        {:error, _} -> nil
      end

    case RowCounts.snapshot(conn) do
      {:ok, now} ->
        RowCounts.verify(before, now, RowCounts.expectations(statements, module, before), version)

      {:error, _unreadable} ->
        :ok
    end
  end

  defp restore_sequences(_conn, before) when map_size(before) == 0, do: :ok

  defp restore_sequences(conn, before) do
    with {:ok, current} <- sequence_snapshot(conn) do
      before
      |> Enum.filter(fn {name, seq} -> is_integer(seq) and Map.get(current, name, 0) < seq end)
      |> Enum.reduce_while(:ok, fn {name, seq}, :ok ->
        case restore_sequence(conn, name, seq) do
          :ok -> {:cont, :ok}
          {:error, _} = error -> {:halt, error}
        end
      end)
    end
  end

  defp restore_sequence(conn, name, seq) do
    with {:ok, %{rows: [_ | _]}} <-
           Connection.query(
             conn,
             "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
             [name]
           ),
         {:ok, _} <-
           Connection.query(
             conn,
             "UPDATE sqlite_sequence SET seq = ? WHERE name = ? AND seq < ?",
             [seq, name, seq]
           ),
         {:ok, _} <-
           Connection.query(
             conn,
             "INSERT INTO sqlite_sequence (name, seq) SELECT ?, ? " <>
               "WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = ?)",
             [name, seq, name]
           ) do
      :ok
    else
      # The table no longer exists: nothing to protect.
      {:ok, %{rows: []}} -> :ok
      {:error, _} = error -> error
    end
  end

  # The integrity check Django's schema editor runs on exit (`check_constraints()`), inside the
  # step's transaction and before COMMIT, so a step that genuinely breaks a reference rolls back
  # instead of shipping. Needed because FKs are OFF for the replay (see `migrate_chain/4`).
  defp foreign_key_check(conn, version) do
    case Connection.query(conn, "PRAGMA foreign_key_check", []) do
      {:ok, %{rows: []}} -> :ok
      {:ok, %{rows: rows}} -> {:error, {:foreign_key_violation, version, Enum.take(rows, 5)}}
      {:error, _} = error -> error
    end
  end

  # Statements arrive as `{sql, args}`. Django sends PARAMETERIZED SQL — its bookkeeping row is
  # `INSERT INTO django_migrations … VALUES (?, ?, ?)` with the values carried separately — so
  # running the text alone through `Connection.exec/2` bound NULL and every replay died on
  # `NOT NULL constraint failed: django_migrations.app`, rolling back the whole copy. Since every
  # Django migration ends with that row, NO captured migration could be replayed onto a tenant.
  #
  # The values are BOUND, never substituted into the SQL: interpolating them would be the
  # injection/quoting hazard AGENTS.md forbids, and a migration name is attacker-influenceable (it
  # is a filename). `Connection.query/4` binds; a release captured before args were stored yields
  # `[]`, which behaves exactly as before.
  defp replay_each(conn, statements) do
    Enum.reduce_while(statements, :ok, fn {sql, args}, :ok ->
      # No bare `:ok` clause: `Connection.query/4` is `{:ok, map()} | {:error, term()}` and never
      # returns one. (`Connection.exec/2` does, which is where the habit came from.)
      case Connection.query(conn, sql, args) do
        {:ok, _result} -> {:cont, :ok}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end
end
