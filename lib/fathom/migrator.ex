defmodule Fathom.Migrator do
  @moduledoc """
  The shard-schema migration control plane.

  This module currently owns the **migration registry**: the record of released
  schema versions and the fleet HEAD. `Fathom.Directory.laggards/2` and
  `count_laggards/1` take that HEAD to find shards still behind it.

  The rollout engine that acts on laggards — `release` driving a sweep,
  per-shard blue/green copy jobs (Oban, unique per shard, retry → quarantine),
  reconcile cron, and revert — builds on this and on `Fathom.Directory`. That
  engine and its blue/green copy mechanism are the next slice (they involve
  versioned shard storage and draining the live `Fathom.Shard` coordinator).
  """
  import Ecto.Query
  require Logger

  alias Fathom.Directory
  alias Fathom.Migrator.{Capture, Release, RevertJob, ShardMigrationJob, Transform}
  alias Fathom.Repo
  alias Oban.Job

  # The in-flight states a worker's `unique` config dedups against (see ShardMigrationJob /
  # RevertJob). The basic Oban engine's insert_all/1 does NOT honor :unique, so the bulk
  # sweeps below filter candidates against jobs already in these states before inserting.
  # (Read from `Fathom.BulkEnqueue.unique_states/0`, the one copy of the list.)
  @unique_states Fathom.BulkEnqueue.unique_states()

  # yank/1 cancels every NOT-YET-STARTED forward job, but deliberately NOT `executing` (expert
  # review 2026-09-05 #22): an Oban cancel of an executing job is a brutal Task.Supervisor exit,
  # and the job process does not trap exits, so its copy `after` (which releases the lease) never
  # runs — the lease is stranded to its TTL, the temp files leak, the row stays `migrating` until
  # the 1 h reclaim, and a kill between the fenced flush and the cutover leaves the live object at
  # the yanked version with a stale directory stamp. Let an executing job COMPLETE cleanly instead
  # (it already holds the lease and fetched its chain); if it cuts over to the yanked version it is
  # the ordinary "completed in the yank window" strand the revert_stranded belt and status.above_head
  # (#19) converge/surface.
  @yank_cancel_states @unique_states -- ["executing"]

  # The trailing window `status/0` measures the rollout rate over (expert review 2026-08-01 #43).
  # One hour because that is `ReconcileJob`'s own cron period: a shorter window reads zero for
  # most of every hour (the sweep enqueues in one burst then goes quiet), which would render the
  # ETA meaningless exactly when an operator is watching a cold-tail rollout crawl.
  @rate_window_seconds 3600

  @doc """
  Records a released shard-schema `version` (HEAD becomes its max), carrying the
  captured SQL `statements` the rollout replays per shard. `template_migration_count`
  (expert review #32) is the template's django_migrations count at capture time, used by
  `template_drift/0`; `nil` when unknown (a hand-authored release).
  """
  @spec release(
          pos_integer(),
          String.t(),
          [String.t()],
          non_neg_integer() | nil,
          boolean(),
          [[term()]] | nil
        ) ::
          {:ok, Release.t()} | {:error, Ecto.Changeset.t()}
  def release(
        version,
        name,
        statements \\ [],
        template_migration_count \\ nil,
        requires_review \\ false,
        statement_args \\ nil
      ) do
    result =
      %Release{}
      |> Release.changeset(%{
        version: version,
        name: name,
        statements: statements,
        template_migration_count: template_migration_count,
        requires_review: requires_review,
        statement_args: encode_args(statement_args)
      })
      |> Repo.insert()

    with {:ok, released} <- result do
      warn_if_births_are_empty(released.version)
      {:ok, released}
    end
  end

  # A released version means new tenants need a schema, and fork-from-template is the only thing
  # that gives them one. With `:fork_from_template` OFF, a novel tenant is born EMPTY: its first
  # ORM query fails, and the rollout cannot rescue it either — `django_migrations` is created by
  # Django's recorder in autocommit, so it belongs to no captured version and replaying v1 onto an
  # empty file dies on `no such table: django_migrations` (pinned in django_replay_test.exs).
  #
  # `Fathom.Shards.fork_novel/1` already alarms on a fork that FAILS, but it only runs when the
  # flag is on — so the flag-off case, which is the actual misconfiguration, was completely
  # silent. This is the one moment it can be caught cheaply: releasing is a deliberate operator
  # action, HEAD is right here, and it happens once per release rather than once per checkout. A
  # boot guard cannot do it — `Fathom.BootChecks` guards run before `Fathom.Repo` is up, so
  # there is no HEAD to read.
  #
  # Gated on a capture template being configured, and that is not test hygiene — it is the
  # condition under which the warning is actionable at all. `fork_from_template/1` forks from the
  # retained `template@HEAD` snapshot, so with no `:template_shard_id` there is nothing to fork
  # FROM and the flag could not help even if it were on. A fleet in that state is hand-authoring
  # releases and provisioning tenants some other way. Warning there would fire on every release
  # in every such deployment (and on every `Migrator.release` in the test suite), which is how a
  # real warning gets trained into background noise.
  #
  # Warn, never refuse: a fleet may legitimately release versions while provisioning every tenant
  # explicitly through `Fathom.Tenants.provision/1`, which forks on its own path.
  defp warn_if_births_are_empty(version) do
    template? = Application.get_env(:fathom, :template_shard_id) not in [nil, ""]
    fork? = Application.get_env(:fathom, :fork_from_template, false)

    cond do
      not template? ->
        :ok

      not fork? ->
        Logger.warning(
          "released schema v#{version}, but :fork_from_template is OFF — a novel tenant minted by " <>
            "traffic is born EMPTY at v0, its first ORM query fails, and the rollout CANNOT heal " <>
            "it (replay onto an empty file dies on `no such table: django_migrations`). Set " <>
            "FORK_FROM_TEMPLATE=true and run `mix fathom.snapshot template-head` so new tenants " <>
            "are born at HEAD. Ignore this if every tenant is provisioned explicitly via the " <>
            "/api/tenants control plane."
        )

        :ok

      # Fork ON but the template@<new head> snapshot has not been refreshed (expert review
      # 2026-08-31 #11). fork_from_template/1 forks from `<template>@<head>`, and that object is
      # created out-of-band by `mix fathom.snapshot template-head` — which has no automatic caller
      # after a release. So from the moment this release advances HEAD until an operator refreshes
      # the snapshot, every fork targets an object that does not exist yet and the tenant is born
      # empty then quarantined. Warn, never refuse (a fleet may provision every tenant explicitly);
      # release is the one cheap place to catch it (HEAD is in hand, once per release).
      not template_head_snapshot_present?(version) ->
        Logger.warning(
          "released schema v#{version} with :fork_from_template ON, but no template@v#{version} " <>
            "snapshot exists yet — until you run `mix fathom.snapshot template-head`, every novel " <>
            "tenant is born EMPTY (the fork source is missing) and then quarantined. Run it now so " <>
            "new tenants are born at HEAD."
        )

        :telemetry.execute(
          [:fathom, :migrator, :template_snapshot_stale],
          %{version: version},
          %{}
        )

        :ok

      true ->
        :ok
    end
  end

  # Best-effort HEAD on the fork source. `false` on any error/absence — a warning must never fail a
  # release, and "cannot tell" is the same actionable answer as "absent" here.
  defp template_head_snapshot_present?(version) do
    case template_shard_id() do
      {:ok, template} -> Fathom.Shard.Storage.version_present?(template, version)
      _ -> false
    end
  end

  # Store bind values in Filo's tagged Hrana encoding (`%{"type" => "text", "value" => …}`,
  # `%{"type" => "blob", "base64" => …}`, …) so a binary blob survives the jsonb round-trip and we
  # invent no new serialization. `nil` (a caller with no args to record) stays nil, which replays
  # with no args — the pre-feature behavior.
  defp encode_args(nil), do: nil

  defp encode_args(per_statement) when is_list(per_statement),
    do: Enum.map(per_statement, &%{"args" => Enum.map(&1, fn v -> Filo.Value.encode(v) end)})

  @doc """
  The captured SQL statements for `version`, or `nil` if it isn't released — or if it is
  gated: YANKED (expert review #12) or flagged REQUIRES_REVIEW (expert review 2026-07-18 #10).

  Both are structural gates on the replay path. A yanked version must never be applied again;
  a `requires_review` version (a captured data-migration held as a fleet-corruption risk) must
  not be replayed until an operator clears the flag (`approve_review/1`). `head/0` already
  ceilings the *automated* rollout below the lowest flagged version, but a DIRECT
  `ShardMigration.run/3` (or a hand-enqueued job) takes an explicit target and would otherwise replay the
  flagged DML at/above the floor. Returning `nil` here makes `ShardMigration.statement_chain/2`
  treat the version as unavailable, so that direct path errors (`{:unknown_version, v}`) with the
  shard left untouched — the same fail-closed behavior yanked already gets.
  """
  @spec statements(pos_integer()) :: [String.t()] | nil
  def statements(version) do
    case fetch_appliable(version) do
      nil -> nil
      release -> release.statements
    end
  end

  @doc """
  A whole rollout chain in ONE query: `%{version => {pairs, transform}}`.

  Only appliable versions appear. A version that is unreleased, `yanked`, or still
  `requires_review` is simply ABSENT from the map, so a caller walking the range in order still
  halts at the first unavailable version and fails closed with `{:unknown_version, v}`.

  Why this exists (expert review 2026-08-26 #22): `ShardMigration.statement_chain/2` looped a
  per-version lookup (the since-removed `statement_step/1`) over `(current + 1)..target`, and each call was its own
  `Repo.get_by(Release, ...)` selecting the whole row — `statements` (the migration's full DDL)
  and `statement_args` (jsonb) included. That is an N+1 over the largest rows in the control
  plane, paid PER SHARD, per rollout, while holding a `Fathom.Repo` connection from the
  `:migrations` queue.

  **The gate columns are read here, not cached.** `yanked` and `requires_review` are mutable —
  they are how an operator stops a bad version mid-rollout — so a straggler must see the CURRENT
  value, not a remembered one. The audit's optional second tier (a `:persistent_term` cache of
  the immutable payload) is deliberately NOT built: measured against the only realistic captured
  corpus in the repo (`test/support/fixtures/django_migrate_capture.json`, 7.6 KB for a whole
  Django project), the payload is kilobytes, which is the audit's own stated threshold for "(a)
  is the whole fix".
  """
  @spec statement_steps([non_neg_integer()]) :: %{
          non_neg_integer() => {list(), String.t() | nil}
        }
  def statement_steps([]), do: %{}

  def statement_steps(versions) do
    Release
    |> where([r], r.version in ^versions)
    |> where([r], r.yanked == false and r.requires_review == false)
    # FOR SHARE (expert review 2026-09-29 #12, the row-lock tier). The migrator reads its chain
    # AFTER `mark_migrating`, and `attach_transform/2` counts migrating shards BEFORE it writes —
    # two check-then-act sequences that could interleave so each missed the other: the attach
    # counted before the mark committed, and the chain was read before the transform committed. A
    # shared lock here waits for an attach holding its FOR UPDATE, and Postgres then re-reads the
    # updated row, so the chain carries the transform. Taken the other way round, the mark
    # committed before this read, so it committed before the attach's lock and its count sees it.
    # Held only for this one statement: nothing wraps it in a transaction.
    |> lock("FOR SHARE")
    |> Repo.all()
    |> Map.new(fn release ->
      {release.version, {zip_args(release.statements, release.statement_args), release.transform}}
    end)
  end

  @doc """
  The YANKED versions strictly between `current` and `target` that a rollout chain may safely
  SKIP (expert review 2026-09-29 #16; decided 2026-09-29).

  The documented revert loop is: canary vN, `revert` (yanks vN), walk the template back, fix, and
  capture vN+1. A shard reverted to vN-1 then needs `vN-1 → vN+1`, and the chain used to HALT on the
  yanked vN (`{:unknown_version, N}` → cancelled as an unbuildable chain, forever). Skipping vN is
  correct only if vN+1 was captured on a template that no longer had vN. If the operator skipped the
  walk-back, vN+1 was authored on top of vN's schema, and skipping vN on a shard at vN-1 can SUCCEED
  silently (vN made a table vN+1 never mentions) with all three stamps at vN+1.

  That is decidable from what every captured release already stores. `template_migration_count` is
  the template's `django_migrations` count AFTER the capture, and each Django migration in it
  inserts exactly one bookkeeping row, so the count BEFORE the capture is
  `count - bookkeeping inserts`. A run of yanked versions is skippable iff the next live release's
  pre-capture count equals the post-capture count of the last live release below the run — i.e.
  the template was back at exactly that state when the next version was captured. Anything
  unknowable (a hand-authored release with no count, a shard at v0 with no release) is NOT
  skippable, which keeps today's fail-closed halt. A yanked `target` is never skipped. A MIDDLE
  version yanked after later versions were already captured on top of it stays unskippable, because
  those later captures' pre-counts include it.
  """
  @spec skippable_yanked(non_neg_integer(), non_neg_integer()) :: MapSet.t(pos_integer())
  def skippable_yanked(current, target) when target > current + 1 do
    rows =
      Repo.all(
        from(r in Release,
          where: r.version >= ^current and r.version <= ^target,
          order_by: [asc: r.version],
          select: %{
            version: r.version,
            yanked: r.yanked,
            count: r.template_migration_count,
            statements: r.statements
          }
        )
      )

    by_version = Map.new(rows, &{&1.version, &1})
    base = by_version[current]

    (current + 1)..(target - 1)//1
    |> Enum.reduce({MapSet.new(), base && base.count, []}, fn v, {skip, live_count, run} ->
      case by_version[v] do
        %{yanked: true} ->
          {skip, live_count, [v | run]}

        %{yanked: false} = live ->
          skip =
            if run != [] and walked_back?(live, live_count),
              do: Enum.reduce(run, skip, &MapSet.put(&2, &1)),
              else: skip

          {skip, live.count, []}

        nil ->
          {skip, nil, []}
      end
    end)
    |> then(fn {skip, live_count, run} ->
      # A trailing run ends at `target` itself — skippable only if target is live and qualifies.
      case {run, by_version[target]} do
        {[_ | _], %{yanked: false} = t} ->
          if walked_back?(t, live_count),
            do: Enum.reduce(run, skip, &MapSet.put(&2, &1)),
            else: skip

        _ ->
          skip
      end
    end)
  end

  def skippable_yanked(_current, _target), do: MapSet.new()

  defp walked_back?(%{count: count, statements: statements}, live_count)
       when is_integer(count) and is_integer(live_count) do
    count - Enum.count(statements, &Capture.bookkeeping?/1) == live_count
  end

  defp walked_back?(_release, _live_count), do: false

  @doc """
  Whether a shard sitting ON the yanked version `version` must NOT be migrated forward to `target`
  (expert review 2026-12-01 #11): its next LIVE release was captured on a template that no longer had
  `version` applied, so replaying it onto the shard's schema (which still has `version`'s DDL) would
  corrupt or quarantine it.

  Decided from what every captured release stores, the same arithmetic as `skippable_yanked/2` read
  the other way: the next live release's pre-capture count (`template_migration_count` minus its
  bookkeeping inserts) differs from `version`'s post-capture count. EQUAL means it was captured on top
  of `version` (a middle version yanked after later ones were captured; the shard may proceed).
  Anything unknowable (no count on either release, no live release in range, `version` not yanked)
  answers `false`, leaving the shard to the migration ledger check exactly as before.
  """
  @spec stranded_on_yanked?(non_neg_integer(), non_neg_integer()) :: boolean()
  def stranded_on_yanked?(version, target) when target > version do
    rows =
      Repo.all(
        from(r in Release,
          where: r.version >= ^version and r.version <= ^target,
          order_by: [asc: r.version],
          select: %{
            version: r.version,
            yanked: r.yanked,
            count: r.template_migration_count,
            statements: r.statements
          }
        )
      )

    case rows do
      [%{version: ^version, yanked: true, count: count} | rest] when is_integer(count) ->
        case Enum.find(rest, &(not &1.yanked)) do
          %{count: next_count, statements: statements} when is_integer(next_count) ->
            next_count - Enum.count(statements, &Capture.bookkeeping?/1) != count

          _ ->
            false
        end

      _ ->
        false
    end
  end

  def stranded_on_yanked?(_version, _target), do: false

  @doc """
  The capture-time half of #16 (expert review 2026-09-29; decided 2026-09-29): is the template about
  to record a new version on top of a YANKED one it was never walked back from?

  `before` is the template's `django_migrations` count when the capturing transaction began. When
  the newest releases are yanked (a revert with nothing captured since), the template must be back
  at the newest LIVE release's post-capture count; anything else means the new version assumes
  schema the fleet reverted away from. Returns `nil` when there is nothing to compare (no yanked
  tail, or a count is unknown) and a detail map on drift. The caller records the version anyway —
  the migration already committed on the template, and refusing would fork template from fleet —
  but held `requires_review`, which `approve_review/1` refuses to clear.
  """
  @spec capture_drift(non_neg_integer()) :: map() | nil
  def capture_drift(before) do
    live =
      Repo.one(from(r in Release, where: not r.yanked, order_by: [desc: r.version], limit: 1))

    live_version = if live, do: live.version, else: 0

    yanked_above =
      Repo.all(
        from(r in Release,
          where: r.yanked and r.version > ^live_version,
          order_by: [asc: r.version],
          select: r.version
        )
      )

    case {yanked_above, live} do
      {[_ | _], %{template_migration_count: count}} when is_integer(count) and count != before ->
        %{
          "before" => before,
          "live_version" => live_version,
          "live_count" => count,
          "yanked" => yanked_above
        }

      _ ->
        nil
    end
  end

  @doc """
  Attaches a per-shard `transform` module to `version` and clears its review flag (#26).

  This is the **third path** for a captured data migration. Previously an operator could only
  approve the version — replaying the TEMPLATE's row values onto every tenant, the corruption the
  flag exists to prevent — or never advance.

  Refuses when:

    * the module is not in `config :fathom, :migration_transforms` (`{:error, :not_allowed}`), or
      does not export `run/2` (`{:error, :invalid_transform}`). The allowlist is the security
      boundary: a release row is data, so resolving an arbitrary name would be fleet-wide RCE.
    * the release still carries flagged template-literal DML (`{:error, {:data_statements_present,
      statements}}`). Otherwise the version would run BOTH — the template's literals and the
      transform. The operator's move is to remove the `RunPython` from the template migration (so
      capture records DDL only) and express the backfill here.
    * the version was flagged for a **migration gap** rather than a data migration
      (`{:error, :gap_requires_reconcile}`). A gap means the template ran an `atomic = False`
      migration the fleet never saw; a transform cannot conjure the DDL that was missed, so
      approving it with one would hide a real divergence.
    * any active shard has already **reached or passed** `version`
      (`{:error, {:already_rolled_out, count}}`) — see below.

  ## Why an already-rolled-out version is refused (expert review 2026-08-24 #14)

  `Copy.migrate_chain/4` runs a step's transform only when that step is in the chain, and
  `statement_chain/2` builds `current+1 … target` from the shard's FILE version. So once a shard's
  `PRAGMA user_version >= version`, a transform attached to `version` can never run for it.
  Attaching one below the rollout front therefore backfills only the shards still behind it.

  The result is a silently split fleet: two tenants both reporting `schema_version: 9` hold
  different data — the ones that migrated before the attach have an un-backfilled column, the
  cold-tail ones that migrated after have it filled. **All three version stamps agree in both
  cases**, so `laggards/2` reports converged and nothing detects it.

  The likely path is the documented operator flow itself: `approve_review(v)` to unblock a stuck
  rollout, some shards migrate, then `attach_transform(v, …)` on reconsidering. Refusing forces
  the backfill to be expressed as a NEW version, which every shard will pass through.

  A version that has been RELEASED but that no shard has rolled onto yet is still attachable —
  the count, not `v <= head()`, is the discriminating predicate.
  """
  @spec attach_transform(non_neg_integer(), module() | String.t()) ::
          :ok | {:error, term()}
  def attach_transform(version, module) do
    # ONE TRANSACTION, RELEASE ROW LOCKED FIRST (expert review 2026-09-29 #12). The two refusal
    # counts below are check-then-act: without the lock a shard could be marked `migrating` and
    # read its chain between the count and the update, and replay without the transform. The FOR
    # UPDATE is taken BEFORE the counts so they run after any chain read already holding its FOR
    # SHARE has finished — see `statement_steps/1` for the other half of the argument.
    Repo.transaction(fn ->
      with {:ok, release} <- fetch_release(version, lock: true),
           {:ok, resolved} <- resolve_transform(module),
           :ok <- refuse_if_data_statements(release),
           :ok <- refuse_if_gap(release),
           :ok <- refuse_if_rolled_out(version),
           :ok <- refuse_if_migrating_below(version) do
        {:ok, _} =
          release
          |> Ecto.Changeset.change(
            transform: to_string(resolved),
            requires_review: false,
            review_reason: nil
          )
          |> Repo.update()

        :ok
      else
        {:error, reason} -> Repo.rollback(reason)
      end
    end)
    |> case do
      {:ok, :ok} ->
        refresh_head_cache()
        :ok

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp fetch_release(version, lock: true) do
    case Repo.one(from(r in Release, where: r.version == ^version, lock: "FOR UPDATE")) do
      nil -> {:error, :unknown_version}
      release -> {:ok, release}
    end
  end

  defp resolve_transform(module) when is_atom(module) do
    if Transform.valid?(module), do: {:ok, module}, else: {:error, transform_error(module)}
  end

  defp resolve_transform(name) when is_binary(name) do
    with {:ok, module} <- Transform.resolve(name) do
      if Transform.valid?(module), do: {:ok, module}, else: {:error, :invalid_transform}
    end
  end

  defp transform_error(module) do
    if module in Transform.allowlist(), do: :invalid_transform, else: :not_allowed
  end

  defp refuse_if_data_statements(release) do
    case Capture.data_migration_statements(release.statements) do
      [] -> :ok
      flagged -> {:error, {:data_statements_present, flagged}}
    end
  end

  defp refuse_if_gap(%{review_reason: "template_drift"}),
    do: {:error, :template_drift_requires_recapture}

  defp refuse_if_gap(%{review_reason: reason}) when is_binary(reason) do
    if String.contains?(reason, "gap"), do: {:error, :gap_requires_reconcile}, else: :ok
  end

  defp refuse_if_gap(_), do: :ok

  # See attach_transform/2's "Why an already-rolled-out version is refused". The count is the
  # discriminating predicate rather than `version <= head()`: a version that has been released but
  # that no shard has rolled onto yet is still safely attachable, and refusing it would block the
  # ordinary "release, then attach the backfill before rolling" sequence.
  defp refuse_if_rolled_out(version) do
    case Fathom.Directory.count_at_or_above_version(version) do
      0 -> :ok
      count -> {:error, {:already_rolled_out, count}}
    end
  end

  # Closes the attach TOCTOU (expert review 2026-09-18 #2): `refuse_if_rolled_out/1` only sees
  # `status == "active"` shards, so a shard mid-copy toward `>= version` (status `"migrating"`,
  # stamp still below `version`) slips through. That shard's replay chain was built BEFORE
  # `mark_migrating`, so it would cut over WITHOUT a transform attached during its copy window while
  # a later migrator gets it — a silent fleet split with all three version stamps agreeing. Refusing
  # while a crossing migration is live matches the documented operator flow: attach the backfill
  # BEFORE rolling, not once shards are already moving. A fleet REVERT keeps its shards `"active"` at
  # HEAD, so it is already covered by `refuse_if_rolled_out/1`.
  defp refuse_if_migrating_below(version) do
    case Fathom.Directory.count_migrating_below_version(version) do
      0 -> :ok
      count -> {:error, {:migration_in_flight, count}}
    end
  end

  @doc """
  Appends Django's rewritten `post_migrate` statements (`Fathom.Migrator.PostMigrate`) to the
  NEWEST released version, which must be the one they follow — recorded at the template's current
  `count` and not yanked (expert review 2026-11-07 #53).

  **Why attached and not a version of their own.** Versions are minted only when the template's
  `django_migrations` count rises, and the outside-capture gap check compares each version's starting
  count with the last recorded count. A post_migrate "version" adds no count, so it would break that
  invariant and put `PRAGMA user_version` / `shards.schema_version` one AHEAD of Django's ledger on
  every tenant. The rows belong to the migration whose `migrate` run emitted them, so they ride in
  that version's statements, after its `django_migrations` bookkeeping row.

  **Why this is safe, and exactly when it is refused.** It is the `attach_transform/2` protocol: the
  release row is locked `FOR UPDATE`, then refused if any non-template shard already sits at or above
  the version (`refuse_if_rolled_out/1`) or is mid-copy toward it (`refuse_if_migrating_below/1`).
  A shard's replay chain is read under `FOR SHARE` after it is marked migrating (`statement_steps/1`),
  so every shard sees the version either entirely before or entirely after the append. A refusal means
  some tenants have already crossed the version WITHOUT these rows; they are not healed automatically
  (see the caller's alarm and `docs/django-migrations.md`). Rows are natural-key idempotent, so a
  tenant that does receive them twice (e.g. a later re-run) is unaffected.

  A revert of the version stays a pointer flip: the statements are only ever replayed forward, and
  the revert restores the retained pre-migration object. The rows are then simply absent from that
  object; on a tenant that had applied the version they are left behind in the reverted-away copy
  only.
  """
  @spec attach_post_migrate(non_neg_integer(), [{String.t(), [term()]}]) ::
          {:ok, pos_integer()} | {:error, term()}
  def attach_post_migrate(_count, []), do: {:error, :nothing_to_attach}

  def attach_post_migrate(count, pairs) when is_list(pairs) do
    statements = Enum.map(pairs, &elem(&1, 0))
    args = encode_args(Enum.map(pairs, &elem(&1, 1)))

    Repo.transaction(fn ->
      with {:ok, release} <- fetch_post_migrate_target(count),
           :ok <- refuse_if_rolled_out(release.version),
           :ok <- refuse_if_migrating_below(release.version) do
        # `statement_args` is nil only on a hand-authored release; pad it so the parallel lists stay
        # the same length (the changeset's own invariant) rather than misalign values.
        existing =
          release.statement_args || Enum.map(release.statements, fn _ -> %{"args" => []} end)

        {:ok, updated} =
          release
          |> Ecto.Changeset.change(
            statements: release.statements ++ statements,
            statement_args: existing ++ args
          )
          |> Repo.update()

        updated.version
      else
        {:error, reason} -> Repo.rollback(reason)
      end
    end)
  end

  # The release a post_migrate follows: the NEWEST one (by version, yanked or not), locked, whose
  # recorded count is the template's current `count`. Anything else means the rows follow something
  # this registry never recorded (a gap, a yank with no walk-back, a no-op `migrate`).
  defp fetch_post_migrate_target(count) do
    case Repo.one(from(r in Release, order_by: [desc: r.version], limit: 1, lock: "FOR UPDATE")) do
      nil -> {:error, :no_release}
      %{yanked: true, version: v} -> {:error, {:newest_version_yanked, v}}
      %{template_migration_count: ^count} = release -> {:ok, release}
      %{version: v, template_migration_count: c} -> {:error, {:count_mismatch, v, c, count}}
    end
  end

  defp fetch_appliable(version) do
    case Repo.get_by(Release, version: version) do
      nil -> nil
      %{yanked: true} -> nil
      %{requires_review: true} -> nil
      release -> release
    end
  end

  defp zip_args(statements, nil), do: Enum.map(statements, &{&1, []})

  defp zip_args(statements, args) do
    # The changeset refuses a length mismatch, so this zip is total for anything stored; a shorter
    # list from a hand-edited row degrades to no-args rather than misaligning values onto the wrong
    # statement, which would be the dangerous direction.
    Enum.with_index(statements, fn sql, i ->
      decoded =
        case Enum.at(args, i) do
          %{"args" => list} when is_list(list) -> Enum.map(list, &Filo.Value.decode/1)
          _ -> []
        end

      {sql, decoded}
    end)
  end

  @doc """
  The fleet HEAD: the highest released, non-yanked version, or 0 if none. Yanked
  releases are excluded (expert review #12) so a revert actually sticks — pre-fix
  `max(version)` never dropped, every reverted shard was immediately a laggard, and
  the hourly reconcile (or lazy migrate, within seconds) re-applied the reverted-from
  version.
  """
  @spec head() :: non_neg_integer()
  def head do
    # Expert review #1: a `requires_review` version (a captured data-migration flagged as a
    # fleet-wide-corruption risk) is a CEILING — the rollout must not advance to it or past it until
    # an operator reviews and clears the flag (`approve_review/1`). So HEAD is the highest non-yanked
    # version strictly below the lowest un-reviewed version. Respects the linear graph (no skipping):
    # rollout proceeds up to just before the first flagged version.
    review_floor =
      Repo.aggregate(
        from(r in Release, where: not r.yanked and r.requires_review),
        :min,
        :version
      )

    query = from(r in Release, where: not r.yanked)
    query = if review_floor, do: from(r in query, where: r.version < ^review_floor), else: query

    Repo.aggregate(query, :max, :version) || 0
  end

  @doc """
  Releases flagged `requires_review` (expert review #1) — captured versions whose buffer contained
  template-literal data migrations, held below HEAD until reviewed. Oldest first.
  """
  @spec pending_review() :: [Release.t()]
  def pending_review do
    Repo.all(
      from(r in Release, where: r.requires_review and not r.yanked, order_by: [asc: r.version])
    )
  end

  @doc """
  Records WHY `version` was flagged (expert review #26 part 1).

  A separate call rather than two more positional parameters on `release/6`, which already takes
  six. Best-effort by design: if this write fails the release row still carries `requires_review`,
  and `review_block/1` re-derives the reason from the statements — so the block is never *lost*,
  only less detailed. Making it part of the release insert would mean a reason-write failure could
  fail the capture itself, which is strictly worse (refusing to record a captured version forks the
  template from the fleet, the #19 invariant).
  """
  @spec set_review_reason(non_neg_integer(), String.t(), map()) :: :ok
  def set_review_reason(version, reason, detail) do
    from(r in Release, where: r.version == ^version)
    |> Repo.update_all(set: [review_reason: reason, review_detail: detail])

    :ok
  rescue
    _ -> :ok
  end

  @doc """
  Why a held version is held, and what the operator can do about it (expert review #26 part 1).

  `status/0` used to report `pending_review: [7]` and nothing else, so an operator saw
  `converged: false` with every later migration stacked behind it and no way to learn what tripped
  the flag or what their options were. This is the legible form.

  `options` is the actual decision, spelled out, because the difference between them is a
  fleet-wide data-corruption question and nobody should have to reconstruct it from the source:

    * `approve_review` replays the TEMPLATE's row values onto every tenant — right only when the
      DML is genuinely tenant-independent (seeding a lookup table with identical rows everywhere).
    * `attach_transform` runs a per-tenant backfill computed from that tenant's own rows.
    * for a gap, neither: reconcile the template against the fleet first.
  """
  @spec review_block(Release.t()) :: map()
  def review_block(%Release{} = r) do
    reason = r.review_reason || inferred_reason(r)

    %{
      version: r.version,
      name: r.name,
      reason: reason,
      detail: r.review_detail || inferred_detail(r, reason),
      options: options_for(reason)
    }
  end

  # Releases captured before #26 have no stored reason. Re-derive it from the statements rather than
  # reporting `nil`, so an existing frozen fleet gets the legible form on upgrade instead of only
  # versions captured from here on.
  defp inferred_reason(r) do
    case Capture.data_migration_statements(r.statements) do
      [] -> "migration_gap"
      _ -> "data_migration"
    end
  end

  defp inferred_detail(r, "data_migration"),
    do: %{"statements" => Capture.data_migration_statements(r.statements)}

  defp inferred_detail(_r, _reason), do: %{}

  defp options_for(reason) do
    data = [
      %{
        action: "attach_transform",
        how: "Fathom.Migrator.attach_transform(version, MyApp.Backfills.Something)",
        effect:
          "runs a per-shard module inside the migration transaction, computing the backfill " <>
            "from THAT tenant's rows. Requires the module in :migration_transforms and the " <>
            "template-literal DML removed from the release."
      },
      %{
        action: "approve_review",
        how: "Fathom.Migrator.approve_review(version)",
        effect:
          "replays the TEMPLATE's literal row values onto every tenant. Correct ONLY when the " <>
            "rows are genuinely identical for all tenants (a seeded lookup table); otherwise this " <>
            "is the fleet-wide corruption the flag exists to prevent."
      }
    ]

    gap = [
      %{
        action: "reconcile_template",
        how: "compare the template's django_migrations against the fleet, then re-capture",
        effect:
          "a gap means the template ran a migration capture never saw (typically atomic = False, " <>
            "which runs outside any tracked transaction). The fleet is missing DDL, so neither " <>
            "approving nor a transform is safe until the template and fleet agree."
      }
    ]

    drift = [
      %{
        action: "recapture",
        how:
          "Fathom.Migrator.yank(version); backwards-migrate the template to HEAD " <>
            "(manage.py migrate <app> <prev>); re-run the forward migration to re-capture",
        effect:
          "the version was captured on a template still carrying a reverted (yanked) version, so " <>
            "its DDL assumes schema the fleet does not have. It cannot be approved (expert review " <>
            "2026-09-29 #16); a clean re-capture is the only safe path."
      }
    ]

    case reason do
      "template_drift" -> drift
      "data_migration" -> data
      "migration_gap" -> gap
      "data_migration_and_gap" -> gap ++ data
      _ -> []
    end
  end

  @doc """
  Clears the `requires_review` flag on `version` (expert review #1) after an operator has confirmed
  the captured data migration is safe to replay fleet-wide — HEAD then advances (up to the next
  flagged version, if any) and the rollout proceeds. Refreshes this node's HeadCache.
  """
  @spec approve_review(pos_integer()) ::
          :ok | {:error, :unknown_version | :template_drift_requires_recapture}
  def approve_review(version) do
    case Repo.get_by(Release, version: version) do
      nil ->
        {:error, :unknown_version}

      # Captured on a template that still carried a yanked version (expert review 2026-09-29 #16):
      # its DDL assumes schema the fleet reverted away from, and approving it would let the chain
      # skip-or-replay onto shards that never had that schema. The remedy is re-capture, not review.
      %{review_reason: "template_drift"} ->
        {:error, :template_drift_requires_recapture}

      release ->
        {:ok, _} = release |> Ecto.Changeset.change(requires_review: false) |> Repo.update()
        refresh_head_cache()
        :ok
    end
  end

  @doc """
  The next version number a new release may allocate: `max(version) + 1` INCLUDING
  yanked releases (expert review #10). A yanked version is a tombstone, not a free
  slot — `head/0` excludes yanked for rollout targeting, so allocating from
  `head() + 1` after a yank would collide on the unique version index forever,
  permanently wedging capture.
  """
  @spec next_version() :: pos_integer()
  def next_version do
    (Repo.aggregate(Release, :max, :version) || 0) + 1
  end

  @doc """
  Yanks `version`: drops it from HEAD, makes its statements unappliable, cancels any
  pending forward migration jobs targeting it, and refreshes this node's HeadCache
  (other nodes converge within the cache TTL). `Migrator.revert/3` yanks the
  from-version by default; call this directly to pull a bad release before any revert.
  """
  @spec yank(pos_integer()) :: :ok | {:error, :unknown_version}
  def yank(version) do
    case Repo.get_by(Release, version: version) do
      nil ->
        {:error, :unknown_version}

      release ->
        {:ok, _} = release |> Ecto.Changeset.change(yanked: true) |> Repo.update()

        # Cancel every NOT-YET-STARTED forward job to this version (`@yank_cancel_states`), but NOT
        # an `executing` one — see that attribute. Round-2 #22 cancelled executing too on the
        # reasoning "the copy's `after` releases the lease and no cutover has happened yet", but an
        # Oban cancel of an executing job is a brutal exit that SKIPS the `after`; letting it complete
        # cleanly and relying on revert_stranded + status.above_head (#19) is the correct handling.
        Oban.cancel_all_jobs(
          from(j in Job,
            where: j.worker == "Fathom.Migrator.ShardMigrationJob",
            where: j.state in @yank_cancel_states,
            where: fragment("(?->>'target')::bigint = ?", j.args, ^version)
          )
        )

        refresh_head_cache()

        # Expert review #32: a yank leaves the template ahead of the fleet (it still has the yanked
        # migration applied) — warn the operator to backwards-migrate it before the next release.
        check_template_drift()
        :ok
    end
  end

  @doc """
  Enqueues reverts for active shards stranded ON a yanked version above HEAD
  (expert review round-2 #22): a migration that completed in the yank's race window
  cut its shard over to the yanked version AFTER the fleet revert read
  `shards_at_version`, and — being above HEAD — no laggard sweep ever converges it.
  Reverts go to the current HEAD (the version the fleet reverted to), non-forced, so
  the per-shard write-age guard still protects post-cutover writes. Shards at a
  yanked version BELOW head are NOT ordinary laggards (expert review 2026-12-01 #11, which
  corrects this doc): they were refused an unforced revert (`writes_since_cutover`), the
  operator walked the template back and captured a later version, and replaying that
  version's DDL onto a schema that still has the yanked one's would corrupt or quarantine
  them. The rollout leaves them out (`unbuildable_versions/1`), `ShardMigration.run/3`
  refuses them with `:stranded_on_yanked` (the job cancels without quarantining), and a
  forced `revert(yanked, target, force: true)` is what moves them. Run from `ReconcileJob`;
  returns `{:ok, enqueued_count}`.
  """
  @spec revert_stranded() :: {:ok, non_neg_integer()}
  def revert_stranded do
    case head() do
      0 ->
        {:ok, 0}

      head ->
        yanked_above =
          Repo.all(from(r in Release, where: r.yanked and r.version > ^head, select: r.version))

        count =
          Enum.reduce(yanked_above, 0, fn version, acc ->
            {:ok, n} = revert(version, head, yank: false, skip_guarded: true)
            acc + n
          end)

        {:ok, count}
    end
  end

  # Best-effort: the cache TTL-refreshes anyway; a down cache must not fail a yank.
  defp refresh_head_cache do
    _ = Fathom.Migrator.HeadCache.refresh()
    :ok
  catch
    :exit, _ -> :ok
  end

  @doc "All released versions, oldest first."
  @spec list() :: [Release.t()]
  def list, do: Repo.all(from r in Release, order_by: [asc: r.version])

  @doc """
  The columns a release LISTING needs, oldest first — version, name, and the two gate flags.

  Deliberately separate from `list/0` rather than narrowing it (expert review 2026-08-26 #30).
  `list/0` is a public API returning `Release.t()`, and `statements` / `statement_args` are the
  point of it for a caller inspecting captured DDL; narrowing it in place would have silently
  broken those. What it was NOT good for is a dashboard: `Fleet.migrations/0` called it every 5 s
  per connected viewer while the template renders exactly three fields, so the full DDL of every
  Django migration ever captured crossed the wire each tick, growing monotonically with the app's
  migration history.
  """
  @spec list_summary() :: [
          %{version: integer(), name: String.t(), yanked: boolean(), requires_review: boolean()}
        ]
  def list_summary do
    Repo.all(
      from r in Release,
        order_by: [asc: r.version],
        select: %{
          version: r.version,
          name: r.name,
          yanked: r.yanked,
          requires_review: r.requires_review
        }
    )
  end

  @doc """
  The template's `django_migrations` count recorded by the most recently captured version, or `nil`
  if nothing is captured yet or the latest release predates the count (expert review #6). This is
  the DURABLE baseline the non-atomic-gap check compares a new capture's pre-transaction count
  against — no in-memory Capture state (the shared-singleton false-alarm the earlier attempt hit).
  """
  @spec last_template_count() :: non_neg_integer() | nil
  def last_template_count do
    Repo.one(
      from(r in Release,
        order_by: [desc: r.version],
        limit: 1,
        select: r.template_migration_count
      )
    )
  end

  @doc """
  The fleet convergence snapshot (expert review #25) — the deploy gate a Django CI/CD reads before
  shipping app code that depends on HEAD. `converged` (laggards == 0) is the "safe to deploy the new
  app version" signal; `failed` surfaces quarantined shards to triage; `pending_review` lists
  versions held below HEAD awaiting operator sign-off (#1/#6). Exposed over HTTP at
  `GET /api/migrations/status`.

  **Rate and ETA (expert review 2026-08-01 #43).** `ReconcileJob` converges the cold tail at
  `:reconcile_batch_size` shards per hourly cron — 100/hour by default, i.e. months for a deep
  fleet — and until now an operator had nothing to raise that knob *from*. `rate_per_hour` is
  shards that reached HEAD in the trailing hour; `eta_seconds` is `laggards / rate` projected at
  that rate. Both are `nil` when there is nothing to project: `eta_seconds` is `nil` while the
  rate is 0 (a stalled or not-yet-started rollout has no finish time — reporting a huge number
  would read as progress) and `0` when already converged.

  The rate is measured, not assumed, so it prices in whatever the real ceiling is — batch size,
  the `migrations` queue concurrency, per-shard S3 round trips, or drain contention with live
  traffic. Raising `:reconcile_batch_size` and watching `rate_per_hour` fail to follow is the
  signal that the bottleneck is somewhere else.
  """
  # `review_blocks` was missing here: expert review 2026-08-01 #26 added it to the returned map
  # deliberately as a NEW field (rather than changing `pending_review`'s type, which would have
  # been a consumer break on a published control-plane endpoint) — and the spec was not updated
  # with it, so the declaration described the pre-#26 response.
  #
  # `eta_seconds` is `integer()` rather than `non_neg_integer()` because that is what dialyzer can
  # prove: it is a division of two counts and nothing in the type system rules out a negative,
  # even though the values feeding it cannot produce one. Stating the provable bound beats stating
  # an intent the compiler cannot check.
  @spec status() :: %{
          head: non_neg_integer(),
          laggards: non_neg_integer(),
          above_head: non_neg_integer(),
          in_flight: non_neg_integer(),
          failed: non_neg_integer(),
          converged: boolean(),
          pending_review: [pos_integer()],
          review_blocks: [map()],
          rate_per_hour: non_neg_integer(),
          eta_seconds: integer() | nil,
          stalled: non_neg_integer(),
          # Added with the fields, not after them. This exact spec is the worked example in
          # AGENTS.md § Typing of a stale declaration on a published shape: `review_blocks` was
          # added to the code and to every caller and never here, and dialyzer's answer to a closed
          # map that omits a key it can see being written is to call whole paths unreachable.
          stamp_drift: non_neg_integer(),
          stamp_drift_checked: non_neg_integer()
        }
  def status do
    head = head()
    # Read ONCE (expert review 2026-10-01 perf #29): both fields below derive from it, and each
    # call is a full release fetch.
    review = pending_review()
    laggards = Directory.count_laggards(head)
    above_head = Directory.count_above_head(head)
    in_flight = Directory.count_in_flight(head)
    rate = rollout_rate(head)

    %{
      head: head,
      laggards: laggards,
      # Active shards stranded ABOVE head (a yanked vN that completed in the race window). Unlike
      # stamp_drift (point-in-time drill evidence), this is the directory's CURRENT claim, so it is
      # folded into `converged`: a deploy gate must not read the fleet as homogeneous at HEAD while
      # a tenant still serves the reverted-away schema (expert review 2026-09-05 #19). revert_stranded
      # cannot clear it for a live tenant (the write-age guard refuses), so it stays non-zero — a real
      # signal — until an operator resolves it, instead of an hourly log line under a green gate.
      above_head: above_head,
      # Shards mid-migration and still below head: serving vN-1 until their cutover, so not
      # converged (expert review 2026-10-08 #6). A new field rather than a change to `laggards`, whose
      # meaning ("active and behind": what the sweep will pick up) the ETA and dashboards rely on.
      in_flight: in_flight,
      failed: Directory.count_failed(),
      # A quarantined shard below head is NOT converged (expert review 2026-10-10 #4): it serves the
      # old schema and no sweep touches it until requeued, yet `laggards` is active-only, so a
      # brownout that quarantined a fleet slice left the deploy gate green.
      converged:
        laggards == 0 and above_head == 0 and in_flight == 0 and
          Directory.count_failed_off_head(head) == 0,
      # `pending_review` stays a list of VERSION NUMBERS. Changing it to the block objects broke
      # `migration_controller_test` immediately, which is the API's own consumers telling you the
      # same thing: this is a published control-plane endpoint and a field changing type is a
      # break for anyone reading it. The legible form (#26) is additive, in `review_blocks`.
      pending_review: Enum.map(review, & &1.version),
      review_blocks: Enum.map(review, &review_block/1),
      rate_per_hour: rate,
      eta_seconds: eta_seconds(laggards, rate),
      stalled: stalled_count(),
      # THE THREE-PLACE STAMP, published beside `converged` rather than folded into it (expert
      # review 2026-08-24 #25). `laggards` — and therefore `converged` — reads `schema_version`
      # alone, so a shard whose stored FILE is behind while its ROW says HEAD counts as converged,
      # and a release gate on this endpoint ships against shards that are not at HEAD.
      #
      # NOT folded into `converged`, for two separate reasons and both matter. It is a published
      # control-plane field, and the note above on `pending_review` records what changing one costs.
      # More importantly `last_verify_status` is POINT-IN-TIME: a shard repaired since its last
      # drill still carries the old status, so a boolean gate driven by it would block deploys on
      # stale evidence. A caller that wants to gate on drift can, explicitly.
      #
      # `stamp_drift_checked` is the denominator and is not optional decoration: the drill is OFF by
      # default and samples, so `stamp_drift: 0` against `stamp_drift_checked: 0` means "nobody has
      # looked", which is the opposite of what a bare zero suggests.
      stamp_drift: Directory.count_stamp_drift(),
      stamp_drift_checked: Directory.stamp_drift_checked()
    }
  end

  # Migration jobs that have been pending longer than `:migration_stall_after_ms` (default 10 min) —
  # the shards that are **not making progress and will not say so**.
  #
  # A `{:retry, _}` from `ShardMigration.run/3` (shard busy, lease held) snoozes, and an Oban snooze
  # raises `max_attempts` alongside `attempt`, so such a job never exhausts, never quarantines, and
  # never appears in `failed`. Observed at attempt 122/127 on the 2026-08-04 rig with an EMPTY
  # `errors` array while its tenant was permanently unmigratable. Retrying forever is correct — busy
  # and lease-held both clear on their own — but before this the ONLY way to tell "stuck for twenty
  # minutes" from "about to succeed" was to hand-write an Ecto query against `oban_jobs`.
  #
  # This is what `eta_seconds` cannot tell you on its own: a fleet with one permanently stuck shard
  # reports a small, confident ETA that never comes true (`laggards / rate` is honest arithmetic on a
  # rate that is real but backward-looking). `stalled > 0` is the signal that the ETA is fiction.
  @spec stalled_count() :: non_neg_integer()
  defp stalled_count do
    cutoff = DateTime.add(DateTime.utc_now(), -stall_after_ms(), :millisecond)

    # RevertJob too (expert review 2026-10-08 #20): a revert deferred on a busy shard snoozes the
    # same way, and during an emergency rollback is the deferral an operator most needs to see.
    from(j in Job,
      where: j.worker in ["Fathom.Migrator.ShardMigrationJob", "Fathom.Migrator.RevertJob"],
      where: j.state in ["scheduled", "available", "retryable", "executing"],
      where: j.inserted_at < ^cutoff
    )
    |> Repo.aggregate(:count)
  end

  defp stall_after_ms,
    do: Application.get_env(:fathom, :migration_stall_after_ms, :timer.minutes(10))

  @doc """
  Shards that reached `head_version` in the trailing hour — the fleet rollout rate in shards/hour
  (expert review 2026-08-01 #43). `head_version` defaults to the current HEAD.

  Zero HEAD (no release yet) short-circuits to 0 without a query — there is no rollout to rate.
  (The query would also return 0, since a shard at the v0 default has never cut over and so has a
  NULL `cutover_at`; this is a saved round trip on every `status/0` before the first release, not
  a correctness guard.)
  """
  @spec rollout_rate(non_neg_integer() | nil) :: non_neg_integer()
  def rollout_rate(head_version \\ nil) do
    case head_version || head() do
      0 ->
        0

      v ->
        since = DateTime.add(DateTime.utc_now(), -@rate_window_seconds)
        Directory.count_cutovers_since(v, since)
    end
  end

  # nil, not :infinity or a huge integer — a stalled rollout has no finish time, and any number
  # here renders on a dashboard as if the rollout were moving.
  defp eta_seconds(0, _rate), do: 0
  defp eta_seconds(_laggards, 0), do: nil
  defp eta_seconds(laggards, rate), do: ceil(laggards / rate * @rate_window_seconds)

  @doc """
  Post-revert template drift check (expert review #32). After a fleet revert yanks version vN and
  flips HEAD to vN-1, the **template** shard still has vN's Django migration applied in its
  `django_migrations` and its schema — Django's migration graph is linear, so the next
  `makemigrations` builds on vN, and the next captured version assumes schema the fleet reverted
  away from → fleet-wide replay failure. The operator must backwards-migrate the template first
  (see `docs/migration.md`).

  Detected from stored counts alone (no template I/O, no SQL parsing): the highest **yanked** release
  above HEAD is where a fresh revert leaves the template, so if that version's captured template
  `django_migrations` count exceeds HEAD's, the template is ahead of the live fleet. Returns
  `:aligned`, `{:drift, details}`, or `:unknown` (the relevant releases predate
  `template_migration_count`).
  """
  @spec template_drift() :: :aligned | :unknown | {:drift, map()}
  def template_drift do
    case head() do
      0 ->
        :aligned

      head_version ->
        head_release = Repo.get_by(Release, version: head_version)

        yanked_above =
          Repo.one(
            from(r in Release,
              where: r.yanked and r.version > ^head_version,
              order_by: [desc: r.version],
              limit: 1
            )
          )

        cond do
          is_nil(yanked_above) ->
            :aligned

          is_nil(head_release) or is_nil(head_release.template_migration_count) or
              is_nil(yanked_above.template_migration_count) ->
            :unknown

          yanked_above.template_migration_count > head_release.template_migration_count ->
            {:drift,
             %{
               template_version: yanked_above.version,
               template_migration_count: yanked_above.template_migration_count,
               head_version: head_version,
               head_migration_count: head_release.template_migration_count
             }}

          true ->
            :aligned
        end
    end
  end

  @doc """
  Runs `template_drift/0` and, on `{:drift, _}`, emits `[:fathom, :migrator, :template_drift]`
  telemetry + a loud `Logger.error` so a post-revert wedge is alertable, not discovered at the next
  fleet-wide `makemigrations`. Called once from `yank/1` (the revert moment); also safe to run
  manually. Returns the drift result.
  """
  @spec check_template_drift() :: :aligned | :unknown | {:drift, map()}
  def check_template_drift do
    case template_drift() do
      {:drift, d} = drift ->
        :telemetry.execute([:fathom, :migrator, :template_drift], %{count: 1}, d)

        Logger.error(
          "template migration drift after revert: the template still has v#{d.template_version} " <>
            "applied (django_migrations count #{d.template_migration_count}) but fleet HEAD is " <>
            "v#{d.head_version} (count #{d.head_migration_count}). Backwards-migrate the template " <>
            "(`manage.py migrate <app> <prev>`) before the next makemigrations, or the next captured " <>
            "version assumes reverted-away schema and fails fleet-wide. See docs/migration.md."
        )

        drift

      other ->
        other
    end
  end

  # --- fork-from-template (finding #10): new-tenant bootstrap at HEAD ---

  @default_template_drain_ms 5_000

  @doc """
  Retains a `template@HEAD` snapshot — the fork source for `fork_from_template/1`.
  Run after migrating the template (e.g. via `mix fathom.snapshot template-head`).

  Drains the template's coordinator first so its stored object is flushed +
  current (`{:error, :busy}` if it won't drain — e.g. a `manage.py migrate` session
  is still open; retry once it finishes), then refuses if a LIVE node still holds
  the template's lease (`{:error, {:held, owner, _}}` — the cross-node guard, same as
  `Fathom.Snapshots.restore/3`), then copies the template's live stored object to
  `<template>@<HEAD>` via the existing `Storage.retain/2`. Never snapshots a
  half-migrated template: an active migrate session holds a connection, so the
  drain refuses. Returns `{:ok, head}`, `{:error, :no_template}` (no
  `:template_shard_id` configured), or `{:error, :no_head}` (no released version).
  """
  @spec retain_template_head(pos_integer()) :: {:ok, pos_integer()} | {:error, term()}
  def retain_template_head(drain_timeout \\ @default_template_drain_ms) do
    with {:ok, template} <- template_shard_id() do
      case head() do
        0 ->
          {:error, :no_head}

        head ->
          case Fathom.Shards.drain(template, drain_timeout) do
            :ok ->
              case Fathom.Shard.Storage.lease_holder(template) do
                :free -> retain_snapshot(template, head)
                # `lease_holder/1`'s probe is the 2-tuple and stays one — it answers WHO, not
                # WHEN. The error it becomes carries the third slot as `nil` because no steal
                # instant was computed here (expert review 2026-08-26 #23).
                {:held, owner} -> {:error, {:held, owner, nil}}
                {:error, reason} -> {:error, reason}
              end

            {:error, :busy} ->
              {:error, :busy}

            {:error, reason} ->
              {:error, {:drain_failed, reason}}
          end
      end
    end
  end

  defp retain_snapshot(template, head) do
    # VET BEFORE LABELLING (expert review 2026-10-15 #10): `retain/2` copies whatever the template's
    # object is to `<template>@<head>` without looking, and every fork born from it is then stamped
    # HEAD. Pull the object and require its schema to be provably HEAD (`Ledger.vet_at_head/3`).
    # The drain + free lease above keep the object still between this read and the copy.
    tmp =
      Path.join(
        System.tmp_dir!(),
        "tmplhead_#{template}_#{System.unique_integer([:positive])}.db"
      )

    try do
      case Fathom.Shard.Storage.pull(template, tmp) do
        {:ok, _etag} ->
          # AN UNSTAMPED TEMPLATE IS JUDGED BY ITS LEDGER (expert review 2026-11-07 #52). Django
          # never writes `PRAGMA user_version`, so a template migrated the documented way reads
          # label 0 with every name present, and the label compare refused it
          # (`{:template_not_at_head, %{label: 0}}`) — fork-from-template could not be enabled. A
          # label-0 file is now taken to be at HEAD and the names plus the absolute count decide, so
          # a template one behind or ahead is still refused; a file someone DID stamp keeps being
          # judged by its label. The label is checked where something real wrote it: on the FORK
          # copy `stamp_fork/3` re-vets after `Copy.migrate` stamps `user_version`. The obvious
          # alternative — stamp `user_version` on the template when `Capture.record/3` returns
          # `{:recorded, v}` — needs a write on the template's coordinator connection, and is wrong
          # for a template that Django migrated while capture was down.
          with :ok <-
                 Fathom.Migrator.Ledger.vet_at_head(tmp, head, "template #{template}",
                   label: :ledger_if_unstamped
                 ) do
            case Fathom.Shard.Storage.retain(template, head) do
              :ok -> {:ok, head}
              {:error, :enoent} -> {:error, :no_template_object}
              {:error, reason} -> {:error, reason}
            end
          end

        # No stored object for the template at all (never flushed): nothing to snapshot.
        {:absent, _} ->
          {:error, :no_template_object}

        {:error, reason} ->
          {:error, reason}
      end
    after
      Fathom.FS.rm_db(tmp)
    end
  end

  @doc """
  Births `dst_shard_id` AT the fleet HEAD by copying the retained `template@HEAD`
  snapshot into its live object and stamping the version places (finding #10) — see
  `Fathom.Migrator.ShardMigration.fork/4` for the mechanism. The admission path
  (`Fathom.Shards`, gated by `config :fathom, :fork_from_template`, off by default)
  calls this when minting a novel shard; on ANY non-`{:ok, _}` result the shard is
  simply born empty (today's behavior) — a checkout is never failed for this.

  Returns `{:ok, %{version: head}}`, or `{:error, :no_template_snapshot}` when no
  version is released (HEAD 0), no `:template_shard_id` is configured, or no
  `template@HEAD` snapshot object exists; `{:error, :template_shard}` refuses
  forking the template onto itself; other errors/`{:retry, _}` pass through.
  """
  @spec fork_from_template(String.t()) :: {:ok, map()} | {:retry, term()} | {:error, term()}
  def fork_from_template(dst_shard_id) do
    case template_shard_id() do
      {:ok, template} when template == dst_shard_id ->
        {:error, :template_shard}

      {:ok, template} ->
        case head() do
          0 -> {:error, :no_template_snapshot}
          head -> Fathom.Migrator.ShardMigration.fork(dst_shard_id, template, head)
        end

      {:error, :no_template} ->
        {:error, :no_template_snapshot}
    end
  end

  defp template_shard_id do
    case Fathom.ShardId.cast(Application.get_env(:fathom, :template_shard_id)) do
      {:ok, id} -> {:ok, id}
      :error -> {:error, :no_template}
    end
  end

  @doc """
  Enqueues a migration job for up to `limit` shards still behind HEAD, hottest
  first (the rollout sweep). Per-shard uniqueness de-dups against the lazy path and
  earlier sweeps. Returns `{:ok, enqueued_count}`.

  `opts[:unbuildable]` is the `{key, versions}` pair from `unbuildable_versions/1`: a caller that
  sweeps in several chunks (`ReconcileJob`) asks once per run and hands the answer back, because each
  ask reads the whole release chain (audit 2026-11-28 #19). It is used only while its key, `{head,
  yanked versions}`, still matches (audit 2026-11-30 #6): yanking a MIDDLE version changes buildability
  without moving HEAD, and a stale answer would keep offering shards whose jobs then cancel. The key is
  read from Postgres each chunk (one small query), not from a node-local counter, because a yank issued
  from another node's console must invalidate this node's run too.
  """
  @spec rollout(pos_integer(), keyword()) :: {:ok, non_neg_integer()}
  def rollout(limit \\ 100, opts \\ []) do
    case head() do
      0 ->
        {:ok, 0}

      head ->
        # Versions whose chain to HEAD cannot be built (a yanked or unreleased intermediate that is
        # not skippable) are left out of the SELECTION, not just cancelled afterwards (audit
        # 2026-11-22 #14). `run/3`'s pre-flight cancels each such shard as `unknown_version`, a
        # cancelled job is not a live state, and so the same hottest-first shards were offered and
        # cancelled again on every chunk of every run: the loop never saw a short chunk, the watermark
        # never filled, and the buildable tail behind them was starved.
        key = unbuildable_key(head)

        unbuildable =
          case Keyword.get(opts, :unbuildable) do
            {^key, versions} -> versions
            _ -> elem(unbuildable_versions(head), 1)
          end

        count =
          head
          |> Directory.laggards(limit, except_versions: unbuildable)
          |> Enum.map(
            &{&1.shard_id, ShardMigrationJob.new(%{shard_id: &1.shard_id, target: head})}
          )
          |> Fathom.BulkEnqueue.unique()

        {:ok, count}
    end
  end

  @doc """
  The stale versions whose chain to `head` cannot be built, as `{key, versions}` where `key` is
  `unbuildable_key/1` (the pair `rollout/2` accepts back as `opts[:unbuildable]`).

  Buildability is a property of (version, HEAD), so it is asked once per stale version, with the same
  function the pre-flight uses (`ShardMigration.chain_buildable?/2`); a shard that CAN jump a yanked
  version (`skippable_yanked/2`) stays in. A non-empty answer is REPORTED here, once per ask: a
  `[:fathom, :migrator, :unbuildable_chain]` event per version (the metric documented as THE signal for
  a permanently non-converging shard, whose only other producer is a job cancelling, which the
  selection filter now prevents on a default fleet; audit 2026-11-28 #18) and a rate-limited warning.
  """
  @spec unbuildable_versions(pos_integer()) :: {term(), [non_neg_integer()]}
  def unbuildable_versions(head) do
    unbuildable =
      head
      |> Directory.stale_versions()
      |> Enum.reject(&Fathom.Migrator.ShardMigration.chain_buildable?(&1, head))

    for version <- unbuildable do
      :telemetry.execute([:fathom, :migrator, :unbuildable_chain], %{count: 1}, %{
        shard_id: nil,
        target: head,
        missing: nil,
        version: version,
        source: :rollout
      })
    end

    if unbuildable != [] do
      Fathom.LogLimiter.log(:rollout_unbuildable, :warning, fn ->
        "rollout: shards at version(s) #{inspect(unbuildable)} have no buildable chain to " <>
          "HEAD #{head} (a yanked or unreleased intermediate); not enqueuing them"
      end)
    end

    {unbuildable_key(head), unbuildable}
  end

  # What a buildability answer depends on, cheaply: HEAD and which releases are yanked. A middle
  # version's yank moves neither HEAD nor any shard, but it changes which chains can be built.
  @doc false
  @spec unbuildable_key(pos_integer()) :: {pos_integer(), [non_neg_integer()]}
  def unbuildable_key(head) do
    yanked =
      Repo.all(
        from(r in Release, where: r.yanked == true, order_by: r.version, select: r.version)
      )

    {head, yanked}
  end

  @doc """
  Enqueues a revert job for every active shard at `from_version`, flipping them back
  to `to_version` (a pointer flip restoring the retained copy). Returns
  `{:ok, enqueued_count}`.

  Pass `force: true` to override the per-shard write-age guard: without it, any shard
  the directory shows active since its cutover refuses the revert (its job cancels)
  rather than silently discarding post-cutover writes — see
  `Fathom.Migrator.ShardMigration.revert/4` (finding #13).

  Yanks `from_version` first (expert review #12) so HEAD drops and the reconcile
  sweep / lazy migrate cannot re-apply the version being reverted away from.

  `yank: false` keeps the release live. There is NO per-shard "hold below HEAD"
  pin, so a shard reverted below HEAD is by definition a laggard: the reconcile
  sweep / lazy migrate-on-touch re-migrates it straight back within the hour. The
  once-documented "revert a few canary shards while the rollout continues" flow
  therefore does the flip and then silently undoes it. `force: true` with
  `yank: false` is REFUSED (`{:error, :force_revert_requires_yank}`) — it would
  discard each canary's post-cutover writes AND re-migrate within the hour, the
  destructive half with none of the benefit. A real canary-hold would need a
  `held_below` column on `shards` that `Directory.laggards/2`, `behind?/2` and the
  migrate-on-touch enqueue respect; that is a schema feature, deliberately not
  built here (expert review 2026-09-05 #31).
  """
  @enqueue_chunk 5_000

  @spec revert(non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, :force_revert_requires_yank}
  def revert(from_version, to_version, opts \\ []) do
    force? = Keyword.get(opts, :force, false)
    yank? = Keyword.get(opts, :yank, true)

    if force? and not yank? do
      # The one revert combination that ONLY destroys (expert review 2026-09-05 #31): `force: true`
      # discards each shard's post-cutover writes, and `yank: false` leaves HEAD at `from_version`
      # so the reconcile sweep / lazy migrate-on-touch re-migrates every reverted shard straight
      # back within the hour — there is no per-shard "hold below HEAD" pin, so the documented
      # canary-hold flow does the destructive half with none of the benefit. Refuse it rather than
      # silently discard writes for a revert that undoes itself.
      {:error, :force_revert_requires_yank}
    else
      if yank?, do: yank(from_version)

      {:ok,
       revert_pages(from_version, to_version, force?, Keyword.get(opts, :skip_guarded, false))}
    end
  end

  # Keyset-stream the shard_ids in pages instead of materializing every shard at the version as a
  # full struct (expert review 2026-07-18 #12 — a fleet revert loaded millions of rows into
  # memory). Process each page independently so a page's jobs commit and start reverting before
  # the next page is fetched (the emergency path wants shards reverting ASAP, not after a
  # full-fleet scan). Per page: upgrade in-flight jobs (force), then enqueue the rest.
  #
  # `skip_guarded?` (expert review 2026-10-12 #13; only the unforced reconcile sweep sets it) drops
  # shards whose directory row the write-age guard would refuse. Their RevertJob would cancel, but
  # only after cancelling and rescheduling the landing version's retirement, which pushed the
  # retained copy's retirement out another 7 days every hour. They stay counted in `above_head`.
  defp revert_pages(from_version, to_version, force?, skip_guarded?) do
    Directory.stream_ids_at_version(from_version, @enqueue_chunk)
    |> Stream.chunk_every(@enqueue_chunk)
    |> Enum.reduce(0, fn ids, acc ->
      ids =
        if skip_guarded? and not force?,
          do: Directory.ids_passing_revert_guards(ids, to_version),
          else: ids

      # Expert review #23: the per-shard dedup in `BulkEnqueue.unique/1` ignores `force`, so in the
      # intended operator flow — non-force sweep, guard cancels some shards, re-issue with
      # force: true — any shard whose first RevertJob was still in flight (snoozing on
      # :shard_busy / {:held, _}) was silently dropped from the force sweep; the surviving
      # non-force job then hit the guard and cancelled, so the shard was never reverted despite
      # the explicit force. Upgrade in-flight jobs' args instead. Round-2 #21 tightened this to
      # the WHOLE operation: upgrading only `force` while a snoozing job targeted a different
      # to_version force-reverted the shard (a destructive discard) to the WRONG version — so the
      # retarget sets to_version too (last operator command wins).
      forced = if force?, do: retarget_inflight_reverts(ids, to_version), else: 0

      enqueued =
        ids
        |> Enum.map(&{&1, RevertJob.new(%{shard_id: &1, to_version: to_version, force: force?})})
        |> Fathom.BulkEnqueue.unique()

      acc + enqueued + forced
    end)
  end

  @doc """
  Un-quarantines every `migration_failed` shard and re-enqueues its migration to the
  current HEAD (expert review #25) — the operator's "the cause is fixed, converge the
  frozen slice" API. Returns `{:ok, enqueued_count}` (0 when nothing is quarantined
  or no version is released).
  """
  @spec retry_failed() :: {:ok, non_neg_integer()}
  def retry_failed, do: requeue_failed_since(nil)

  @doc """
  `retry_failed/0` restricted to shards quarantined at least `cool_off_ms` ago — the reconcile job's
  automatic requeue (expert review 2026-10-10 #4). Without it a quarantine, even one caused by a
  transient outage, was permanent until an operator ran `retry_failed/0`.
  """
  @spec retry_cooled_failed(non_neg_integer()) :: {:ok, non_neg_integer()}
  def retry_cooled_failed(cool_off_ms) do
    requeue_failed_since(DateTime.add(DateTime.utc_now(), -cool_off_ms, :millisecond))
  end

  defp requeue_failed_since(cutoff) do
    # PER CHUNK, not per fleet (expert review 2026-08-26 #21). This used to materialize every
    # quarantined shard as a full struct via `Directory.failed_shards/0` and hand every id to
    # `requeue_failed/1` in ONE statement — and Postgres caps a statement at 65 535 bind
    # parameters, so past ~65k quarantined shards the operator's documented recovery API was a
    # hard error. It failed exactly when a large slice is quarantined (a fleet-wide S3 outage
    # burning attempts), i.e. during the incident it exists for.
    #
    # Requeue-and-enqueue per chunk, mirroring `revert/3`: the first shards start converging
    # before the scan finishes, which is what the emergency path wants.
    # `head` is read ONCE, outside the scan: a release landing mid-sweep would otherwise send
    # earlier chunks to one target and later ones to another.
    head = head()

    count =
      Directory.stream_failed(5_000, cutoff)
      |> Stream.chunk_every(@enqueue_chunk)
      |> Enum.reduce(0, fn chunk, acc ->
        # Un-quarantine FIRST, and unconditionally — including when no version is released. That
        # is the pre-existing contract: `retry_failed/0` returns `{:ok, 0}` with `head() == 0`
        # while still returning the shards to `active`, because "un-quarantine" and "enqueue a
        # migration" are separate halves and only the second needs a target.
        ids = Enum.map(chunk, &elem(&1, 0))

        # The cooled (automatic) path counts against the per-shard cap; the operator path resets it.
        _ =
          if cutoff,
            do: Directory.requeue_cooled_failed(ids),
            else: Directory.requeue_failed(ids)

        acc + enqueue_laggards(chunk, head)
      end)

    {:ok, count}
  end

  defp enqueue_laggards(_chunk, 0), do: 0

  defp enqueue_laggards(chunk, head) do
    chunk
    |> Enum.filter(fn {_id, version} -> version < head end)
    |> Enum.map(fn {id, _version} ->
      {id, ShardMigrationJob.new(%{shard_id: id, target: head})}
    end)
    |> Fathom.BulkEnqueue.unique()
  end

  @doc """
  Whether a fleet revert away from `from_version` has completed, and what's left:
  `%{remaining, in_flight, failed}` — shards still active at the version, revert jobs
  still in flight for them, and quarantined shards fleet-wide. Before this the only
  way to answer "did the revert land?" was trawling `oban_jobs` for discarded rows
  (expert review #24).
  """
  @spec revert_status(non_neg_integer()) :: %{
          remaining: non_neg_integer(),
          in_flight: non_neg_integer(),
          failed: non_neg_integer()
        }
  def revert_status(from_version) do
    # The remaining count is an aggregate (#12) — never materialize the (millions-large) set just to
    # length/1 it. The in-flight count streams the ids in keyset pages and counts revert jobs per
    # chunk, so memory stays bounded regardless of fleet size.
    remaining = Directory.count_at_version(from_version)

    # ONE JOIN, not O(N/5000) round trips with 5 000 binds each (expert review 2026-08-26 #34).
    # The relation wanted — "RevertJobs in a live state whose shard is still at this version" — is
    # a single join, and an operator polls this repeatedly while watching an emergency fleet revert
    # drain.
    #
    # MEASURED, because the finding flags its own falsifying condition: "if the planner hash-joins
    # over the whole live job set rather than using oban_jobs_worker_shard_id_live_index, the
    # current chunked form may genuinely be better and this finding is wrong."
    #
    # EXPLAIN (ANALYZE) on 20 000 shards at the version, 20 000 live RevertJobs and 60 000 other
    # live jobs: the planner DOES hash-join (Seq Scan on oban_jobs, 60 000 rows removed by filter,
    # hashed against a 20 000-row scan of shards). And it is still much faster —
    # **chunked 35 ms vs joined 6 ms**, identical results. The condition the finding named as
    # falsifying occurs and turns out not to matter at this size, because 4 round trips carrying
    # 5 000 binds each plus streaming 20 000 ids costs more than one hash join over 80 000 rows.
    #
    # WHAT IS NOT MEASURED, and is the honest caveat: at 1M shards the hash build is ~50x larger
    # (~1M rows) and may spill. The chunked form's bind-parameter cost grows too, so this is not
    # obviously the wrong trade there — but it is unverified above 20k, and `EXPLAIN (ANALYZE)` on
    # a production-sized directory is the check to run before assuming it holds.
    in_flight =
      Repo.aggregate(
        from(j in Job,
          join: s in Directory.Shard,
          on: s.shard_id == fragment("?->>'shard_id'", j.args),
          where: j.worker == "Fathom.Migrator.RevertJob",
          where: j.state in @unique_states,
          where: s.schema_version == ^from_version,
          where: s.status == "active"
        ),
        :count
      )

    %{remaining: remaining, in_flight: in_flight, failed: Directory.count_failed()}
  end

  # Rewrite in-flight revert jobs to THIS force sweep's operation — force: true AND
  # its to_version (round-2 #21; see the call site). An EXECUTING job's deserialized
  # args can't be changed here, but a guard refusal re-checks its row before going
  # terminal (RevertJob), so the upgrade still lands.
  defp retarget_inflight_reverts(shard_ids, to_version) do
    # type/2 so the patch binds as a jsonb OBJECT — a plain/pre-encoded binding goes
    # over as a jsonb string scalar, and `object || scalar` builds a 2-element array
    # instead of merging.
    patch = %{"force" => true, "to_version" => to_version}

    shard_ids
    |> Enum.chunk_every(@enqueue_chunk)
    |> Enum.reduce(0, fn chunk, acc ->
      {n, _} =
        from(j in Job,
          where: j.worker == "Fathom.Migrator.RevertJob",
          where: j.state in @unique_states,
          where: fragment("?->>'shard_id'", j.args) in ^chunk,
          where:
            fragment("(?->>'force')::boolean IS DISTINCT FROM true", j.args) or
              fragment("(?->>'to_version')::bigint IS DISTINCT FROM ?", j.args, ^to_version),
          update: [set: [args: fragment("? || ?", j.args, type(^patch, :map))]]
        )
        |> Repo.update_all([])

      acc + n
    end)
  end
end
