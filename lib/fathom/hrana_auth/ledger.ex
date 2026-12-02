defmodule Fathom.HranaAuth.Ledger do
  @moduledoc """
  The issuance ledger for Hrana tokens (expert review 2026-08-01 #37).

  The per-shard lifecycle was complete — mint, zero-downtime `rotate/1`, immediate `revoke/1`, a
  read-only scope — but nothing above one shard: no record of which tokens were ever issued, so
  "what is outstanding?" had no answer and the only fleet-wide lever was rotating
  `secret_key_base`, which invalidates every tenant's token simultaneously (an outage, not a
  revocation).

  Two properties this deliberately keeps:

    * **Recording never fails a mint.** `record/1` rescues everything. `mix fathom.token` runs with
      config only and no `Repo` at all, and a Postgres blip must not stop an operator issuing a
      credential. An incomplete ledger under-reports what is outstanding, which is the safe
      direction: the bulk revoke built on it then revokes LESS than it might, never more.
    * **Claims only, never the secret.** See `Fathom.HranaAuth.Issuance`.
  """
  import Ecto.Query

  require Logger

  alias Fathom.HranaAuth.Issuance
  alias Fathom.Repo

  @doc """
  Record a mint. Best-effort by design — see the moduledoc. Returns `:ok` regardless so no caller
  is tempted to treat a ledger outage as a mint failure.
  """
  @spec record(keyword()) :: :ok
  def record(attrs) do
    %Issuance{}
    |> Issuance.changeset(%{
      shard_id: Keyword.fetch!(attrs, :shard_id),
      token_version: Keyword.fetch!(attrs, :token_version),
      scope: to_string(Keyword.get(attrs, :scope, :rw)),
      actor: Keyword.get(attrs, :actor),
      minted_at: Keyword.get(attrs, :minted_at, DateTime.utc_now()),
      expires_at: Keyword.get(attrs, :expires_at)
    })
    |> Repo.insert()
    |> case do
      {:ok, _} -> :ok
      {:error, changeset} -> log_skip(attrs, changeset)
    end
  rescue
    # No Repo (the mix-task path), Postgres unreachable, table missing on an un-migrated node.
    e -> log_skip(attrs, e)
  catch
    :exit, reason -> log_skip(attrs, reason)
  end

  defp log_skip(attrs, reason) do
    Logger.warning(
      "hrana token ledger: NOT recording the mint for #{inspect(Keyword.get(attrs, :shard_id))} " <>
        "(#{brief(reason)}). The token is valid; the audit record is missing, so a later " <>
        "revoke_issued_before/2 will not know about it."
    )

    :ok
  end

  # One line, not the whole term. A `DBConnection.OwnershipError` inspects to roughly a kilobyte of
  # sandbox advice, and this warning fires once per affected mint — enough volume on a green test
  # run to train a reader into skipping warnings, which is the opposite of what a security-audit
  # gap should do. The exception type plus its first line identifies every realistic cause (no Repo,
  # Postgres down, table missing on an un-migrated node) without the wall of text.
  defp brief(%Ecto.Changeset{} = cs) do
    "invalid: " <> (cs |> Ecto.Changeset.traverse_errors(fn {msg, _} -> msg end) |> inspect())
  end

  defp brief(%{__struct__: mod} = e) when is_exception(e) do
    first_line = e |> Exception.message() |> String.split("\n") |> hd()
    "#{inspect(mod)}: #{String.slice(first_line, 0, 120)}"
  end

  defp brief(other), do: other |> inspect() |> String.slice(0, 160)

  @doc """
  Issuances for `shard_id` that are still **outstanding** — their embedded `token_version` is at or
  above the shard's current revocation floor AND the token has not expired, so a token from that
  mint still verifies.

  This is the question the ledger exists to answer, and it is why the rows are append-only: history
  is not edited by a revoke, it is reinterpreted against the floor and the clock. An issuance with
  no recorded `expires_at` (a non-expiring token, or a row from before the column) is kept: it MAY
  still verify, and for an incident tool that is the safe direction (expert review 2026-11-07 #33).
  """
  @spec outstanding(String.t()) :: [Issuance.t()]
  def outstanding(shard_id) do
    # The GRACE version counts (expert review 2026-12-01 #12): while a graceful rotate's window is open
    # a token at `floor - 1` still verifies, so it is outstanding. `{nil, nil}` = no directory row = 1.
    {floor, bumped_at} = Fathom.Directory.token_floor_info(shard_id)
    min_version = Fathom.HranaAuth.min_live_version(floor || 1, bumped_at)
    now = DateTime.utc_now()

    Repo.all(
      from i in Issuance,
        where: i.shard_id == ^shard_id and i.token_version >= ^min_version,
        where: is_nil(i.expires_at) or i.expires_at > ^now,
        order_by: [desc: i.minted_at]
    )
  end

  @doc "Every issuance for `shard_id`, newest first — the audit view, including revoked history."
  @spec history(String.t(), pos_integer()) :: [Issuance.t()]
  def history(shard_id, limit \\ 100) do
    Repo.all(
      from i in Issuance,
        where: i.shard_id == ^shard_id,
        order_by: [desc: i.minted_at],
        limit: ^limit
    )
  end

  @doc """
  Keyset-streams the same set a page at a time, ordered by `shard_id` (expert review 2026-08-26
  #31).

  `shards_issued_before/1` was an unbounded `distinct` join with **no `LIMIT`**, and
  `HranaAuth.revoke_issued_before/2` applied its `:limit` with `Enum.take` AFTER the whole result
  was in memory — so `limit: 100` still loaded every affected shard in the fleet. That runs during
  a credential-compromise response, i.e. when it matters most.

  `distinct` plus keyset paging is safe here because both are on the SAME column: `DISTINCT ON
  shard_id` with `shard_id > last` and `ORDER BY shard_id` cannot skip or repeat a row, which is
  not true of a distinct over one column paged by another.

  **The join predicate is worth knowing about before trusting the plan.** `i.token_version >=
  s.token_version` has no supporting index; the only issuance indexes are `[:minted_at]` and
  `[:shard_id, :minted_at]`, so the `minted_at` range scan is the only selective step. Paging by
  `shard_id` leans on the second of those. `EXPLAIN` this if issuances ever densify — the finding
  flags it as the thing most likely to stop being true.

  **Only mints that STILL VERIFY (expert review 2026-11-07 #33).** The predicate also requires the
  token not to have expired (`expires_at` NULL or in the future). It used to select "ever minted":
  under the prod config (`HRANA_AUTH=required` refuses to boot without a finite max age) every
  tenant minted before the cutoff kept a row that never went away, and every 60 s console mint
  stayed in the sweep too, so a scalpel for "a laptop lost on Feb 15" revoked every tenant an
  operator ever looked at. `revoke/1` then bumps the shard's floor, which kills EVERY token of the
  shard, so over-selecting here is not harmless — it is the blast radius. A NULL `expires_at`
  (non-expiring tokens, rows from before the column) is kept: it may still verify, and for an
  incident tool the safe direction is to revoke too much rather than miss a live token. The `now`
  is taken once, when the stream is built, so every page judges expiry by the same instant.
  """
  @spec stream_issued_before(DateTime.t(), pos_integer()) :: Enumerable.t()
  def stream_issued_before(%DateTime{} = cutoff, page_size \\ 1_000) do
    now = DateTime.utc_now()
    grace_cutoff = Fathom.HranaAuth.grace_cutoff()

    Stream.resource(
      fn -> "" end,
      fn last ->
        ids =
          Repo.all(
            from i in Issuance,
              left_join: s in Fathom.Directory.Shard,
              on: s.shard_id == i.shard_id,
              where: i.minted_at < ^cutoff and i.shard_id > ^last,
              # The shard's lowest still-verifying version (`HranaAuth.min_live_version/2` in SQL):
              # its floor, minus one while the rotate's grace window is open; a mint for an id with no
              # directory row (a floor-less shard verifies at 1) is still selected (expert review
              # 2026-12-01 #12). A NULL `bumped_at` (a hard revoke) compares NULL, so no grace.
              where:
                i.token_version >=
                  fragment(
                    "coalesce(?, 1) - CASE WHEN ? > ? THEN 1 ELSE 0 END",
                    s.token_version,
                    s.token_version_bumped_at,
                    type(^grace_cutoff, :utc_datetime_usec)
                  ),
              where: is_nil(i.expires_at) or i.expires_at > ^now,
              distinct: true,
              order_by: [asc: i.shard_id],
              limit: ^page_size,
              select: i.shard_id
          )

        case ids do
          [] -> {:halt, last}
          _ -> {ids, List.last(ids)}
        end
      end,
      fn _ -> :ok end
    )
  end
end
