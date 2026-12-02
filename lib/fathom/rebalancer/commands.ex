defmodule Fathom.Rebalancer.Commands do
  @moduledoc """
  The handoff command channel API. The orchestrator `issue/3`s a command for a node and
  `await/2`s its completion; each node's `CommandPoller` reads `pending_for/1` and
  `complete/3`s. Postgres carries it because there's no BEAM cluster to RPC across.
  """
  import Ecto.Query, only: [from: 2]

  alias Fathom.Rebalancer.Command
  alias Fathom.Repo

  @doc "Issues `command` (`\"drain\"` | `\"drain_for_migration\"` | `\"flush\"`) of `shard_id` for `node` to execute."
  @spec issue(String.t(), String.t(), String.t()) ::
          {:ok, Command.t()} | {:error, Ecto.Changeset.t()}
  def issue(shard_id, node, command) do
    %Command{}
    |> Command.changeset(%{shard_id: shard_id, node: node, command: command})
    |> Repo.insert()
  end

  @doc "Pending commands addressed to `node` (one name, or a list of names this node answers to), oldest first."
  @spec pending_for(String.t() | [String.t()]) :: [Command.t()]
  def pending_for(nodes) do
    nodes = List.wrap(nodes)

    Repo.all(
      from c in Command,
        where: c.node in ^nodes and c.status == "pending",
        order_by: [asc: c.inserted_at]
    )
  end

  @doc "Every still-`pending` command across the fleet, oldest first (the dashboard's in-flight handoffs)."
  @spec all_pending() :: [Command.t()]
  def all_pending do
    Repo.all(from c in Command, where: c.status == "pending", order_by: [asc: c.inserted_at])
  end

  @doc """
  Marks a command terminal (`"done"` | `"failed"` | `"cancelled"`) with an optional detail string.

  Applies ONLY while the command is still `pending` (expert review 2026-10-12 #34). A command
  that already reached a terminal status keeps it, and the call returns `{:error, :already_terminal}`
  rather than overwriting a `cancelled` or `done` with a late completion.
  """
  @spec complete(Command.t(), String.t(), String.t() | nil) ::
          {:ok, Command.t()} | {:error, :already_terminal | Ecto.Changeset.t()}
  def complete(%Command{} = command, status, detail \\ nil) do
    detail = clip_detail(detail)
    changeset = Command.changeset(command, %{status: status, detail: detail})

    if changeset.valid? do
      {n, _} =
        Repo.update_all(
          from(c in Command, where: c.id == ^command.id and c.status == "pending"),
          set: [status: status, detail: detail, updated_at: DateTime.utc_now()]
        )

      if n == 1, do: {:ok, get(command.id)}, else: {:error, :already_terminal}
    else
      {:error, changeset}
    end
  end

  # `detail` is a varchar(255) and callers interpolate `inspect(reason)` (a drain failure, a Postgres
  # error, an unmatched term), which routinely runs past it. An over-long value raised
  # `Postgrex.Error` (string_data_right_truncation) out of `complete/3`, so the command stayed
  # `pending` and the migrator or handoff that awaited it read "unresponsive node" for what was a
  # finished, failed command (expert review 2026-12-01 #16). Clip it: the head of the reason is the
  # part an operator needs, and a terminal status must always land.
  @detail_max 255
  defp clip_detail(detail) when is_binary(detail) do
    # Codepoints, not graphemes: the column's limit is in characters (codepoints).
    case String.codepoints(detail) do
      cps when length(cps) > @detail_max -> Enum.join(Enum.take(cps, @detail_max - 1)) <> "…"
      _ -> detail
    end
  end

  defp clip_detail(other), do: other

  @doc "The command by id, or nil."
  @spec get(integer()) :: Command.t() | nil
  def get(id), do: Repo.get(Command, id)

  @doc """
  Cancels every still-`pending` `drain` for `shard_id` (finding #7). Called on a handoff
  revert so a drain whose `await` timed out (row left `pending`) can't fire later and drain
  the source right after traffic was restored to it. Returns the number cancelled.
  """
  @spec cancel_pending_drains(String.t()) :: non_neg_integer()
  def cancel_pending_drains(shard_id) do
    {n, _} =
      Repo.update_all(
        from(c in Command,
          where: c.shard_id == ^shard_id and c.command == "drain" and c.status == "pending"
        ),
        set: [status: "cancelled", detail: "handoff reverted", updated_at: DateTime.utc_now()]
      )

    n
  end

  @doc "Cancels command `id` only if it is still `pending` (a racing completion is never overwritten)."
  @spec cancel_if_pending(integer(), String.t()) :: non_neg_integer()
  def cancel_if_pending(id, detail) do
    detail = clip_detail(detail)

    {n, _} =
      Repo.update_all(
        from(c in Command, where: c.id == ^id and c.status == "pending"),
        set: [status: "cancelled", detail: detail, updated_at: DateTime.utc_now()]
      )

    n
  end

  @doc """
  Deletes terminal (done/failed/cancelled) commands older than `older_than_ms` ago (finding
  #12). `rebalance_commands` was never pruned, so terminal rows accumulated forever. Returns
  the number deleted.
  """
  @spec prune_terminal(non_neg_integer()) :: non_neg_integer()
  def prune_terminal(older_than_ms) do
    cutoff = DateTime.add(DateTime.utc_now(), -older_than_ms, :millisecond)

    {n, _} =
      Repo.delete_all(
        from(c in Command,
          where: c.status in ["done", "failed", "cancelled"] and c.updated_at < ^cutoff
        )
      )

    n
  end

  @doc """
  Marks `pending` commands older than `older_than_ms` ago as `failed` (finding #12): a
  command addressed to an off/absent node stays pending forever otherwise. The window is far
  longer than a handoff's lifetime (await timeouts + retries), so a legitimately in-flight
  command is never expired. Returns the number expired.
  """
  @spec expire_stale_pending(non_neg_integer()) :: non_neg_integer()
  def expire_stale_pending(older_than_ms) do
    cutoff = DateTime.add(DateTime.utc_now(), -older_than_ms, :millisecond)

    {n, _} =
      Repo.update_all(
        from(c in Command, where: c.status == "pending" and c.inserted_at < ^cutoff),
        set: [status: "failed", detail: "expired (node absent)", updated_at: DateTime.utc_now()]
      )

    n
  end

  @doc """
  Blocks until command `id` reaches a terminal status or `timeout_ms` elapses (polling
  every `poll_ms`). Returns `{:ok, command}` when `done`, `{:error, {:command_failed,
  detail}}` when `failed`, or `{:error, :timeout}`. Deadline is monotonic.

  A `cancelled` command is terminal too (expert review 2026-10-12 #34): it returns
  `{:error, {:command_failed, "cancelled: " <> detail}}` at once instead of polling to a timeout.
  The callers match only `{:command_failed, _}` and `:timeout`, so the failure shape is kept.
  """
  @spec await(integer(), keyword()) ::
          {:ok, Command.t()} | {:error, {:command_failed, String.t() | nil}} | {:error, :timeout}
  def await(id, opts \\ []) do
    timeout_ms = Keyword.get(opts, :timeout_ms, 30_000)
    poll_ms = Keyword.get(opts, :poll_ms, 200)
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_await(id, poll_ms, deadline)
  end

  defp do_await(id, poll_ms, deadline) do
    case get(id) do
      %Command{status: "done"} = c ->
        {:ok, c}

      %Command{status: "failed", detail: detail} ->
        {:error, {:command_failed, detail}}

      %Command{status: "cancelled", detail: detail} ->
        {:error, {:command_failed, "cancelled: #{detail}"}}

      _pending_or_missing ->
        if System.monotonic_time(:millisecond) >= deadline do
          {:error, :timeout}
        else
          Process.sleep(poll_ms)
          do_await(id, poll_ms, deadline)
        end
    end
  end
end
