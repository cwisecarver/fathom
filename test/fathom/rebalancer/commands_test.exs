defmodule Fathom.Rebalancer.CommandsTest do
  @moduledoc "The cross-node handoff command channel API."
  use Fathom.DataCase, async: true

  alias Fathom.Rebalancer.{Command, Commands}

  # Backdate a command's timestamps so it looks older than a retention/stale window.
  defp age(id, ms) do
    at = DateTime.add(DateTime.utc_now(), -ms, :millisecond)

    Repo.update_all(from(c in Command, where: c.id == ^id),
      set: [inserted_at: at, updated_at: at]
    )
  end

  test "issue / pending_for / complete lifecycle" do
    {:ok, cmd} = Commands.issue("hot_1", "fathom2", "drain")
    assert cmd.status == "pending"

    assert Enum.any?(Commands.pending_for("fathom2"), &(&1.id == cmd.id))
    assert Commands.pending_for("fathom1") == [], "only the addressed node sees it"

    {:ok, done} = Commands.complete(cmd, "done", "drained")
    assert done.status == "done"
    assert Commands.pending_for("fathom2") == [], "completed commands drop out of the queue"
  end

  # Expert review 2026-12-01 #16. `detail` is a varchar(255) and callers interpolate `inspect(reason)`,
  # which runs past it; the over-long value raised Postgres' string_data_right_truncation out of
  # `complete/3`, so a FINISHED command stayed `pending` and its waiter read "unresponsive node".
  test "an over-long detail is clipped and the terminal status still lands" do
    long = String.duplicate("é", 600)

    {:ok, a} = Commands.issue("clip_a", "fathom2", "drain")
    assert {:ok, failed} = Commands.complete(a, "failed", "drain failed (#{long})")
    assert failed.status == "failed"
    assert String.length(failed.detail) == 255
    assert String.starts_with?(failed.detail, "drain failed (")

    {:ok, b} = Commands.issue("clip_b", "fathom2", "drain")
    assert 1 = Commands.cancel_if_pending(b.id, "migrator gave up: #{long}")
    assert %{status: "cancelled", detail: detail} = Commands.get(b.id)
    assert String.length(detail) == 255

    assert {:error, {:command_failed, _}} = Commands.await(a.id, timeout_ms: 200)
  end

  test "await returns on a terminal status and times out otherwise" do
    {:ok, ok} = Commands.issue("s", "n", "drain")
    {:ok, _} = Commands.complete(ok, "done", "drained")
    assert {:ok, %{status: "done"}} = Commands.await(ok.id, timeout_ms: 100)

    {:ok, bad} = Commands.issue("s", "n", "drain")
    {:ok, _} = Commands.complete(bad, "failed", "busy")
    assert {:error, {:command_failed, "busy"}} = Commands.await(bad.id, timeout_ms: 100)

    {:ok, pending} = Commands.issue("s", "n", "drain")
    assert {:error, :timeout} = Commands.await(pending.id, timeout_ms: 60, poll_ms: 20)
  end

  # Expert review 2026-10-12 #34. A cancelled command is terminal, but await/2 had no clause for it,
  # so it polled a command that would never move until the deadline and reported :timeout.
  test "await returns at once for a cancelled command, not a timeout (#34)" do
    {:ok, cmd} = Commands.issue("s", "n", "drain")
    assert 1 = Commands.cancel_if_pending(cmd.id, "handoff reverted")

    assert {:error, {:command_failed, "cancelled: handoff reverted"}} =
             Commands.await(cmd.id, timeout_ms: 1_000, poll_ms: 20)
  end

  # Expert review 2026-10-12 #34. complete/3 wrote unconditionally, so a late completion overwrote a
  # terminal status: a cancelled drain could be relabelled done, and a done one could be failed.
  test "complete never overwrites a terminal status (#34)" do
    {:ok, cmd} = Commands.issue("s", "n", "drain")
    {:ok, _} = Commands.complete(cmd, "cancelled", "handoff reverted")

    assert {:error, :already_terminal} = Commands.complete(cmd, "done", "drained")
    assert %{status: "cancelled", detail: "handoff reverted"} = Commands.get(cmd.id)
  end

  test "rejects an unknown command type" do
    assert {:error, changeset} = Commands.issue("s", "n", "explode")
    assert "is invalid" in errors_on(changeset).command
  end

  test "rejects an invalid shard_id at the command boundary (#6)" do
    # The isolation gate: a command's shard_id is handed straight to Shards.drain (a file path)
    # by the poller — a path-traversal or nginx-injection id must never be persisted for a node
    # to execute.
    for bad <- ["../etc/passwd", "acme.evil", "a/b", "has space", String.duplicate("x", 65)] do
      assert {:error, changeset} = Commands.issue(bad, "n", "drain")
      assert "is not a valid shard id" in errors_on(changeset).shard_id
    end

    # A valid id still issues.
    assert {:ok, _} = Commands.issue("acme_1", "n", "drain")
  end

  test "cancel_pending_drains cancels only PENDING drains for the shard (#7)" do
    # `drain` is the only command type since the `warm` command was removed 2026-09-14, so this now
    # proves the two dimensions that still vary: PENDING vs terminal, and this shard vs another.
    {:ok, d1} = Commands.issue("s", "src", "drain")
    {:ok, d2} = Commands.issue("s", "src", "drain")
    {:ok, done} = Commands.issue("s", "src", "drain")
    {:ok, _} = Commands.complete(done, "done", "drained")
    {:ok, other} = Commands.issue("other", "src", "drain")

    assert Commands.cancel_pending_drains("s") == 2, "both pending drains for s cancelled"

    assert Commands.get(d1.id).status == "cancelled"
    assert Commands.get(d2.id).status == "cancelled"
    # An already-terminal drain and another shard's drain are untouched.
    assert Commands.get(done.id).status == "done"
    assert Commands.get(other.id).status == "pending"

    # Idempotent: nothing left pending.
    assert Commands.cancel_pending_drains("s") == 0
  end

  test "prune_terminal deletes old terminal commands, keeps recent + pending (#12)" do
    {:ok, old_done} = Commands.issue("s", "n", "drain")
    {:ok, _} = Commands.complete(old_done, "done", "drained")
    {:ok, recent_done} = Commands.issue("s2", "n", "drain")
    {:ok, _} = Commands.complete(recent_done, "done", "drained")
    {:ok, pending} = Commands.issue("s3", "n", "drain")

    # old_done completed 2h ago; retention 1h.
    age(old_done.id, 7_200_000)

    assert Commands.prune_terminal(3_600_000) == 1
    assert Commands.get(old_done.id) == nil
    assert Commands.get(recent_done.id) != nil, "recent terminal kept"
    assert Commands.get(pending.id) != nil, "pending untouched by terminal prune"
  end

  test "expire_stale_pending fails old pending, keeps recent pending + terminal (#12)" do
    {:ok, old_pending} = Commands.issue("s", "n", "drain")
    {:ok, recent_pending} = Commands.issue("s2", "n", "drain")
    {:ok, done} = Commands.issue("s3", "n", "drain")
    {:ok, _} = Commands.complete(done, "done", "drained")

    # old_pending issued ~16min ago; stale window 15min.
    age(old_pending.id, 1_000_000)

    assert Commands.expire_stale_pending(900_000) == 1
    expired = Commands.get(old_pending.id)
    assert expired.status == "failed"
    assert expired.detail =~ "expired"
    assert Commands.get(recent_pending.id).status == "pending", "recent pending kept"
    assert Commands.get(done.id).status == "done", "terminal untouched"
  end
end
