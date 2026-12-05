defmodule Fathom.HranaAuthFloorLiftTest do
  @moduledoc """
  Expert review 2026-12-04 #1 and #6.

  #1: `revoke/1` and `rotate/2` cached the directory's bumped version with a plain overwrite. When the
  directory sat BELOW the durable storage floor F (a Postgres PITR, a reused id re-created low), the
  bump landed at `dir + 1 <= F`, which revokes nothing (tokens at F still verify), and the overwrite
  LOWERED this node's cached floor from F, so tokens a previous revoke had already killed verified
  again until a restart. The bump now lifts to `F + 1` and the cache write is monotonic.

  #6: the bulk revoke sweep selects ids with no directory row (2026-12-01 #12); `revoke/1` INSERTS a
  row, so a deleted id the reuse recipe freed got a phantom `active` row and the re-provision failed
  `:already_exists`. A freed id with a storage floor is skipped.
  """
  use Fathom.DataCase, async: false
  use Oban.Testing, repo: Fathom.Repo

  import Ecto.Query

  alias Fathom.Directory
  alias Fathom.HranaAuth
  alias Fathom.HranaAuth.Revocations
  alias Fathom.Shard.Storage
  alias Fathom.Test.Env

  defp uniq(n), do: "floorlift#{n}#{System.unique_integer([:positive])}"

  # A directory row at version 1 whose storage floor is 5: the post-PITR / reused-id state.
  defp below_floor(id) do
    {:ok, _} = Directory.resolve(id)
    :ok = Storage.put_token_floor(id, 5)
    assert {:ok, %{token_version: 1}} = Directory.get(id)
  end

  test "a revoke below the storage floor lifts above it and kills the tokens at the floor" do
    id = uniq("rev")
    below_floor(id)

    assert {:ok, version} = HranaAuth.revoke(id)
    assert version == 6, "revoke landed at #{version}: a token at the floor (5) still verifies"
    assert {:ok, %{token_version: 6}} = Directory.get(id)
    refute HranaAuth.version_current?(id, 5)
    assert HranaAuth.version_current?(id, 6)
  end

  test "a revoke never lowers a floor this node already cached" do
    id = uniq("mono")
    below_floor(id)

    # Warm the cache past what the bump will produce (the node already saw F = 9).
    Revocations.put(id, 9, nil)
    assert Revocations.floor(id) == 9

    assert {:ok, _} = HranaAuth.revoke(id)

    refute HranaAuth.version_current?(id, 8),
           "the revoke lowered the node's cached floor: a token below it verifies again"
  end

  test "a rotate below the storage floor mints a token that is live, not dead on arrival" do
    id = uniq("rot")
    below_floor(id)

    Env.put!(:hrana_auth, :required)
    assert {:ok, token} = HranaAuth.rotate(id)
    assert {:ok, %{token_version: 6}} = Directory.get(id)
    assert {:ok, _} = HranaAuth.authorize(id, token)
  end

  # Driven through the entry points that exist without the fix (`revoke_issued_before/2` and the Oban job),
  # so the failure on the unfixed code is the bug itself ("a row was created"), not a missing function.
  defp mint_then_free!(id) do
    {:ok, _} = Directory.resolve(id)
    {:ok, _token} = HranaAuth.token_for(id)
    Fathom.Repo.delete_all(from(s in Fathom.Directory.Shard, where: s.shard_id == ^id))
    assert :error = Directory.get(id)
  end

  defp future_cutoff, do: DateTime.add(DateTime.utc_now(), 60, :second)

  test "the sync sweep skips a freed id (no row, a storage floor) and does not create its row" do
    id = uniq("freed")
    mint_then_free!(id)
    :ok = Storage.put_token_floor(id, 5)

    assert {:ok, _} = HranaAuth.revoke_issued_before(future_cutoff(), async: false)
    assert :error = Directory.get(id), "the sweep created a phantom directory row for a freed id"
  end

  test "the RevokeJob skips a freed id too" do
    id = uniq("freedjob")
    mint_then_free!(id)
    :ok = Storage.put_token_floor(id, 5)

    assert {:cancel, :freed_id} = perform_job(Fathom.HranaAuth.RevokeJob, %{"shard_id" => id})
    assert :error = Directory.get(id), "the job created a phantom directory row for a freed id"
  end

  test "control: the sweep still revokes an id with no row and no storage floor" do
    id = uniq("nofloor")
    mint_then_free!(id)

    assert {:ok, _} = HranaAuth.revoke_issued_before(future_cutoff(), async: false)
    assert {:ok, %{token_version: 2}} = Directory.get(id)
  end
end
