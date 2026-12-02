defmodule Fathom.TenantsProvisionRaceTest do
  @moduledoc """
  Expert review 2026-12-01 #2: two concurrent `Tenants.provision/2` calls for ONE id must not both
  succeed.

  `provision/2` checked "is it taken" with a read (`Directory.get`) and then registered the row with
  `Directory.resolve/1`, an UPSERT that returns `{:ok, row}` whether or not this call created the row.
  Two callers that both passed the read each registered, each saw an active row, and each got a
  token for the same tenant database; the documented `{:error, :already_exists}` (the API's 409) came
  back only when the first insert had already committed before the second read. Probed at HEAD
  80b03e30 with 200 concurrent pairs: 198 pairs both succeeded (182 with identical tokens), 2 got
  `:already_exists`. The loser's fork-failure rollback also deleted the winner's row.

  The race window is two Postgres round trips wide, so the test races several callers per id over
  many ids rather than relying on one lucky interleaving; the unfixed code fails it on the first
  few ids.
  """
  use Fathom.DataCase, async: false

  alias Fathom.{Directory, Shards, Tenants}
  alias Fathom.Shard.Storage
  alias Fathom.Tenants.Tombstones

  @callers 6
  @ids 25

  test "exactly one of several concurrent provisions of one id succeeds" do
    prefix = "provrace#{System.unique_integer([:positive])}x"
    ids = for n <- 1..@ids, do: "#{prefix}#{n}"

    on_exit(fn ->
      for id <- ids do
        :ets.delete(Tombstones, id)
        Shards.drain(id, 2_000)
        Storage.purge_shard(id)

        for path <- Path.wildcard(Path.join([Fathom.Shard.data_dir(), "#{id}*"])),
            do: File.rm(path)
      end
    end)

    results =
      for id <- ids do
        parent = self()

        tasks =
          for _ <- 1..@callers do
            Task.async(fn ->
              send(parent, {:ready, self()})

              receive do
                :go -> Tenants.provision(id)
              end
            end)
          end

        for _ <- tasks, do: assert_receive({:ready, _}, 5_000)
        for task <- tasks, do: send(task.pid, :go)
        {id, Task.await_many(tasks, 30_000)}
      end

    for {id, outcomes} <- results do
      winners = Enum.filter(outcomes, &match?({:ok, _}, &1))
      losers = outcomes -- winners

      assert length(winners) == 1,
             "#{length(winners)} of #{@callers} concurrent provisions of #{id} succeeded (each holds a token for one database): #{inspect(outcomes, limit: 8)}"

      assert Enum.all?(losers, &(&1 == {:error, :already_exists})),
             "a losing provision of #{id} must be refused with :already_exists, got #{inspect(losers)}"

      assert {:ok, %{status: "active"}} = Directory.get(id)
    end
  end

  test "register_new/1 refuses a row that is already a tombstone with :tombstoned" do
    id = "provrace#{System.unique_integer([:positive])}t"
    {:ok, _} = Directory.resolve(id)
    {:ok, :scheduled} = Tenants.delete(id)
    on_exit(fn -> :ets.delete(Tombstones, id) end)

    assert {:error, :tombstoned} = Directory.register_new(id)
  end
end
