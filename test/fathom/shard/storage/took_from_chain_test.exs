defmodule Fathom.Shard.Storage.TookFromChainTest do
  @moduledoc """
  Expert audit 2026-12-01 #6 (decided DO LATER by the Fable review of the parked items): the recovery
  floor must exclude EVERY owner an unclean takeover chain replaced, not only the last one.

  The sequence: A holds the lock and acked writes. B steals it and dies after the steal-touch (an
  unclean takeover: B never released, never flushed). C steals B's lock. A's "I hold nothing" says
  nothing about the tail A wrote (A was never its own follower), but `Storage.floor_owner/1` names only
  the owner a lease was stolen FROM, so under C it excluded B and COUNTED A. `prev_owner` also lives
  only in the coordinator's memory and the steal's own body: any later rewrite (a legacy renew, a lapse
  revalidation, a same-owner reclaim) drops it, so even "B's lock names A" is false by the time C looks.

  The fix persists `took_from` (the last two owners a lock replaced) in the lock body, carries it
  through renew, reclaim, rollback and release, and `Storage.floor_owners/1` hands the whole set to
  `Recovery`. Tested against BOTH backends (the S3 one through `S3EtagStore`, because a gap between
  the double and the real contract silently exempts every bug in that contract), plus the pure
  encode/decode/bound rules and the floor arithmetic.

  Not async: global storage env.
  """
  use ExUnit.Case, async: false

  alias Fathom.Shard.Replication.Recovery
  alias Fathom.Shard.Storage
  alias Fathom.Shard.Storage.{Local, S3}
  alias Fathom.Test.Env
  alias Fathom.Test.S3EtagStore

  @moduletag :capture_log

  @a "nodeA#1"
  @b "nodeB#1"
  @c "nodeC#1"

  setup do
    # The chain exists for the replication recovery floor; with replication OFF the lock body is left
    # byte-identical (`TakeoverLineageClaimTest`), which the last test here pins.
    Env.put!(:replication_enabled, true)
    :ok
  end

  describe "the pure rules" do
    test "encode/decode round-trips took_from, bounded to two, and an old body decodes without it" do
      lease = %{owner: @c, epoch: 3, expires_at_ms: 10, took_from: ["x#1", "y#1", "z#1"]}
      assert {:ok, decoded} = Storage.decode_lease(Storage.encode_lease(lease))
      assert decoded.took_from == ["x#1", "y#1"], "the list is bounded at the boundary"

      old = Jason.encode!(%{"owner" => @c, "epoch" => 3, "expires_at_ms" => 10})
      assert {:ok, decoded} = Storage.decode_lease(old)
      refute Map.has_key?(decoded, :took_from)

      # An empty or garbage list is not a list of owners; a lock without any stays byte-identical.
      assert Storage.encode_lease(%{owner: @c, epoch: 3, expires_at_ms: 10, took_from: []}) ==
               Storage.encode_lease(%{owner: @c, epoch: 3, expires_at_ms: 10})

      junk =
        Jason.encode!(%{
          "owner" => @c,
          "epoch" => 3,
          "expires_at_ms" => 10,
          "took_from" => [1, nil]
        })

      assert {:ok, decoded} = Storage.decode_lease(junk)
      refute Map.has_key?(decoded, :took_from)
    end

    test "stolen_took_from names the owner stolen from (or a marker's holder), then what it remembered" do
      assert Storage.stolen_took_from(@b, %{}) == [@b]
      assert Storage.stolen_took_from(@b, %{took_from: [@a]}) == [@b, @a]
      assert Storage.stolen_took_from(@b, %{took_from: [@a, "z#1"]}) == [@b, @a], "bounded"
      assert Storage.stolen_took_from(@b, %{took_from: [@b, @a]}) == [@b, @a], "de-duplicated"

      marker = %{released_by: @a, took_from: [@a]}
      assert Storage.stolen_took_from(Storage.released_owner(), marker) == [@a]
      assert Storage.stolen_took_from(Storage.released_owner(), %{}) == []
    end

    test "with replication OFF nothing is remembered, so lock bodies are unchanged" do
      Env.put!(:replication_enabled, false)
      assert Storage.stolen_took_from(@b, %{took_from: [@a]}) == []
    end

    test "floor_owners is floor_owner plus the remembered owners, de-duplicated" do
      assert Storage.floor_owners(%{}) == []
      assert Storage.floor_owners(%{prev_owner: @b}) == [@b]
      assert Storage.floor_owners(%{prev_owner: @b, took_from: [@b, @a]}) == [@b, @a]
      assert Storage.floor_owners(%{took_from: [@a]}) == [@a]

      marker_steal = %{prev_owner: Storage.released_owner(), released_by: @b, took_from: [@b, @a]}
      assert Storage.floor_owners(marker_steal) == [@b, @a]
    end

    test "Recovery.answered excludes every owner in the list" do
      local = %{lineage: 1, wal_ordinal: 5, next_offset: 10}

      answers = [
        {{"nodeA", "h", 1}, {:answered, nil}},
        {{"nodeB", "h", 1}, {:answered, nil}},
        {{"nodeD", "h", 1}, {:answered, %{lineage: 1, wal_ordinal: 5, next_offset: 10}}}
      ]

      opts = [self_node: "nodeC"]

      assert Recovery.answered(answers, local, [{:previous_owner, @b} | opts]) == 3,
             "precondition: excluding only B counts A's empty answer, the defect"

      assert Recovery.answered(answers, local, [{:previous_owner, [@b, @a]} | opts]) == 2
      assert Recovery.answered(answers, local, [{:previous_owner, []} | opts]) == 4
    end
  end

  describe "Local: A -> B (unclean, renewed) -> C" do
    setup do
      shard = "tookfrom_#{System.unique_integer([:positive])}"
      on_exit(fn -> Local.purge_shard(shard) end)
      File.mkdir_p!(Local.dir())

      File.write!(
        Path.join(Local.dir(), shard <> ".lock"),
        Jason.encode!(%{"owner" => @a, "epoch" => 3, "expires_at_ms" => 0, "claim" => 4})
      )

      %{shard: shard}
    end

    defp expire_local(shard) do
      path = Path.join(Local.dir(), shard <> ".lock")
      body = path |> File.read!() |> Jason.decode!() |> Map.put("expires_at_ms", 0)
      File.write!(path, Jason.encode!(body))
    end

    test "the floor under C still excludes A after B renewed and died", %{shard: shard} do
      assert {:ok, b} = Local.acquire_lease(shard, @b, 30_000)
      assert b.prev_owner == @a and b.took_from == [@a]

      # A legacy renew / lapse revalidation rewrites the body: `prev_owner` is gone from it.
      assert {:ok, _renewed} = Local.renew_lease(shard, b, 30_000)
      body = File.read!(Path.join(Local.dir(), shard <> ".lock")) |> Jason.decode!()
      refute Map.has_key?(body, "prev_owner"), "fixture: the renew must have dropped prev_owner"
      assert body["took_from"] == [@a], "the renew dropped the owners the lock replaced"

      expire_local(shard)

      assert {:ok, c} = Local.acquire_lease(shard, @c, 30_000)
      assert Storage.floor_owner(c) == @b
      assert Storage.floor_owners(c) == [@b, @a]
    end

    # CHANGED by the 2026-12-04 review #3 (it used to pin that EVERY release keeps the chain, which is the
    # defect: a holder that served finished its own recovery over the owners it replaced, so carrying them
    # on cost every later opener answers, and with two excluded the rig's floor of 3 had no spare). A
    # clean holder that wrote nothing still passes the chain on, which is what protects
    # A -> B (dies) -> C (refuses under quorum, releases clean) -> D.
    test "a CLEAN release keeps the chain; an ordinary or dirty release does not",
         %{shard: shard} do
      assert {:ok, b} = Local.acquire_lease(shard, @b, 30_000)

      assert :ok =
               Local.release_lease_keeping_claim(shard, Storage.with_clean_touch(b), b[:claim])

      assert {:ok, c} = Local.acquire_lease(shard, @c, 30_000)
      assert c.prev_owner == Storage.released_owner()
      assert Storage.floor_owner(c) == @a, "a clean marker names the holder it took from"
      assert Storage.floor_owners(c) == [@a], "the chain must survive a clean visitor"
    end

    test "an ordinary release (B served) does not extend the chain", %{shard: shard} do
      assert {:ok, b} = Local.acquire_lease(shard, @b, 30_000)
      assert :ok = Local.release_lease_keeping_claim(shard, b, b[:claim])

      assert {:ok, c} = Local.acquire_lease(shard, @c, 30_000)
      assert Storage.floor_owner(c) == @b

      assert Storage.floor_owners(c) == [@b],
             "B's served open already covered A; the chain stopped"
    end

    test "a dirty release does not extend the chain either", %{shard: shard} do
      assert {:ok, b} = Local.acquire_lease(shard, @b, 30_000)
      dirty = Storage.with_dirty_release(b)
      assert :ok = Local.release_lease_keeping_claim(shard, dirty, b[:claim])

      assert {:ok, c} = Local.acquire_lease(shard, @c, 30_000)
      assert Storage.floor_owners(c) == [@b]
    end

    test "a same-owner reclaim keeps the chain in the body", %{shard: shard} do
      assert {:ok, _b} = Local.acquire_lease(shard, @b, 30_000)
      expire_local(shard)

      assert {:ok, reclaimed} = Local.acquire_lease(shard, @b, 30_000)
      assert reclaimed.epoch == 4, "fixture: a reclaim keeps the epoch"
      assert reclaimed.took_from == [@a]

      body = File.read!(Path.join(Local.dir(), shard <> ".lock")) |> Jason.decode!()
      assert body["took_from"] == [@a], "the reclaim rewrote the body without the chain"
    end
  end

  describe "S3: A -> B (unclean, renewed) -> C" do
    @shard "shard_tookfrom"
    @lock_key "shard_tookfrom.lock"
    @data_key "shard_tookfrom.db"

    setup do
      long_dead = Storage.now_ms() - Storage.steal_margin_ms() - 60_000
      lock = Storage.encode_lease(%{owner: @a, epoch: 5, expires_at_ms: long_dead})

      store =
        start_supervised!(
          {Agent, fn -> S3EtagStore.initial(%{@data_key => "bytes", @lock_key => lock}) end}
        )

      Env.put!(:fathom, S3,
        bucket: "b",
        region: "us-east-1",
        access_key_id: "k",
        secret_access_key: "s",
        endpoint: "https://s3.example",
        path_style: true,
        req_plug: fn conn -> S3EtagStore.serve(conn, store) end
      )

      assert S3.lease_holder(@shard) == :free, "the dead owner must be stealable"
      %{store: store, long_dead: long_dead}
    end

    defp lock_body(store), do: store |> S3EtagStore.body_of(@lock_key) |> Jason.decode!()

    defp expire_s3(store, long_dead) do
      {:ok, lock} = store |> S3EtagStore.body_of(@lock_key) |> Storage.decode_lease()

      S3EtagStore.set_body(
        store,
        @lock_key,
        Storage.encode_lease(%{lock | expires_at_ms: long_dead})
      )
    end

    test "the floor under C still excludes A after B renewed and died", %{
      store: store,
      long_dead: long_dead
    } do
      assert {:ok, b} = S3.acquire_lease(@shard, @b, 30_000)
      assert b.prev_owner == @a and b.took_from == [@a]
      assert lock_body(store)["took_from"] == [@a], "the steal's own body carries the chain"

      assert {:ok, renewed} = S3.renew_lease(@shard, b, 30_000)

      refute Map.has_key?(lock_body(store), "prev_owner"),
             "fixture: the renew must drop prev_owner"

      assert lock_body(store)["took_from"] == [@a],
             "the renew dropped the owners the lock replaced"

      assert renewed.took_from == [@a]

      expire_s3(store, long_dead)

      assert {:ok, c} = S3.acquire_lease(@shard, @c, 30_000)
      assert Storage.floor_owner(c) == @b
      assert Storage.floor_owners(c) == [@b, @a]
    end

    test "a CLEAN release keeps the chain through the marker; an ordinary one does not", %{
      store: store
    } do
      assert {:ok, b} = S3.acquire_lease(@shard, @b, 30_000)
      assert :ok = S3.release_lease_keeping_claim(@shard, Storage.with_clean_touch(b), b[:claim])

      clean = lock_body(store)
      assert clean["owner"] == Storage.released_owner()
      assert clean["released_by"] == @a, "a clean marker names the holder B took from"
      assert clean["took_from"] == [@a]

      assert {:ok, c} = S3.acquire_lease(@shard, @c, 30_000)
      assert Storage.floor_owners(c) == [@a]
    end

    test "an ordinary release (B served) leaves no chain in the marker", %{store: store} do
      assert {:ok, b} = S3.acquire_lease(@shard, @b, 30_000)
      assert :ok = S3.release_lease_keeping_claim(@shard, b, b[:claim])

      marker = lock_body(store)
      assert marker["released_by"] == @b
      refute Map.has_key?(marker, "took_from"), "B served: the chain stops at its release"

      assert {:ok, c} = S3.acquire_lease(@shard, @c, 30_000)
      assert Storage.floor_owners(c) == [@b]
    end
  end
end
