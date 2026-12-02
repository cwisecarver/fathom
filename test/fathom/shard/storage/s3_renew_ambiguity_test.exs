defmodule Fathom.Shard.Storage.S3RenewAmbiguityTest do
  # Expert review 2026-12-01 #4. A renew that 412s (the lock moved under our cached etag) recovers by
  # RE-READING the lock: still ours means our own other writer rotated it (retry fenced on the fresh
  # etag), anything else means we were superseded. Three steps of that recovery used to fold "the
  # store failed to answer" into "someone else holds it":
  #
  #   * `do_put_lock/3`'s 412 re-read: `_ -> {:error, :precondition_failed}` for ANY failed GET;
  #   * `renew_after_own_write/3`: a failed `read_own_lock` and ANY error on its retry PUT -> :superseded.
  #
  # `:superseded` stops the coordinator (`lease_lost`) and `quarantine_fenced!`s its dirty copy while
  # the lock still names this node: acked, unflushed writes leave the serving path and a false
  # split-brain alarm fires, on an ordinary S3 brownout (2026-11-24 #1/648a354b fixed the RELEASE
  # paths only). Legacy mode makes the 412 routine (the renew timer racing the flush fence's renew),
  # so there one more fault is all it takes; heartbeat mode reaches it through a lapse revalidation.
  #
  # A failed read is "unknown", which every caller already handles as transient: the coordinator
  # keeps its lease until its validity actually runs out. The controls pin that a GENUINE loss still
  # reads as :superseded.
  use ExUnit.Case, async: false

  alias Fathom.Shard.Storage
  alias Fathom.Shard.Storage.S3
  alias Fathom.Test.Env
  alias Fathom.Test.S3EtagStore

  @shard "shard_renewamb"
  @lock_key "shard_renewamb.lock"
  @owner "owner@node#inc1"

  setup do
    store =
      start_supervised!(
        {Agent,
         fn ->
           S3EtagStore.initial(%{
             "shard_renewamb.db" => "bytes",
             @lock_key => lock_body(@owner)
           })
         end}
      )

    counts = start_supervised!({Agent, fn -> %{get: 0, put: 0} end}, id: :counts)

    %{store: store, counts: counts}
  end

  defp lock_body(owner) do
    Storage.encode_lease(%{
      owner: owner,
      epoch: 1,
      claim: 7,
      expires_at_ms: Storage.now_ms() + 60_000
    })
  end

  # Serves from the etag store, except that lock GETs numbered >= `fail_get_from` and lock PUTs
  # numbered >= `fail_put_from` answer 503 (a store brownout: nothing applied).
  defp arm(store, counts, opts) do
    fail_get_from = Keyword.get(opts, :fail_get_from, :infinity)
    fail_put_from = Keyword.get(opts, :fail_put_from, :infinity)

    Env.put!(S3,
      bucket: "b",
      region: "us-east-1",
      access_key_id: "k",
      secret_access_key: "s",
      endpoint: "https://s3.example",
      path_style: true,
      req_plug: fn conn ->
        on_lock? = String.ends_with?(conn.request_path, @lock_key)

        kind =
          cond do
            on_lock? and conn.method == "GET" -> :get
            on_lock? and conn.method == "PUT" -> :put
            true -> nil
          end

        n =
          if kind, do: Agent.get_and_update(counts, &{&1[kind] + 1, %{&1 | kind => &1[kind] + 1}})

        failing? =
          (kind == :get and n >= fail_get_from) or (kind == :put and n >= fail_put_from)

        if failing?,
          do: Plug.Conn.send_resp(conn, 503, "brownout"),
          else: S3EtagStore.serve(conn, store)
      end
    )
  end

  # A lease whose cached etag is stale, but whose {owner, epoch, claim} is exactly the stored lock's:
  # the legacy self-race (our own other writer rotated the lock).
  defp stale_own_lease,
    do: %{owner: @owner, epoch: 1, claim: 7, expires_at_ms: 1, lock_etag: "stale"}

  test "control: the self-race still renews when the store is healthy", %{
    store: store,
    counts: counts
  } do
    arm(store, counts, [])
    assert {:ok, _} = S3.renew_lease(@shard, stale_own_lease(), 30_000)
  end

  test "a failed 412 re-read is not 'superseded'", %{store: store, counts: counts} do
    # The first lock GET is the 412's own re-read.
    arm(store, counts, fail_get_from: 1)

    result = S3.renew_lease(@shard, stale_own_lease(), 30_000)

    refute result == {:error, :superseded},
           "a store that failed to answer the re-read was read as 'another node holds the lock'"

    assert {:error, _} = result
    assert Agent.get(counts, & &1.get) >= 1, "the re-read never happened: the fixture is off"
  end

  test "a failed read_own_lock after a successful re-read is not 'superseded'", %{
    store: store,
    counts: counts
  } do
    # GET #1 (the 412 re-read) answers; GET #2 (`read_own_lock`) and later ones fail.
    arm(store, counts, fail_get_from: 2)

    result = S3.renew_lease(@shard, stale_own_lease(), 30_000)

    refute result == {:error, :superseded}
    assert {:error, _} = result
    assert Agent.get(counts, & &1.get) >= 2
  end

  test "a failed retry PUT is not 'superseded'", %{store: store, counts: counts} do
    # PUT #1 412s on the stale etag (the store's own verdict); PUT #2, the fenced retry, browns out.
    arm(store, counts, fail_put_from: 2)

    result = S3.renew_lease(@shard, stale_own_lease(), 30_000)

    refute result == {:error, :superseded}
    assert {:error, _} = result
    assert Agent.get(counts, & &1.put) == 2, "the retry PUT never ran: the fixture is off"
  end

  test "control: a lock that really moved to another node is still superseded", %{
    store: store,
    counts: counts
  } do
    arm(store, counts, [])
    Agent.update(store, &put_in(&1.objects[@lock_key].body, lock_body("thief@node2#inc9")))

    assert {:error, :superseded} = S3.renew_lease(@shard, stale_own_lease(), 30_000)
  end

  test "control: a deleted lock is still superseded", %{store: store, counts: counts} do
    arm(store, counts, [])
    Agent.update(store, &update_in(&1.objects, fn objects -> Map.delete(objects, @lock_key) end))

    assert {:error, :superseded} = S3.renew_lease(@shard, stale_own_lease(), 30_000)
  end
end
