defmodule Fathom.Admin.FlushWatermark do
  @moduledoc """
  Node-local publication of each open shard's flush watermark, so an observer (the admin
  dashboard's `Fathom.Admin.MetricsCollector`, or a periodic RPO gauge) can compute
  per-shard dirtiness and the live **RPO** (recovery-point) age *without* a `GenServer` call
  into every coordinator.

  ## Why publish the watermark, not a `dirty_since`

  The `Fathom.Shard` coordinator can't observe a write — writes bump `Fathom.Shard.WriteCounter`
  lock-free from the Hrana stream process. Dirtiness is a watermark comparison the coordinator
  evaluates on flush ticks (`Shard.unflushed?/1`): `counter_gen != WriteCounter.generation() or
  WriteCounter.count(id) > flushed_through`. Stamping a `dirty_since` and deleting it on flush
  would (1) race a write landing *during* the snapshot/upload (which bumps the counter past the
  flushed watermark, so the shard is still dirty) and (2) miss the `WriteCounter`-table-reset
  case. So the coordinator instead publishes its watermark here — at open and after every
  successful flush — and readers derive dirtiness with the *same* expression `unflushed?/1` uses,
  race-free, for free.

  ## Row + reader math

  Row: `{shard_id, flushed_through, counter_gen, flushed_at_mono_ms}`. A reader computes:

    * `dirty? = counter_gen != WriteCounter.generation() or WriteCounter.count(id) > flushed_through`
    * `rpo_age_ms = now_mono_ms - flushed_at_mono_ms` — an **upper bound** on the oldest unflushed
      write's age (any unflushed write happened after the last successful flush). A write landing
      during a flush resets `flushed_at` on that flush's success, so its residual age is
      under-estimated by at most one flush interval — the same window the durability design already
      accepts as its loss bound.

  Like `Fathom.ShardLoad` / `Fathom.Shard.WriteCounter`: a public ETS table with an
  always-supervised owner (so reads never crash), writes gated by `Fathom.Admin.enabled?/0`
  (the coordinator pays nothing when the dashboard/metrics layer is off) and a no-op before the
  table is up (rescue). `forget/1` on coordinator terminate keeps a stopped shard from leaking a row.
  """
  use GenServer

  @table __MODULE__
  # Tiny side table holding the last RPO walk result, shared by the 10 s poller
  # (`Measurements.durability/0`) and `MetricsCollector` (expert review 2026-10-17 #16).
  @rpo_cache Module.concat(__MODULE__, RpoCache)

  @doc false
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc """
  Publishes `shard_id`'s flush watermark (called at open and after each successful flush).
  A no-op when the metrics layer is disabled or before the table is up.
  """
  @spec record(String.t(), non_neg_integer(), integer()) :: :ok
  def record(shard_id, flushed_through, counter_gen) do
    if Fathom.Admin.enabled?() do
      :ets.insert(
        @table,
        {shard_id, flushed_through, counter_gen, System.monotonic_time(:millisecond)}
      )
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc "Drops `shard_id`'s row — called from `Fathom.Shard.terminate` so stopped shards don't leak."
  @spec forget(String.t()) :: :ok
  def forget(shard_id) do
    :ets.delete(@table, shard_id)
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc "Every published watermark on this node (unordered)."
  @spec snapshot() :: [{String.t(), non_neg_integer(), integer(), integer()}]
  def snapshot do
    :ets.tab2list(@table)
  rescue
    ArgumentError -> []
  end

  @doc """
  How many watermark rows are published, without copying the table (expert review 2026-10-01
  perf review 2026-10-01 #33: the durability poller used `length(snapshot())`, a full `tab2list` of every open shard
  just to count it).
  """
  @spec size() :: non_neg_integer()
  def size do
    :ets.info(@table, :size)
  rescue
    ArgumentError -> 0
  end

  @doc """
  Folds over every published watermark without building the list `snapshot/0` returns. The
  pollers reduce over the whole table every tick, and at tens of thousands of open shards the list
  was a few MB of transient heap per tick for nothing.
  """
  @spec fold(acc, ({String.t(), non_neg_integer(), integer(), integer()}, acc -> acc)) :: acc
        when acc: term()
  def fold(acc, fun) do
    :ets.foldl(fun, acc, @table)
  rescue
    ArgumentError -> acc
  end

  @doc """
  The last cached RPO walk result `{dirty_shards, oldest_age_ms}`, or `nil` when none was cached
  within `ttl_ms`. See `Fathom.Admin.Measurements.rpo_snapshot/0`.

  The cache is deliberately NOT invalidated when the table changes size. It used to be (a `rows ==
  size()` check), but the table holds one row per OPEN shard, so on a node that opens and evicts shards
  (a dense node at capacity, its designed steady state) the check missed nearly every time and the
  O(open shards) walk it exists to share ran twice per 10 s anyway. A shard that opened or drained
  inside the TTL shifts the figure by at most one shard for at most `ttl_ms`, the same staleness the
  TTL already accepts for every write (2026-12-07 perf review #10).
  """
  @spec cached_rpo(non_neg_integer()) :: {non_neg_integer(), integer()} | nil
  def cached_rpo(ttl_ms) do
    case :ets.lookup(@rpo_cache, :rpo) do
      [{:rpo, at, value}] ->
        if System.monotonic_time(:millisecond) - at < ttl_ms, do: value

      [] ->
        nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc "Stores an RPO walk result for `cached_rpo/1`."
  @spec cache_rpo({non_neg_integer(), integer()}) :: :ok
  def cache_rpo(value) do
    :ets.insert(@rpo_cache, {:rpo, System.monotonic_time(:millisecond), value})
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc "Clears all rows (test/ops helper)."
  @spec reset() :: :ok
  def reset do
    :ets.delete_all_objects(@table)
    :ets.delete_all_objects(@rpo_cache)
    :ok
  rescue
    ArgumentError -> :ok
  end

  @impl true
  def init(_opts) do
    # Bumped before the table exists, so a restart is detectable even though the table itself
    # cannot survive it (see `republish_open_shards/0`).
    gen = :persistent_term.get({__MODULE__, :generation}, 0) + 1
    :persistent_term.put({__MODULE__, :generation}, gen)

    # Public so the coordinator writes its own row and the collector reads them all off the
    # coordinator mailbox; single-writer-per-key (each coordinator owns its shard's row).
    :ets.new(@table, [
      :set,
      :public,
      :named_table,
      write_concurrency: true,
      read_concurrency: true
    ])

    :ets.new(@rpo_cache, [:set, :public, :named_table, read_concurrency: true])

    if gen > 1, do: republish_open_shards()

    {:ok, %{}}
  end

  # A RESTART USED TO REPORT THE FLEET AS FULLY FLUSHED (expert review 2026-08-26 #17).
  #
  # This table is owned by this GenServer and has no `heir`, so a crash + supervisor restart makes
  # ETS destroy it and `init/1` create a fresh empty one. `Measurements.do_durability/0` REDUCES
  # over `snapshot/0`, so an absent row contributes nothing — it emitted `dirty_shards: 0,
  # oldest_age_ms: 0`, i.e. "everything is flushed". And coordinators re-published only at open and
  # after a SUCCESSFUL flush, so a shard whose flushes are failing — the exact condition the gauge
  # exists to surface — never re-published and stayed invisible indefinitely.
  #
  # `FathomUnflushedAgeHigh` and `FathomManyDirtyShards` read that gauge, so one owner restart
  # silenced both precisely while a persistent storage failure grew the RPO unbounded.
  #
  # Fixed by mirroring `Fathom.Shard.WriteCounter`, which already faced this and solved it the same
  # way: detect the restart via a persistent_term generation and tell every open coordinator to
  # re-assert its row. Chosen over an ETS `heir` deliberately — an heir needs a cooperating owner
  # process to hold the table and hand it back through `{:"ETS-TRANSFER", ...}`, which is real
  # machinery for a table whose contents can simply be re-published by their owners in
  # milliseconds. The sibling module's precedent also keeps the two readable together.
  defp republish_open_shards do
    require Logger

    Logger.warning(
      "FlushWatermark restarted with a fresh table; asking open coordinators to re-publish " <>
        "their watermarks (until they do, the RPO gauge under-reports)"
    )

    Fathom.ShardRegistry
    |> Registry.select([{{:_, :"$1", :_}, [], [:"$1"]}])
    |> Enum.each(&send(&1, :republish_flush_watermark))
  rescue
    # The registry itself is down (a whole-plane restart, not just this process) — the
    # coordinators are dead too and there is nobody to notify.
    ArgumentError -> :ok
  end
end
