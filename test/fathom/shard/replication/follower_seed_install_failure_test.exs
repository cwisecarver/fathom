defmodule Fathom.Shard.Replication.FollowerSeedInstallFailureTest do
  @moduledoc """
  Audit 2026-12-04 lead (the follow-up to 1b544b33, which added the seed install's directory fsync).

  If the directory fsync fails AFTER both renames, the `.db` and `-wal` on disk are the new seed while
  the resident row (and its sidecars) still describe the PREVIOUS replica. `derive/3` only reads the
  files on first use or after a sweep, so the stale row kept answering recovery position queries, and
  kept the replica rankable, for bytes it no longer held. The install now holds the replica TORN
  (unrankable, never counted, re-seeded by its next push) whenever it fails after the files changed.

  A failure before any file moved (the position invalidation) leaves files and row in agreement and
  stays a plain error; it is not reproduced here.
  """
  use ExUnit.Case, async: false

  alias Fathom.Shard.Replication.Follower
  alias Fathom.Shard.Replication.Protocol
  alias Fathom.Test.{CrashFS, Env}

  setup do
    id = "seedfail_#{System.unique_integer([:positive])}"
    name = :"seedfail_f_#{System.unique_integer([:positive])}"
    dir = Path.join(System.tmp_dir!(), to_string(name))
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf(dir) end)

    Env.put!(:replication_fsync, true)
    start_supervised!({Follower, name: name, port: 0, dir: dir}, id: name)
    %{id: id, name: name, dir: dir}
  end

  defp seed(name, id, lineage, ordinal) do
    begin = %Protocol.SeedBegin{
      shard_id: id,
      epoch: 1,
      wal_gen: 0,
      salt1: 77 + lineage,
      wal_offset: 0,
      db_size: 0,
      wal_size: 0,
      lineage: lineage
    }

    seeds = Follower.begin_seed(name, %{}, begin)
    seeds = Follower.stamp_seed_ordinal(seeds, id, ordinal)
    {result, _seeds} = Follower.finish_seed(name, seeds, id)
    result
  end

  test "a directory fsync that fails after the renames holds the replica torn, not as the old row",
       ctx do
    assert {:ok, 0} = seed(ctx.name, ctx.id, 3, 7)
    assert %{lineage: 3, wal_ordinal: 7, torn: false} = Follower.state_of(ctx.name, ctx.id)

    CrashFS.start!(ctx.dir,
      inject: fn
        {:sync_dir, _} -> {:error, :eio}
        _ -> :ok
      end
    )

    assert {:error, :eio} = seed(ctx.name, ctx.id, 4, 9)

    assert %{torn: true} = Follower.state_of(ctx.name, ctx.id),
           "the failed install left the previous replica's row in place over the new seed's files"

    assert File.exists?(Follower.torn_path(ctx.name, ctx.id)),
           "the torn marker must be durable so a restart does not read the files as untorn"
  end
end
