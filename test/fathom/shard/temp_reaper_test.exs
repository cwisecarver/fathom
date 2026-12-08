defmodule Fathom.Shard.TempReaperTest do
  # Expert review 2026-07-14 #2: the amortized janitor that took the uniquely-suffixed
  # orphan-temp cleanup OFF the cold-open hot path. A cold open no longer `Path.wildcard`s
  # the fleet-sized shard data dir; instead this process does that one directory scan on
  # its own timer, so an individual open is O(1). The invariant pinned here: a sweep reaps
  # the STALE `.dl.*`/`.snap.*`/`.tmp.*`/`.pull*` orphans (the disk-leak safety the per-open
  # reap used to provide) while the age gate protects a concurrent pull/snapshot's fresh temp.
  #
  # Not async: it touches the shared shard data dir and the singleton reaper process.
  use ExUnit.Case, async: false

  alias Fathom.Shard
  alias Fathom.Shard.TempReaper
  alias Fathom.Test.Env

  setup do
    # A data dir THIS TEST OWNS, not the shared one (2026-07-26).
    #
    # The sweep is `Path.wildcard` over `Shard.data_dir()`, and the assertion below is an exact
    # count, so both were hostage to whatever else happened to be in the shared dir. That dir
    # accumulates across runs — 5,047 files, the oldest 5 days old, when this was diagnosed —
    # because `System.unique_integer/1` restarts every VM and per-test cleanup misses some. The
    # drain sweep on line ~40 then had to stat and delete THOUSANDS of other runs' orphans, which
    # under load blew past `GenServer.call/2`'s default 5s timeout and exited the test.
    #
    # `Shard.data_dir/0` reads `:shard_data_dir` per call, so pointing it at a private dir makes
    # the sweep O(this test's files): the drain is instant, the exact count is exact by
    # construction, and the test neither suffers from nor contributes to the shared pile.
    dir = Path.join(System.tmp_dir!(), "fathom_reaper_test_#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    Env.put!(:shard_data_dir, dir)

    on_exit(fn -> File.rm_rf(dir) end)

    # Unique shard id so this test's temps never collide with a co-resident file.
    shard = "reaper_#{System.unique_integer([:positive])}"
    path = Shard.db_path(shard)
    File.mkdir_p!(Path.dirname(path))
    %{path: path}
  end

  test "a sweep reaps stale orphan temps but spares fresh sibling work", %{path: path} do
    stale_dl = path <> ".pull.dl.99"
    stale_snap = path <> ".snap.7"
    stale_tmp = path <> ".pull.tmp.3"
    fresh_dl = path <> ".pull.dl.100"

    on_exit(fn ->
      Enum.each([stale_dl, stale_snap, stale_tmp, fresh_dl], &File.rm/1)
    end)

    # temp_reaper is gated off in test; start it ourselves. Drain its boot sweep with one
    # synchronous call (a call is ordered after init's {:continue, :sweep}) BEFORE seeding
    # our temps, so the count from the sweep below is exactly our three stale orphans.
    start_supervised!(TempReaper)
    _ = TempReaper.sweep()

    for f <- [stale_dl, stale_snap, stale_tmp, fresh_dl], do: File.write!(f, "orphaned temp")
    # The orphans predate any plausible in-flight work; fresh_dl keeps its fresh mtime.
    for f <- [stale_dl, stale_snap, stale_tmp], do: File.touch!(f, {{2020, 1, 1}, {0, 0, 0}})

    assert TempReaper.sweep() == 3, "the sweep reaps exactly the three stale orphans"

    refute File.exists?(stale_dl), "a stale orphaned .dl temp must be reaped by the sweep"
    refute File.exists?(stale_snap), "a stale orphaned .snap temp must be reaped by the sweep"
    refute File.exists?(stale_tmp), "a stale orphaned .tmp temp must be reaped by the sweep"
    assert File.exists?(fresh_dl), "the age gate must protect a concurrent pull's fresh temp"
  end

  # Every uniquely-suffixed orphan family the sweep is responsible for, and the files it must never touch.
  # `z` (2026-08-01 #45: the compressed-upload temp beside the LIVE db, stranded by a killed drop flush) and
  # `promote` (2026-08-24 #27: the replica-promotion staging temp) were each ADDED after leaking a
  # shard-sized orphan, so they are pinned here beside the rest. This replaces the pins that lived on
  # `Storage.reap_stale_temps/2`, a glob production no longer runs (removed 2026-12-07, dead-code review #4).
  test "a sweep reaps every orphan family and leaves the live files alone", %{path: path} do
    stale =
      for s <- ~w(dl snap tmp pull z promote prepromote), do: path <> ".#{s}.9"

    # (`.forked.<ts>` quarantine copies are not "live": the sweep retires them on their own schedule.)
    keep = [path, path <> ".etag", path <> "-wal"]
    fresh = path <> ".z.1"

    on_exit(fn -> Enum.each(stale ++ keep ++ [fresh], &File.rm/1) end)

    start_supervised!(TempReaper)
    _ = TempReaper.sweep()

    for f <- stale ++ keep ++ [fresh], do: File.write!(f, "x")
    for f <- stale ++ keep, do: File.touch!(f, {{2020, 1, 1}, {0, 0, 0}})

    assert TempReaper.sweep() == length(stale)

    for f <- stale, do: refute(File.exists?(f), "#{f} must be reaped")
    for f <- keep, do: assert(File.exists?(f), "#{f} must survive the sweep")
    assert File.exists?(fresh), "a fresh .z temp may be a live upload's: the age gate protects it"
  end

  # Expert review 2026-10-12 #17: shard-sized temps written outside the shard data dir (restore,
  # drill, reconcile, migration, export, S3 restore temp) leaked forever after a brutal kill. They
  # all live under TempReaper.scratch_dir/0 now, which the sweep reaps with an age gate. Entries may
  # be files or directories (a tenant export is a 0700 dir).
  # Audit 2026-11-22 #2. The `.prepromote` aside copy keeps the DOWNLOAD's mtime and lives for the whole
  # promote-on-open publish (lease, peer ask, peer pull, snapshot, stage, PUT). Once past the 120 s gate
  # the reaper unlinked it under a live coordinator, and a failed PUT then had nothing to restore. Like
  # the `.pull` family, it is not an orphan while a coordinator is registered for its shard.
  test "the aside and staged promotion temps are spared while a coordinator owns the shard", %{
    path: path
  } do
    id = Path.basename(path, ".db")
    aside = [path <> ".prepromote", path <> ".prepromote-wal", path <> ".prepromote-shm"]
    staged = path <> ".promote.2"
    all = aside ++ [staged]
    on_exit(fn -> Enum.each(all, &File.rm/1) end)

    start_supervised!(TempReaper)
    _ = TempReaper.sweep()

    # Older than the 120 s gate (a promotion legitimately outlasts it) but well inside the hour a live
    # promotion is bounded by.
    in_flight = System.os_time(:second) - 20 * 60

    for f <- all do
      File.write!(f, "promotion in flight")
      File.touch!(f, in_flight)
    end

    {:ok, _} = Registry.register(Fathom.ShardRegistry, id, nil)
    _ = TempReaper.sweep()

    for f <- all, do: assert(File.exists?(f), "reaped under an open coordinator: #{f}")

    # Audit 2026-11-30 #4. A coordinator being registered is not proof it wrote the temp: a
    # `.promote.<n>` stranded by a KILLED promotion outlived every later coordinator of a hot shard (its
    # unique name cannot be reaped by name at the next open). Past the hour no live promotion runs, so
    # the exemption ends there, for THAT family only: `.pull`/`.prepromote` keep it (their mtime can be
    # far in the past, `pull_temp_vanish_test` pins a clock step) and the open reaps their leftovers.
    File.touch!(staged, {{2020, 1, 1}, {0, 0, 0}})
    assert TempReaper.sweep() >= 1

    refute File.exists?(staged),
           "a stranded staged promotion outlived an hour under a live coordinator"

    for f <- aside,
        do: assert(File.exists?(f), "the aside copy lost its ownership exemption: #{f}")

    # Back to a stale in-flight state, for the unowned reap below.
    for f <- all do
      File.write!(f, "promotion in flight")
      File.touch!(f, in_flight)
    end

    :ok = Registry.unregister(Fathom.ShardRegistry, id)
    assert TempReaper.sweep() >= length(all)

    for f <- all,
        do: refute(File.exists?(f), "an unowned stale promotion temp must be reaped: #{f}")
  end

  # Expert review 2026-12-01 #22. The ownership exemption spared `.pull.dl.N` / `.pull.tmp.N` for as
  # long as a coordinator was registered for the shard, so a download task killed mid-stream (its
  # numbered name is never reaped by the open) outlived every later coordinator of a busy tenant. An
  # in-flight download's mtime advances with each write: past the hour it is a dead writer's. The
  # COMPLETED `.db.pull` keeps the unbounded exemption (a rename keeps the download's old mtime;
  # `pull_temp_vanish_test` pins it).
  test "an hour-stale in-flight pull temp is reaped under a live coordinator; the completed .pull is not",
       %{path: path} do
    id = Path.basename(path, ".db")
    dl = path <> ".pull.dl.99"
    tmp = path <> ".pull.tmp.3"
    done = path <> ".pull"
    on_exit(fn -> Enum.each([dl, tmp, done], &File.rm/1) end)

    start_supervised!(TempReaper)
    _ = TempReaper.sweep()

    for f <- [dl, tmp, done] do
      File.write!(f, "bytes")
      File.touch!(f, {{2020, 1, 1}, {0, 0, 0}})
    end

    {:ok, _} = Registry.register(Fathom.ShardRegistry, id, nil)
    assert TempReaper.sweep() >= 2

    refute File.exists?(dl), "a dead download's temp outlived an hour under a live coordinator"
    refute File.exists?(tmp)
    assert File.exists?(done), "the completed .pull lost its unbounded ownership exemption"

    # A download still being written is not stale.
    File.write!(dl, "bytes")
    _ = TempReaper.sweep()
    assert File.exists?(dl)
  end

  test "a sweep reaps an aged orphan in the scratch dir, file or dir, and keeps a fresh one" do
    start_supervised!(TempReaper)
    _ = TempReaper.sweep()

    scratch = TempReaper.scratch_dir()
    n = System.unique_integer([:positive])
    old_file = Path.join(scratch, "fathom_snaprestore_orphan_#{n}.db")
    old_dir = Path.join(scratch, "fathom_export_orphan_#{n}")
    fresh = Path.join(scratch, "fathom_drill_fresh_#{n}.db")

    File.write!(old_file, "orphan")
    File.mkdir_p!(old_dir)
    File.write!(Path.join(old_dir, "t.db"), "orphan")
    File.write!(fresh, "live")
    on_exit(fn -> File.rm_rf([old_file, old_dir, fresh]) end)

    for p <- [old_file, old_dir], do: File.touch!(p, {{2020, 1, 1}, {0, 0, 0}})

    assert TempReaper.sweep() >= 2
    refute File.exists?(old_file), "an aged scratch orphan must be reaped"
    refute File.exists?(old_dir), "an aged scratch directory must be reaped"
    assert File.exists?(fresh), "the age gate must spare a fresh scratch temp"
  end

  # Expert review 2026-10-12 #25: the scratch dir holds shard-sized copies of tenant data, so it must
  # not be readable by other local users. Before the fix, mkdir_p left it at the umask (0755); this
  # also pins that a dir left 0755 by an earlier build is tightened on the next call.
  test "the scratch dir is owner-only (0700), including when it already exists 0755" do
    scratch = TempReaper.scratch_dir()
    assert Bitwise.band(File.stat!(scratch).mode, 0o777) == 0o700

    File.chmod!(scratch, 0o755)
    _ = TempReaper.scratch_dir()

    assert Bitwise.band(File.stat!(scratch).mode, 0o777) == 0o700,
           "a pre-existing 0755 scratch dir must be tightened, not left world-readable"
  end

  # Expert review 2026-10-22 r8 rv8 follow-up: a FAILED data-dir listing was read as an empty dir, so
  # the pass called Retained.reconcile([], dir), which forgets every index entry absent from the
  # listing -- one failed readdir wiped the whole retained-copy index (files stayed on disk,
  # untracked, budget eviction lapsed). Invariant: a failed listing is a no-op pass.
  test "a failed data-dir listing leaves the retained-copy index intact", %{path: path} do
    alias Fathom.Shard.Retained

    start_supervised!(TempReaper)
    # Budget 0 (the test default) evicts a retained copy the moment it is indexed.
    Env.put!(:shard_retain_local_bytes, 64 * 1024 * 1024)

    File.write!(path, "retained db bytes")
    File.write!(Retained.marker(path), "")
    on_exit(fn -> File.rm_rf([path, Retained.marker(path)]) end)

    _ = TempReaper.sweep()
    indexed = Retained.stats().count
    assert indexed >= 1, "the fixture must put a retained copy in the index"

    good = Application.get_env(:fathom, :shard_data_dir)
    # A missing dir makes list_dir_isolated return {:error, :enoent}, deterministically.
    Application.put_env(:fathom, :shard_data_dir, Path.join(good, "does_not_exist"))

    try do
      assert TempReaper.sweep() == 0
    after
      Application.put_env(:fathom, :shard_data_dir, good)
    end

    assert Retained.stats().count == indexed,
           "a failed listing must not forget retained copies"
  end

  # Expert review 2026-08-31 #17: do_sweep had no rescue, so a persistent local-FS fault on the
  # fleet-sized scan crash-loops the reaper — the DataPlane's restart budget absorbs a burst but a
  # persistent fault exhausts it and cascades to every open coordinator. A raise is now caught and
  # the pass is skipped.
  test "a sweep that raises is caught — the reaper survives instead of crash-looping" do
    reaper = start_supervised!(TempReaper)
    ref = Process.monitor(reaper)
    # Drain the boot sweep (still the good dir from setup).
    _ = TempReaper.sweep()

    good = Application.get_env(:fathom, :shard_data_dir)

    # A non-binary data dir makes Path.join(data_dir(), "*") raise inside do_sweep — the cheapest
    # deterministic stand-in for the persistent FS fault the rescue exists for.
    Application.put_env(:fathom, :shard_data_dir, :not_a_path)

    try do
      # WITH the rescue this is a best-effort no-op (0) and the reaper lives; WITHOUT it the handler
      # raises, the reaper crashes, and this GenServer.call exits.
      assert TempReaper.sweep() == 0
    after
      Application.put_env(:fathom, :shard_data_dir, good)
    end

    refute_receive {:DOWN, ^ref, :process, ^reaper, _}, 100

    assert Process.alive?(reaper),
           "the reaper crashed on a sweep raise — a persistent FS fault would crash-loop it and " <>
             "take the whole DataPlane down"
  end

  # Expert review 2026-10-10 #P6. The sweep now lists the data dir ONCE and filters the names in
  # memory for all four families (it used to run four wildcard readdirs). The in-memory predicates
  # must select exactly what the globs did, or the reaper silently stops covering a family.
  test "the single-listing filters select exactly what the wildcards did", %{path: path} do
    dir = Path.dirname(path)
    stem = Path.basename(path)

    names =
      for suffix <- [
            ".snap.7",
            ".pull.dl.9",
            ".tmp.3",
            ".z.5",
            ".promote.2",
            ".pull",
            ".fenced.1",
            ".forked.2-3",
            ".corrupt.9-wal",
            ".db.fenced.1",
            ".db.forked.2-3",
            ".db.corrupt.9-wal",
            ".db-wal",
            ".etag",
            ""
          ] do
        stem <> suffix
      end ++ [".hidden.snap.1", ".hidden.db.fenced.1", "plain.db"]

    for n <- names, do: File.write!(Path.join(dir, n), "x")

    by_glob_temps =
      Path.wildcard(Path.join(dir, "*.{dl,snap,tmp,pull,z,promote}*")) |> Enum.sort()

    by_list_temps =
      for(n <- names, Fathom.Shard.Storage.temp_orphan?(n), do: Path.join(dir, n)) |> Enum.sort()

    assert by_list_temps == by_glob_temps
    assert by_glob_temps != [], "fixture matched nothing -- this test measured nothing"

    assert Enum.sort(Shard.quarantine_files_in(names, dir)) ==
             Enum.sort(Shard.quarantine_files(dir))

    assert Shard.quarantine_files(dir) != []
  end

  # expert review 2026-10-19 #28: the orphan and quarantine predicates now run on a pattern compiled
  # once (stored in :persistent_term / built once per sweep), not recompiled per name. Pin the match
  # table so a marker typo or a dropped marker cannot pass silently. Each row was checked against the
  # previous `String.contains?/2` implementation.
  test "the compiled temp-orphan and quarantine patterns match exactly the previous predicate" do
    orphan_table = [
      {"s.db.snap.7", true},
      {"s.db.pull.dl.9", true},
      {"s.db.tmp.3", true},
      {"s.db.z.5", true},
      {"s.db.promote.2", true},
      {"s.db.prepromote", true},
      {"s.db.prepromote-wal", true},
      {"s.db.dl", true},
      {"s.db.snap", true},
      # the marker may sit anywhere after the first character
      {"x.snap.db", true},
      {"zz.z", true},
      # near misses: no marker substring
      {"s.db", false},
      {"s.db-wal", false},
      {"s.db.etag", false},
      {"s.db.fenced.1", false},
      {"s.db.forked.2", false},
      {"s.db.corrupt.9", false},
      {"plain.db", false},
      {"", false},
      # dotfiles are never orphans, whatever they contain
      {".hidden.snap.1", false},
      {".hidden.dl", false}
    ]

    for {name, expected} <- orphan_table do
      assert Fathom.Shard.Storage.temp_orphan?(name) == expected,
             "temp_orphan?(#{inspect(name)})"
    end

    quarantine_table = [
      {"s.db.fenced.1", true},
      {"s.db.forked.2-3", true},
      {"s.db.corrupt.9-wal", true},
      {"x.db.fenced.", true},
      {"s.db.snap.7", false},
      {"s.db.fenced", false},
      {"s.fenced.1", false},
      {"s.db.etag", false},
      {".hidden.db.fenced.1", false}
    ]

    dir = "/q"

    for {name, expected} <- quarantine_table do
      matched = Shard.quarantine_files_in([name], dir) == [Path.join(dir, name)]
      assert matched == expected, "quarantine_files_in(#{inspect(name)})"
    end
  end

  # expert review 2026-10-13 #37: the scratch volume was the system temp dir, unconfigurable and never
  # checked for free space before a shard-sized pull. Two pins: the location is configurable (so it can
  # sit on the data volume), and a scratch pull is refused below the free-space floor.
  describe "scratch volume (#37)" do
    # 1 EiB: no real volume has this much free, so the floor always refuses.
    @impossible_floor 1_152_921_504_606_846_976

    test "scratch_dir/0 honours :fathom_scratch_dir" do
      dir =
        Path.join(System.tmp_dir!(), "fathom_scratch_cfg_#{System.unique_integer([:positive])}")

      Env.put!(:fathom_scratch_dir, dir)
      on_exit(fn -> File.rm_rf(dir) end)

      assert TempReaper.scratch_dir() == dir
      assert File.dir?(dir)
    end

    test "a scratch pull is refused when the scratch volume is below the free-space floor" do
      # A floor no volume can meet: the reading is real, the refusal is the code under test.
      Env.put!(:scratch_min_free_bytes, @impossible_floor)

      assert {:error, {:scratch_low_disk, free, min}} = TempReaper.check_scratch_headroom()
      assert min == @impossible_floor
      assert is_integer(free) and free < min
    end

    test "the free-space check passes with a zero floor" do
      Env.put!(:scratch_min_free_bytes, 0)
      assert :ok = TempReaper.check_scratch_headroom()
    end

    # The restore path pulls the snapshot into the scratch volume, so the refusal must come before any
    # storage call. No shard exists here: the headroom check runs after the id casts and before the
    # download, so this would reach storage (and fail differently) if the check were missing.
    test "Snapshots.restore refuses before downloading when the scratch volume is short" do
      Env.put!(:scratch_min_free_bytes, @impossible_floor)

      assert {:error, {:scratch_low_disk, _free, _min}} =
               Fathom.Snapshots.restore("acme", "20261013-000000-abcd", force: true)
    end
  end
end
