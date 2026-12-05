defmodule Fathom.Shard.RetainedTest do
  @moduledoc """
  Local `.db` retention after a clean durable drop (expert review 2026-10-20-2027 #22).

  What is pinned:

    * a clean durable drop KEEPS `.db` + sidecar under a `.retained` marker, and the reopen is a
      WARM open that is also CLEAN (no re-upload on the next drop) — both liveness modes;
    * a retained copy whose lineage moved on elsewhere is DISCARDED and pulled, never moved to a
      `.forked.<ts>` quarantine (it holds nothing the store lacks);
    * eviction is LRU by bytes under the budget and never touches a copy an open has claimed;
    * a non-empty `-wal` is never retained (the db alone would be stale against the sidecar);
    * every "is there an unflushed local copy?" caller (drain, flush, export, fork's flush-before)
      reads a retained copy as clean, and a tenant erase removes the markers too;
    * a pre-open stop puts a claimed copy back under the budget.
  """
  use Fathom.DataCase, async: false

  alias Fathom.{Shard, ShardExecutor, Shards, Tenants}
  alias Fathom.Shard.{Provenance, Retained, Storage, WriteCounter}
  alias Fathom.Tenants.Tombstones
  alias Fathom.Test.Env
  alias Fathom.Test.LivenessMode
  alias Filo.Stmt

  @modes [:legacy, :heartbeat]

  setup do
    id = "retain_#{System.unique_integer([:positive])}"
    Env.put!(:shard_retain_local_bytes, 64 * 1024 * 1024)
    # These fixtures are KiB-sized; the replication-off default floor (1 MiB, expert review
    # 2026-10-22 r8 #26) would refuse them. The floor has its own tests (retained_reopen_test).
    Env.put!(:shard_retain_min_bytes, 0)
    # Pin the idle timer high: an idle stop racing an assertion would answer for the coordinator.
    Env.put!(:shard_idle_ms, 600_000)
    forget_index!()

    on_exit(fn ->
      :ets.delete(Tombstones, id)

      for shard <- [id, id <> "dst"] do
        Shards.drain(shard, 2_000)
        Storage.purge_shard(shard)
        for f <- Path.wildcard(Path.join(Shard.data_dir(), "#{shard}.db*")), do: File.rm(f)
      end

      forget_index!()
    end)

    %{id: id, path: Shard.db_path(id)}
  end

  # The index is node-global; drop entries left by earlier tests (their files are gone).
  defp forget_index! do
    Retained.reconcile([], Shard.data_dir())
    _ = Retained.stats()
  end

  defp stmt(sql), do: %Stmt{sql: sql, args: []}

  defp write!(id, sqls) do
    {:ok, conn} = ShardExecutor.open(id)
    Enum.each(sqls, fn s -> {:ok, _} = ShardExecutor.execute(conn, stmt(s)) end)
    :ok = ShardExecutor.close(conn)
  end

  defp rows!(id) do
    {:ok, conn} = ShardExecutor.open(id)
    {:ok, %{rows: rows}} = ShardExecutor.execute(conn, stmt("SELECT v FROM t ORDER BY v"))
    :ok = ShardExecutor.close(conn)
    rows
  end

  defp drop!(id) do
    {:ok, pid} = Shards.ensure(id)
    ref = Process.monitor(pid)
    assert :ok = Shards.drain(id, 5_000)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, 5_000
    pid
  end

  defp assert_retained!(path) do
    assert File.exists?(path), "the clean drop deleted the local db"
    assert File.exists?(path <> ".etag"), "the clean drop deleted the sidecar"
    assert File.exists?(Retained.marker(path)), "no clean-retained marker was written"
    refute File.exists?(path <> "-wal"), "a retained copy kept its -wal"
  end

  defp attach_cold_open!(id) do
    name = "retained-cold-open-#{id}"
    test = self()

    :telemetry.attach(
      name,
      [:fathom, :shard, :cold_open],
      fn _, _, %{shard_id: sid, warm: warm}, _ ->
        if sid == id, do: send(test, {:opened, warm})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(name) end)
  end

  for mode <- @modes do
    test "[#{mode}] a clean durable drop retains the copy; the reopen is warm and stays clean",
         %{id: id, path: path} do
      LivenessMode.set!(unquote(mode))
      write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('a')"])
      {:ok, pid} = Shards.ensure(id)
      LivenessMode.assert!(pid, unquote(mode))
      drop!(id)

      assert_retained!(path)
      assert {:ok, etag} = Storage.object_etag(id)
      assert {:ok, ^etag} = Provenance.read(path)

      attach_cold_open!(id)
      assert rows!(id) == [["a"]]
      assert_receive {:opened, true}, 1_000

      {:ok, pid} = Shards.ensure(id)
      LivenessMode.assert!(pid, unquote(mode))
      st = :sys.get_state(pid)

      # Clean: a retained copy equals the object, so it must NOT be seeded dirty like a warm restart.
      assert st.flushed_through >= WriteCounter.count(id),
             "the retained reopen was seeded dirty; its next drop re-uploads unchanged bytes"

      refute File.exists?(Retained.marker(path))
      refute File.exists?(Retained.claimed_marker(path)), "the claim outlived the open"

      # The second drop is the clean path: no upload, retained again.
      drop!(id)
      assert {:ok, ^etag} = Storage.object_etag(id)
      assert_retained!(path)
    end

    test "[#{mode}] a retained copy the lineage moved past is discarded and pulled, not quarantined",
         %{id: id, path: path} do
      LivenessMode.set!(unquote(mode))
      write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('old')"])
      drop!(id)
      assert_retained!(path)

      # Set the old retained copy aside, as if this node kept it while another node took the shard,
      # wrote, and dropped (a realistic moved lineage: the object's etag changes).
      stash = Path.join(System.tmp_dir!(), "#{id}_stash")
      File.mkdir_p!(stash)
      on_exit(fn -> File.rm_rf(stash) end)
      files = [path, path <> ".etag", Retained.marker(path)]
      for f <- files, do: :ok = File.rename(f, Path.join(stash, Path.basename(f)))

      write!(id, ["INSERT INTO t VALUES ('new')"])
      {:ok, pid} = Shards.ensure(id)
      LivenessMode.assert!(pid, unquote(mode))
      drop!(id)
      for f <- Path.wildcard(path <> "*"), do: File.rm(f)
      for f <- files, do: :ok = File.rename(Path.join(stash, Path.basename(f)), f)

      assert {:ok, sidecar} = Provenance.read(path)
      assert {:ok, store} = Storage.object_etag(id)
      assert sidecar != store, "fixture: the restored copy still matches the store"

      test = self()

      :telemetry.attach(
        "retained-discard-#{id}",
        [:fathom, :shard, :retained, :discarded],
        fn _, _, meta, _ -> send(test, {:discarded, meta.shard_id}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("retained-discard-#{id}") end)

      assert rows!(id) == [["new"], ["old"]]
      assert_receive {:discarded, ^id}, 1_000

      assert Path.wildcard(path <> ".forked.*") == [],
             "a clean retained copy was quarantined instead of discarded"
    end
  end

  # Integration review of expert review 2026-10-20-2027 #22. Symptom: this node retains E1; another
  # node takes the shard, writes, flushes E2 and releases; the reopen here is a fresh create (no
  # takeover) and the store HEADs fail. The ordinary warm fail-safe ("unreachable: keep it, fenced
  # on its provenance") then served the retained E1 — stale reads, and writes fenced on E1 that
  # 412 into the self-fence. Invariant: a claimed clean-retained copy is NEVER served on an
  # unverifiable verdict; it is discarded and pulled, and when the pull fails too the open fails.
  #
  # Staged on ONE node like the moved-lineage test above: set the E1 copy aside, advance the store
  # to E2 through a normal open + drop, put E1 back. `:faulty_object_etag` makes this shard's
  # object_etag/object_head answer an error tuple (a real S3 timeout's shape).
  defp stage_moved_lineage!(id, path) do
    write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('old')"])
    drop!(id)
    assert_retained!(path)

    stash = Path.join(System.tmp_dir!(), "#{id}_stash")
    File.mkdir_p!(stash)
    on_exit(fn -> File.rm_rf(stash) end)
    files = [path, path <> ".etag", Retained.marker(path)]
    for f <- files, do: :ok = File.rename(f, Path.join(stash, Path.basename(f)))

    write!(id, ["INSERT INTO t VALUES ('new')"])
    drop!(id)
    for f <- Path.wildcard(path <> "*"), do: File.rm(f)
    for f <- files, do: :ok = File.rename(Path.join(stash, Path.basename(f)), f)

    assert {:ok, sidecar} = Provenance.read(path)
    assert {:ok, store} = Storage.object_etag(id)
    assert sidecar != store, "fixture: the restored copy still matches the store"
    {sidecar, store}
  end

  defp faulty_storage!(id, etag_fault) do
    Env.put!(:shard_storage, Fathom.Test.FaultyStorage)
    Env.put!(:faulty_object_etag, {id, etag_fault})
  end

  defp assert_opened_mode!(id, mode) do
    {:ok, pid} = Shards.ensure(id)
    LivenessMode.assert!(pid, mode)
  end

  for mode <- @modes do
    test "[#{mode}] a retained copy is never served when the fork-evidence HEAD is unreachable",
         %{id: id, path: path} do
      LivenessMode.set!(unquote(mode))
      stage_moved_lineage!(id, path)
      faulty_storage!(id, {:error, :timeout})
      assert {:error, :timeout} = Storage.object_etag(id), "fixture: the fault did not take"

      assert rows!(id) == [["new"], ["old"]],
             "the unverified retained copy (E1) was served instead of the stored lineage (E2)"

      assert_opened_mode!(id, unquote(mode))
      assert Path.wildcard(path <> ".forked.*") == []
    end

    test "[#{mode}] a retained copy is never served when only the post-lease HEAD fails",
         %{id: id, path: path} do
      LivenessMode.set!(unquote(mode))
      stage_moved_lineage!(id, path)

      # This fixture used to answer the FIRST etag read with the copy's own etag (the pre-lease
      # evidence HEAD, as if the peer's flush + release landed in the #19 gap) and fail every later
      # one. Since expert review 2026-10-22 r8 #26 a retained reopen issues NO pre-lease read, so the
      # first read IS the post-lease authority check, and faking it "unchanged" would model a store
      # that lies. The case is now simply: the one post-lease read fails. It must be exactly one
      # read (the #26 saving), and the copy must still not be served.
      reads = :counters.new(1, [])

      faulty_storage!(id, fn ->
        :counters.add(reads, 1, 1)
        {:error, :timeout}
      end)

      assert rows!(id) == [["new"], ["old"]],
             "the unverified retained copy (E1) was served on a failed post-lease check"

      assert :counters.get(reads, 1) == 1,
             "a retained reopen read the object etag #{:counters.get(reads, 1)} times, not once"

      assert_opened_mode!(id, unquote(mode))
    end

    test "[#{mode}] a retained copy with an unreachable store fails the open instead of serving",
         %{id: id, path: path} do
      LivenessMode.set!(unquote(mode))
      stage_moved_lineage!(id, path)
      faulty_storage!(id, {:error, :timeout})
      Env.put!(:storage_fault, :pull)

      assert {:error, _} = ShardExecutor.open(id),
             "an open served a retained copy it could not verify against the store"

      Application.delete_env(:fathom, :storage_fault)
      Application.delete_env(:fathom, :faulty_object_etag)

      # Retryable: once the store answers, the next open serves the stored lineage.
      assert rows!(id) == [["new"], ["old"]]
      assert_opened_mode!(id, unquote(mode))
    end
  end

  # --- Retained in isolation (no coordinator) ---

  defp fixture!(dir_id, bytes) do
    path = Shard.db_path(dir_id)
    File.mkdir_p!(Path.dirname(path))
    File.write!(path, :binary.copy("x", bytes))
    :ok = Provenance.write(path, "etag-" <> dir_id)
    on_exit(fn -> for f <- Path.wildcard(path <> "*"), do: File.rm(f) end)
    path
  end

  test "eviction is LRU by bytes under the budget", %{id: id} do
    Application.put_env(:fathom, :shard_retain_local_bytes, 2_500)
    [a, b, c] = for n <- 1..3, do: fixture!("#{id}x#{n}", 1_000)

    for {p, n} <- Enum.with_index([a, b, c], 1) do
      assert :retained = Retained.retain_or_drop("#{id}x#{n}", p, &flunk("dropped #{&1}"))
      # Distinct LRU stamps (millisecond clock).
      Process.sleep(2)
    end

    assert Retained.enforce() == 2_000
    refute File.exists?(a), "the oldest retained copy survived over budget"
    refute File.exists?(Retained.marker(a))
    refute File.exists?(a <> ".etag")
    assert File.exists?(b) and File.exists?(c)
  end

  test "eviction never touches a copy an open has claimed", %{id: id} do
    path = fixture!("#{id}c", 1_000)
    assert :retained = Retained.retain_or_drop("#{id}c", path, &flunk("dropped #{&1}"))
    assert :ok = Retained.claim("#{id}c", path)

    Application.put_env(:fathom, :shard_retain_local_bytes, 0)
    assert Retained.enforce() == 0
    assert File.exists?(path), "eviction deleted a file an open had claimed"
    assert Retained.claimed?(path)
    assert Retained.settle_claim!(path)
  end

  test "retention off (budget 0) drops as before", %{id: id} do
    Application.put_env(:fathom, :shard_retain_local_bytes, 0)
    path = fixture!("#{id}o", 100)
    test = self()
    assert :dropped = Retained.retain_or_drop("#{id}o", path, &send(test, {:dropped, &1}))
    assert_receive {:dropped, ^path}
    refute File.exists?(Retained.marker(path))
  end

  test "a non-empty WAL is never retained", %{id: id} do
    path = fixture!("#{id}w", 100)
    File.write!(path <> "-wal", "frames")
    test = self()
    assert :dropped = Retained.retain_or_drop("#{id}w", path, &send(test, {:dropped, &1}))
    assert_receive {:dropped, ^path}
    refute File.exists?(Retained.marker(path))
  end

  test "the reaper's listing indexes retained files it never saw and evicts over budget",
       %{id: id} do
    path = fixture!("#{id}r", 1_000)
    File.write!(Retained.marker(path), "")
    Application.put_env(:fathom, :shard_retain_local_bytes, 500)
    {:ok, names} = File.ls(Shard.data_dir())
    Retained.reconcile(names, Shard.data_dir())
    assert Retained.enforce() == 0
    refute File.exists?(path)
  end

  # --- the callers that ask "is there an unflushed local copy?" ---

  test "drain, flush and export treat a retained copy as clean and start no coordinator",
       %{id: id, path: path} do
    write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('a')"])
    drop!(id)
    assert_retained!(path)

    assert :ok = Shards.drain(id, 1_000)
    assert :ok = Shards.flush(id)
    assert {:ok, %{path: export, dir: dir}} = Tenants.export(id)
    on_exit(fn -> File.rm_rf(dir) end)
    assert File.exists?(export)

    assert Registry.lookup(Fathom.ShardRegistry, id) == [],
           "a retained copy was reopened as if it held unflushed writes"

    assert_retained!(path)
  end

  test "fork with flush_source over a retained source succeeds without reopening it",
       %{id: id, path: path} do
    {:ok, _} = Fathom.Directory.resolve(id)
    write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('src')"])
    drop!(id)
    assert_retained!(path)

    dst = id <> "dst"
    assert {:ok, %{shard_id: ^dst}} = Tenants.fork(id, dst, flush_source: true)
    assert Registry.lookup(Fathom.ShardRegistry, id) == []
    assert rows!(dst) == [["src"]]
  end

  test "a tenant erase removes the retained copy and its marker", %{id: id, path: path} do
    write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('pii')"])
    drop!(id)
    assert_retained!(path)

    :ets.insert(Tombstones, {id})
    assert :ok = Tenants.erase_local(id)

    assert Path.wildcard(path <> "*") == [],
           "an erased tenant's retained copy is still on disk: #{inspect(Path.wildcard(path <> "*"))}"

    # The reaper's next pass forgets it from the index.
    {:ok, names} = File.ls(Shard.data_dir())
    Retained.reconcile(names, Shard.data_dir())
    assert Retained.stats().bytes == 0
  end

  test "a tombstoned tenant's retained copy is never reopened", %{id: id, path: path} do
    write!(id, ["CREATE TABLE t (v TEXT)"])
    drop!(id)
    assert_retained!(path)
    :ets.insert(Tombstones, {id})
    assert {:error, _} = ShardExecutor.open(id)
    assert File.exists?(Retained.marker(path)), "a refused open claimed the copy"
  end

  test "a pre-open stop puts the claimed copy back under the budget", %{id: id, path: path} do
    write!(id, ["CREATE TABLE t (v TEXT)"])
    drop!(id)
    assert_retained!(path)

    # A foreign live holder: the open claims the copy, then is refused the lease.
    assert {:ok, _} = Storage.acquire_lease(id, "other@node#1", 60_000)
    assert {:error, _} = ShardExecutor.open(id)

    assert File.exists?(Retained.marker(path)), "the claim was not restored"
    refute Retained.claimed?(path)
    assert Retained.stats().count == 1
  end

  # A claim as production makes it: the drop-time `.retained` marker (retained two hours ago) renamed.
  defp claim_by_rename!(path) do
    File.write!(Retained.marker(path), "")
    File.touch!(Retained.marker(path), System.os_time(:second) - 2 * 3_600)
    File.rename!(Retained.marker(path), Retained.claimed_marker(path))
  end

  # Expert review 2026-12-01 #23. A coordinator that dies between `claim/2` and `settle_claim!/1` leaves
  # `.retained.open`: not indexed (the marker has the other name), so no budget evicts it, and read as
  # clean, so nothing flushes it. Only a later open of the same tenant noticed it. The reaper's listing
  # now puts a claimed copy with NO coordinator back under the budget, and leaves one an open owns.
  test "a claimed copy stranded by a dead coordinator is put back under the budget", %{id: id} do
    path = fixture!("#{id}s", 1_000)
    claim_by_rename!(path)
    # The claim's age is its ctime, which cannot be set: a zero minimum is "old enough".
    Env.put!(:retained_stranded_min_age_s, 0)
    {:ok, names} = File.ls(Shard.data_dir())

    Retained.reconcile(names, Shard.data_dir())
    assert Retained.stats().count == 1

    assert File.exists?(Retained.marker(path)), "the stranded claim was not restored"
    refute Retained.claimed?(path)

    Application.put_env(:fathom, :shard_retain_local_bytes, 500)
    assert Retained.enforce() == 0
    refute File.exists?(path), "a restored copy must be evictable like any other"
  end

  # 2026-12-04 review #4: the reaper's listing filter dropped `.db.retained.open`, so the test above (which
  # hands `reconcile/2` an unfiltered `File.ls`) passed while production never restored a stranded claim.
  # This one goes through the reaper's own sweep.
  test "the reaper's sweep restores a stranded claim (its listing filter keeps the claimed name)",
       %{id: id} do
    path = fixture!("#{id}r", 1_000)
    claim_by_rename!(path)
    Env.put!(:retained_stranded_min_age_s, 0)

    start_supervised!(Fathom.Shard.TempReaper)
    Fathom.Shard.TempReaper.sweep()
    # `restore_stranded` runs in the index server; a call to it orders after the cast.
    assert Retained.stats().count == 1

    assert File.exists?(Retained.marker(path)), "the sweep did not restore the stranded claim"
    refute Retained.claimed?(path)
  end

  # The coordinator's own `claim/2` skips the server when it sees no `.retained` marker, so a registry
  # check alone is racy (an open that registers just after it looks); a FRESH claim is never touched.
  #
  # 2026-12-04 review #4: the claim is a RENAME of the drop-time marker, which keeps that marker's old
  # mtime, so the fixture must be built the way production builds it. It used to `File.write!` a
  # marker (fresh mtime), which is a state production never has, and the gate on mtime passed it.
  test "a claim of a long-retained copy is still fresh: the gate reads the claim, not the retain",
       %{id: id} do
    path = fixture!("#{id}f", 1_000)
    claim_by_rename!(path)
    {:ok, %File.Stat{mtime: mtime}} = File.stat(Retained.claimed_marker(path), time: :posix)
    assert mtime < System.os_time(:second) - 3_600, "fixture: the claim kept the old retain mtime"
    {:ok, names} = File.ls(Shard.data_dir())

    Retained.reconcile(names, Shard.data_dir())
    assert Retained.stats().count == 0

    assert Retained.claimed?(path)
    refute File.exists?(Retained.marker(path))
  end

  test "a claimed copy an open currently owns is left alone", %{id: id} do
    owned_id = "#{id}t"
    path = fixture!(owned_id, 1_000)
    File.write!(Retained.claimed_marker(path), "")
    {:ok, _} = Registry.register(Fathom.ShardRegistry, owned_id, nil)
    {:ok, names} = File.ls(Shard.data_dir())

    Retained.reconcile(names, Shard.data_dir())
    assert Retained.stats().count == 0

    assert Retained.claimed?(path), "the reaper took a claim out from under a live open"
    refute File.exists?(Retained.marker(path))
  end

  # Audit 2026-11-28 #2. A discard makes the open COLD, and only a warm open settles the claim, so the
  # marker used to outlive the discarded copy and sit beside the cold-pulled file the coordinator then
  # served. A dirty death there read as a retained reopen next time: seeded clean, never re-flushed.
  test "discarding a claimed copy takes the claimed marker with it", %{id: id, path: path} do
    write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('a')"])
    drop!(id)
    assert_retained!(path)
    assert :ok = Retained.claim(id, path)
    assert Retained.claimed?(path), "fixture: the claim did not take"

    assert :ok = Retained.discard(id, path, :diverged)

    refute File.exists?(path), "the copy survived its discard"
    refute Retained.claimed?(path), "the claimed marker outlived the discarded copy"
  end

  # Audit 2026-11-30 #1. `evict_files/1` removes the marker LAST, so a kill or a failed unlink between the
  # two leaves a `.retained` marker with no `.db` beside it. `claim/2` renamed it to a claimed marker
  # anyway; the open was then COLD, only a warm open settled the claim, and the stale `.retained.open`
  # sat beside the pulled file the coordinator served and wrote. A later dirty copy then read as a
  # retained reopen: no fork check, seeded CLEAN, the acked writes dropped.
  test "a marker with no copy is a half-finished eviction: claiming it finishes it", %{
    id: id,
    path: path
  } do
    File.mkdir_p!(Path.dirname(path))
    File.write!(Retained.marker(path), "")
    File.write!(path <> ".etag", "stale")
    refute File.exists?(path), "fixture: a copy must not exist"

    assert :ok = Retained.claim(id, path)

    refute File.exists?(Retained.marker(path)), "the half-evicted marker survived the claim"
    refute Retained.claimed?(path), "the claim was made on a copy that is gone"
    refute File.exists?(path <> ".etag")
  end

  test "a stale claimed marker does not outlive a COLD open", %{id: id, path: path} do
    # The state a pre-fix claim left: a claimed marker and no copy. The open pulls (or creates) the
    # shard cold, and must not serve it with the marker beside it.
    File.mkdir_p!(Path.dirname(path))
    File.write!(Retained.claimed_marker(path), "")
    refute File.exists?(path), "fixture: a copy must not exist"

    write!(id, ["CREATE TABLE t (v TEXT)", "INSERT INTO t VALUES ('a')"])

    refute Retained.claimed?(path),
           "a claimed marker sat beside a coordinator that served the shard"
  end
end
