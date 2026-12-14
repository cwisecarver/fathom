defmodule Fathom.Shard.ColsEncodedTest do
  @moduledoc """
  The pre-built column wire form cached beside each prepared statement (expert review 2026-10-19
  #10; needs filo's `Filo.StmtResult.cols_encoded`).

  Not async: the stale-cache test drives the node-global `Fathom.Shard.SchemaGen`, like
  `schema_gen_test.exs`.

  Invariant: whatever the cache holds, the bytes on the wire (JSON and protobuf) equal what filo
  produces from `cols` alone. A stale `cols_encoded` after another stream's DDL would put the OLD
  column list on the wire over NEW-width rows, the 2026-08-26 #7 mis-mapping, through the one path
  that no longer reads `cols`.

  Each column carries its declared type. Symptom without it: a raw Django cursor got
  `'2026-06-15 05:00:00'` where stock SQLite gives `datetime(...)` (and `1` for a `bool`), because
  fathom sent `decltype: null` and the libSQL client had nothing to pick a converter by.
  """
  use ExUnit.Case, async: false

  alias Fathom.ShardExecutor
  alias Filo.{Protobuf, Stmt, StmtResult}

  defp wire(%StmtResult{} = r) do
    json = r |> StmtResult.encode(rows: :json) |> Jason.encode!()

    pb =
      r
      |> StmtResult.encode(rows: :protobuf)
      |> Protobuf.encode_stmt_result()
      |> IO.iodata_to_binary()

    {json, pb}
  end

  defp run(conn, sql), do: ShardExecutor.execute(conn, %Stmt{sql: sql, args: []})

  defp open_pair do
    shard = "colsenc_#{System.unique_integer([:positive])}"

    on_exit(fn ->
      for base <- [
            Path.join([Fathom.Shard.data_dir(), "#{shard}.db"]),
            Path.join([Fathom.Shard.Storage.Local.dir(), "#{shard}.db"])
          ],
          suffix <- ["", "-wal", "-shm"],
          do: File.rm(base <> suffix)
    end)

    {:ok, a} = ShardExecutor.open(shard)
    {:ok, b} = ShardExecutor.open(shard)

    on_exit(fn ->
      ShardExecutor.close(a)
      ShardExecutor.close(b)
    end)

    {a, b}
  end

  test "cols_encoded is set and wire bytes equal the cols-only encoding for 0/1/8 columns" do
    {a, _b} = open_pair()

    {:ok, _} =
      run(
        a,
        "CREATE TABLE w (c1 INTEGER PRIMARY KEY, c2 TEXT, c3 TEXT, c4 TEXT, c5 TEXT, c6 TEXT, c7 TEXT, c8 TEXT)"
      )

    {:ok, _} = run(a, "INSERT INTO w VALUES (1,'a','b','c','d','e','f','g')")

    for {sql, ncols} <- [
          {"SELECT c1 FROM w", 1},
          {"SELECT * FROM w", 8},
          {"SELECT * FROM w WHERE 0", 8},
          {"INSERT INTO w(c1) VALUES (2)", 0}
        ] do
      assert {:ok, %StmtResult{cols_encoded: enc} = r} = run(a, sql)
      assert %{json: _, protobuf: _} = enc, "no cols_encoded for #{sql}"
      assert length(r.cols) == ncols
      assert wire(r) == wire(%{r | cols_encoded: nil}), "wire bytes differ for #{sql}"
    end
  end

  # Symptom: after a SIBLING stream's ALTER TABLE ADD COLUMN, the re-executed cached SELECT * must
  # put the NEW columns on the wire in JSON and protobuf, via the post-step refresh path.
  test "a cached statement's wire columns follow another stream's ADD COLUMN" do
    {a, b} = open_pair()
    {:ok, _} = run(a, "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT)")
    {:ok, _} = run(a, "INSERT INTO t VALUES (1, 'hello')")

    assert {:ok, %StmtResult{cols: [_, _]} = first} = run(b, "SELECT * FROM t")
    assert wire(first) == wire(%{first | cols_encoded: nil})

    {:ok, _} = run(a, "ALTER TABLE t ADD COLUMN y TEXT DEFAULT ('0')")

    assert {:ok, %StmtResult{rows: [[1, "hello", "0"]]} = second} = run(b, "SELECT * FROM t")
    {json, pb} = wire(second)
    assert json =~ ~s("name":"y"), "JSON wire still carries the pre-ALTER column list"
    assert pb =~ "y", "protobuf wire still carries the pre-ALTER column list"
    assert {json, pb} == wire(%{second | cols_encoded: nil})

    # The refreshed entry is what the next (ordinary hit) execution splices.
    assert {:ok, %StmtResult{} = third} = run(b, "SELECT * FROM t")
    assert wire(third) == wire(%{third | cols_encoded: nil})
    assert third.cols_encoded == second.cols_encoded
  end

  @decl_select "SELECT id, dt, dd, b, n, 1 + 1 AS e FROM d"

  defp create_d(conn) do
    {:ok, _} =
      run(conn, "CREATE TABLE d (id INTEGER PRIMARY KEY, dt datetime, dd date, b bool, n)")
  end

  test "each column carries its declared type on the wire, nil for undeclared and expressions" do
    {a, _b} = open_pair()
    create_d(a)

    # Twice: the miss (probe) path and the ordinary hit must agree.
    for _ <- 1..2 do
      assert {:ok, %StmtResult{} = r} = run(a, @decl_select)

      assert r.cols == [
               %{name: "id", decltype: "INTEGER"},
               %{name: "dt", decltype: "datetime"},
               %{name: "dd", decltype: "date"},
               %{name: "b", decltype: "bool"},
               %{name: "n", decltype: nil},
               %{name: "e", decltype: nil}
             ]

      {json, _pb} = wire(r)
      assert json =~ ~s("decltype":"datetime")
      assert wire(r) == wire(%{r | cols_encoded: nil})
    end
  end

  # A column added by a sibling stream's DDL reaches the cached statement through the post-step
  # refresh, and its declared type must come with it (not nil, not a neighbour's).
  test "the refresh after another stream's ADD COLUMN carries the new column's decltype" do
    {a, b} = open_pair()
    create_d(a)

    assert {:ok, %StmtResult{cols: first}} = run(b, "SELECT * FROM d")
    assert length(first) == 5

    {:ok, _} = run(a, "ALTER TABLE d ADD COLUMN ts timestamp")

    assert {:ok, %StmtResult{} = second} = run(b, "SELECT * FROM d")
    assert List.last(second.cols) == %{name: "ts", decltype: "timestamp"}
    assert Enum.at(second.cols, 1) == %{name: "dt", decltype: "datetime"}
    assert wire(second) == wire(%{second | cols_encoded: nil})
  end

  test "describe reports declared types" do
    {a, _b} = open_pair()
    create_d(a)

    assert {:ok, %Filo.Describe{cols: [%{name: "dt", decltype: "datetime"}]}} =
             ShardExecutor.describe(a, "SELECT dt FROM d")
  end

  # The reason the refresh re-reads decltypes and not only names: Django's `_remake_table` can
  # keep a column's NAME and change its declared type. A refresh that re-read names alone would
  # still answer `date`, and the client would run the wrong converter. Column count is unchanged,
  # so nothing else in the result would look wrong.
  test "a refresh after a same-name type change carries the new decltype" do
    {a, b} = open_pair()
    {:ok, _} = run(a, "CREATE TABLE r (c date)")

    assert {:ok, %StmtResult{cols: [%{name: "c", decltype: "date"}]}} = run(b, "SELECT c FROM r")

    {:ok, _} = run(a, "DROP TABLE r")
    {:ok, _} = run(a, "CREATE TABLE r (c datetime)")

    assert {:ok, %StmtResult{cols: [%{name: "c", decltype: "datetime"}]} = r} =
             run(b, "SELECT c FROM r")

    assert wire(r) == wire(%{r | cols_encoded: nil})
  end

  # A describe hit whose schema generation moved re-prepares (`reprepare_for_describe/2`) instead
  # of taking the miss path. `b` has not stepped anything since the ALTER, so its in-memory schema
  # is stale and a describe (which never steps) used to re-prepare against it: names AND decltypes
  # came back pre-ALTER.
  test "describe after another stream's ADD COLUMN reports the new column and its decltype" do
    {a, b} = open_pair()
    create_d(a)

    assert {:ok, %Filo.Describe{cols: first}} = ShardExecutor.describe(b, "SELECT * FROM d")
    assert length(first) == 5

    {:ok, _} = run(a, "ALTER TABLE d ADD COLUMN ts timestamp")

    assert {:ok, %Filo.Describe{cols: cols}} = ShardExecutor.describe(b, "SELECT * FROM d")
    assert List.last(cols) == %{name: "ts", decltype: "timestamp"}
    assert Enum.at(cols, 1) == %{name: "dt", decltype: "datetime"}
  end

  # Symptom: after a SIBLING stream's DDL, a statement this connection had never cached (a cache
  # MISS) prepared against the connection's stale in-memory schema. `SELECT * FROM d` reported
  # five column names over six-value rows, the 2026-08-26 #7 mis-mapping through the miss path,
  # and the entry was stamped with the current schema generation, so it never refreshed: every
  # later hit repeated it.
  describe "a cache miss after another stream's DDL" do
    setup do
      {a, b} = open_pair()
      create_d(a)
      {:ok, _} = run(a, "INSERT INTO d (id) VALUES (1)")
      # b loads the five-column schema.
      {:ok, _} = run(b, "SELECT id FROM d")
      {:ok, _} = run(a, "ALTER TABLE d ADD COLUMN ts timestamp")
      %{b: b}
    end

    test "execute reports the new columns, on the miss and on the next hit", %{b: b} do
      for _ <- 1..2 do
        assert {:ok, %StmtResult{cols: cols, rows: [row]} = r} = run(b, "SELECT * FROM d")

        assert length(cols) == length(row),
               "#{length(cols)} column names over #{length(row)} values"

        assert List.last(cols) == %{name: "ts", decltype: "timestamp"}
        assert wire(r) == wire(%{r | cols_encoded: nil})
      end
    end

    test "describe reports the new columns", %{b: b} do
      assert {:ok, %Filo.Describe{cols: cols}} = ShardExecutor.describe(b, "SELECT * FROM d")
      assert length(cols) == 6
      assert List.last(cols) == %{name: "ts", decltype: "timestamp"}
    end
  end

  # Inside an open transaction a miss does NOT run the schema validator (its read would start the
  # snapshot in front of the client's first write, risking SQLITE_BUSY_SNAPSHOT); the entry is
  # stamped stale instead and the columns are re-read after the step. b's deferred BEGIN runs
  # before a's DDL, so its snapshot starts AFTER it while b's in-memory schema is still stale. This
  # pins that fallback: with the entry stamped current and no refresh, it reports five columns.
  test "a miss inside a transaction begun before a sibling's DDL reports the new columns" do
    {a, b} = open_pair()
    create_d(a)
    {:ok, _} = run(a, "INSERT INTO d (id) VALUES (1)")
    {:ok, _} = run(b, "SELECT id FROM d")
    {:ok, _} = run(b, "BEGIN")
    {:ok, _} = run(a, "ALTER TABLE d ADD COLUMN ts timestamp")

    for _ <- 1..2 do
      assert {:ok, %StmtResult{cols: cols, rows: [row]} = r} = run(b, "SELECT * FROM d")

      assert length(cols) == length(row),
             "#{length(cols)} column names over #{length(row)} values"

      assert List.last(cols) == %{name: "ts", decltype: "timestamp"}
      assert wire(r) == wire(%{r | cols_encoded: nil})
    end

    {:ok, _} = run(b, "COMMIT")
    assert {:ok, %StmtResult{cols: cols}} = run(b, "SELECT * FROM d")
    assert length(cols) == 6
  end

  # b's transaction takes its snapshot BEFORE a's DDL commits (WAL lets the writer proceed), so a
  # statement b first runs inside it compiles, steps and reports the OLD five columns, correctly
  # for that snapshot. Symptom this pins: the post-step refresh stamped those columns with the
  # CURRENT generation, so after COMMIT the next execution took the plain hit path and reported
  # five names while the statement, recompiled at step, returned six values. Never refreshed.
  test "columns read inside a snapshot older than a sibling's DDL are not trusted after it" do
    {a, b} = open_pair()
    create_d(a)
    {:ok, _} = run(a, "INSERT INTO d (id) VALUES (1)")

    {:ok, _} = run(b, "BEGIN")
    {:ok, _} = run(b, "SELECT id FROM d")
    {:ok, _} = run(a, "ALTER TABLE d ADD COLUMN ts timestamp")

    assert {:ok, %StmtResult{cols: in_txn, rows: [row]}} = run(b, "SELECT * FROM d")
    assert length(in_txn) == 5 and length(row) == 5, "the snapshot did not predate the ALTER"
    {:ok, _} = run(b, "COMMIT")

    for _ <- 1..2 do
      assert {:ok, %StmtResult{cols: cols, rows: [row]} = r} = run(b, "SELECT * FROM d")

      assert length(cols) == length(row),
             "#{length(cols)} column names over #{length(row)} values"

      assert List.last(cols) == %{name: "ts", decltype: "timestamp"}
      assert wire(r) == wire(%{r | cols_encoded: nil})
    end
  end

  test "without the extension every decltype is nil and the query still answers" do
    Fathom.Test.Env.put!(:sqlite_extension, false)
    {a, _b} = open_pair()
    create_d(a)

    assert {:ok, %StmtResult{cols: cols} = r} = run(a, @decl_select)
    assert Enum.map(cols, & &1.name) == ~w(id dt dd b n e)
    assert Enum.all?(cols, &(&1.decltype == nil))
    assert wire(r) == wire(%{r | cols_encoded: nil})
  end
end
