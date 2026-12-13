defmodule Fathom.ShardExecutor do
  @moduledoc """
  A `Filo.Executor` over Fathom's shards. Filo owns the Hrana protocol (the wire,
  batons, streams, both transports); this module gives each Hrana stream its own
  SQLite connection to the right shard's database file.

  The handle is `{coordinator_pid, ref, connection}` — one SQLite connection per
  stream, so per-stream transactions are isolated, and the `ref` tracks the
  checkout so the shard coordinator knows the connection is in use (it won't flush
  to storage / idle-stop until every connection is checked back in). `close/1`
  closes the connection and checks it in.
  """
  @behaviour Filo.Executor

  require Logger

  alias Fathom.HranaAuth
  alias Fathom.Migrator.Capture
  alias Fathom.Migrator.PostMigrate
  alias Fathom.Shard
  alias Fathom.Shard.Connection
  alias Fathom.Shard.Replication.QuorumFence
  alias Fathom.Shard.Replication.Session
  alias Fathom.Shard.Replication.WalSync
  alias Fathom.Shard.WriteFence
  alias Fathom.Shards
  alias Filo.{Describe, Error, Stmt, StmtResult}

  # The behaviour's required 1-arity open; the real open is open/2. It carries NO auth context, so
  # it can neither honour a :ro scope nor re-check a revoked token (token_version would be nil, so
  # version_current?/2 passes unconditionally). On an auth-REQUIRED fleet that is a
  # scope-escalation + revocation bypass the moment the wire ever reaches it, so it fails closed:
  # every authenticated stream arrives through open/2 with its {scope, version} context, and
  # internal trusted callers (migration, rpo, harnesses) pass an explicit `:trusted` context to
  # open/2. When auth is DISABLED the network is the trust boundary (same posture as the
  # unauthenticated replication port), so the historical full-access default stands
  # (expert review 2026-08-31 #9).
  @impl true
  def open(shard_id) do
    if auth_required?() do
      {:error,
       %Error{
         message: "no authentication context; open through the authorized wire path",
         code: "FILO_NO_AUTH_CONTEXT",
         status: 401
       }}
    else
      open(shard_id, :trusted)
    end
  end

  @impl true
  # No shard could be resolved for the request (no subdomain, override off, and no configured
  # default — the prod fail-closed posture, finding #26). Refuse rather than commingle the caller
  # into a shared default shard. A 400 status so Filo's HTTP pipeline surfaces it as a client error.
  def open(nil, _context),
    do: {:error, %Error{message: "no shard specified", code: "FILO_NO_SHARD", status: 400}}

  # `context` is the token's scope (:rw/:ro, #24), which Filo threads from HranaAuth.authorize/2
  # as the connection's authenticated context (Filo.Executor.open/2). This replaced a process-dict
  # side-channel that silently failed across the HTTP request→stream process hop (a `ro` token then
  # got full write access) and leaked on the 2nd WS stream of one connection — audit #3.
  def open(shard_id, context) do
    # Normalize (validate + downcase) at this trust boundary so the handle's id — which drives the
    # write counter, template-capture check, and load counters — matches the registry key / file /
    # S3 key that Shards.checkout uses (finding #19). Build the handle from the canonical id.
    case Fathom.ShardId.cast(shard_id) do
      {:ok, id} ->
        {scope, token_version} = context_of(context)

        # A stream open is a statement-grade event: it takes a checkout (and may cold-pull and take the
        # lease) on the shard, and an `open_stream` rides the context captured at the WebSocket hello.
        # `authorize/2` checked the token once, then every STATEMENT re-checks expiry and the
        # revocation floor, but the open itself did not, so a revoked or expired token on a live socket
        # could keep opening streams and fill `:max_checkouts_per_shard` (audit 2026-11-22 #10). Same
        # two cache-only reads the per-statement check uses; a context-less open (`nil`) passes.
        case token_denied(id, token_version) do
          nil -> do_open(id, scope, token_version)
          denied -> {:error, denied}
        end

      :error ->
        {:error, open_error(:invalid_shard_id)}
    end
  end

  defp token_denied(shard_id, token_version) do
    cond do
      HranaAuth.expired?(token_version) ->
        token_expired(shard_id)

      not HranaAuth.version_current?(shard_id, token_version) ->
        %Error{
          message: "the token for shard \"#{shard_id}\" has been revoked",
          code: "FILO_UNAUTHORIZED",
          status: 401
        }

      true ->
        nil
    end
  end

  # The authorize context is HranaAuth's scope atom. Anything else — nil (a bare `:ok` / no
  # authorize callback) or an unexpected term — is the safe default: full access is only granted
  # by the absence of a restriction, and `:ro` is the only restriction, only ever set explicitly.
  # The context is `{scope, token_version}` from HranaAuth.authorize/2 (expert review 2026-08-20
  # #22 added the version). Older shapes — a bare scope atom, `nil` from a plain `:ok`, an internal
  # caller with no auth context — degrade to full access with no version, i.e. no floor re-check.
  # An explicit internal-caller marker (migration, rpo, harnesses): full :rw, no revocation floor,
  # regardless of the auth posture. Named rather than relying on the catch-all so the trust is
  # visible at the call site and cannot be conjured by an unexpected wire value (expert review #9).
  defp context_of(:trusted), do: {:rw, nil}
  defp context_of({scope, version}), do: {scope_of(scope), version}
  defp context_of(other), do: {scope_of(other), nil}

  defp scope_of(:ro), do: :ro
  defp scope_of(_), do: :rw

  # 401 with its OWN code, so a client can tell "get a fresh token and reconnect" from a revoke.
  defp token_expired(shard_id) do
    %Error{
      message: "the token for shard \"#{shard_id}\" has expired; reconnect with a fresh one",
      code: "FILO_TOKEN_EXPIRED",
      status: 401
    }
  end

  defp auth_required?, do: Application.get_env(:fathom, :hrana_auth, :disabled) == :required

  defp do_open(shard_id, scope, token_version) do
    case Shards.checkout(shard_id, scope) do
      {:ok, pid, ref, path, reuse} ->
        # THE one connection in fathom that runs SQL fathom did not author, so it is the one
        # that gets the restricted handle: ATTACH/DETACH denied at the SQLite authorizer, and a
        # genuinely read-only handle for a `:ro` token (expert review 2026-08-01 #1, #7).
        # Everything else — the coordinator's VACUUM INTO snapshot, the migration replay, the
        # harnesses — opens unrestricted, which is required: the authorizer also blocks
        # VACUUM INTO. See Fathom.Shard.Connection.maybe_authorizer/3.
        #
        # `reuse` is `:open` unless connection pooling handed back a warm handle for this scope
        # (docs/pooling-spike-plan.md); `obtain_conn/3` resets a reused one and falls back to a fresh
        # open if it will not reset cleanly, so a request never serves on a half-reset handle.
        # The template check casts the configured template id; resolve it ONCE for both the open
        # options and the stream options (expert review 2026-10-19 #22).
        template? = template?(shard_id)

        # DEFERRED WAL SYNC (expert review 2026-10-21 #7, off by default): decided ONCE per stream
        # and carried both to the handle (NORMAL vs FULL) and to the stream opts, so the ack path
        # below knows exactly which handles need the deferred fdatasync before an ack.
        deferred? = scope == :rw and WalSync.deferred?()

        case obtain_conn(reuse, path, scope, open_opts(scope, template?, deferred?)) do
          {:ok, conn} ->
            # The scope rides the handle so execute/2 can enforce read-only across baton-resumes
            # and every stream on the connection.
            {:ok,
             {pid, ref, conn, shard_id, scope, token_version, stream_opts(template?, deferred?)}}

          {:error, reason} ->
            Shard.checkin(pid, ref)
            {:error, open_error(reason)}
        end

      {:error, reason} ->
        {:error, open_error(reason)}
    end
  end

  # A reused pooled handle is reset for the new stream; if it will not reset cleanly it is discarded
  # (closed) and a fresh one opened — never served half-reset. `:open` is the fresh-open path, byte
  # for byte what the non-pooled executor did.
  #
  # The handle may carry its previous stream's prepared statements (perf review 2026-10-14 #10);
  # they are adopted into THIS stream only after the reset succeeds, and released with the handle if
  # it does not.
  defp obtain_conn({:reuse, {conn, cache} = handle}, path, _scope, opts) do
    case Connection.reset_for_reuse(conn, opts[:scope], opts) do
      :ok ->
        Connection.adopt_statements(conn, cache)
        {:ok, conn}

      {:error, _reason} ->
        Connection.close_pooled(handle)
        Connection.open(path, opts)
    end
  end

  defp obtain_conn({:reuse, conn}, path, _scope, opts) do
    case Connection.reset_for_reuse(conn, opts[:scope], opts) do
      :ok ->
        {:ok, conn}

      {:error, _reason} ->
        Connection.close(conn)
        Connection.open(path, opts)
    end
  end

  defp obtain_conn(:open, path, _scope, opts), do: Connection.open(path, opts)

  # Open options for a tenant handle. `block_user_version?` (expert review 2026-10-10 #15): under
  # `:block_tenant_ddl`, a non-template shard's engine PRAGMA authorizer must not allow
  # `user_version` assignment — the text gate (`user_version_write?/1`) only fires when the
  # statement starts with "pragma". Resolved once at open, like `stream_opts/1`; a pooled handle
  # keeps its open-time value (the guard is set-once per connection).
  defp open_opts(scope, template?, deferred?) do
    [
      tenant?: true,
      scope: scope,
      block_user_version?: block_tenant_ddl?() and not template?,
      deferred_sync?: deferred?
    ]
  end

  @impl true
  def execute({_pid, _ref, _conn, shard_id, _scope, _ver, _opts} = handle, %Stmt{} = stmt) do
    do_execute(handle, stmt)
  rescue
    # A statement must never crash the Hrana stream: exqlite/bind/result-mapping can raise
    # (connection.ex only rescues ArgumentError), so convert any raise at the executor
    # boundary to a protocol error the client can see and the stream survives (finding #25).
    # The tenant gets a fixed message: the exception text carries module internals, paths and
    # pids (expert review 2026-10-13 #23). The detail goes to the server log.
    e ->
      # Rate-limited per node (expert review 2026-11-07 #69): a tenant that finds one raising input
      # could otherwise write a log line per request, node-wide. The first of each window is
      # logged, and the next window's first carries how many were suppressed.
      log_limited(:execute_raised, shard_id, fn ->
        "execute raised: #{Exception.message(e)}"
      end)

      {:error, %Error{message: "internal error executing statement", code: "SQLITE_ERROR"}}
  catch
    :exit, reason ->
      log_limited(:execute_exited, shard_id, fn -> "execute exited: #{inspect(reason)}" end)
      {:error, %Error{message: "shard connection unavailable", code: "SQLITE_ERROR"}}
  end

  defp log_limited(key, shard_id, message_fun) do
    case Fathom.LogLimiter.check(key) do
      :log ->
        Logger.warning("shard #{shard_id} #{message_fun.()}")

      {:log, suppressed} ->
        Logger.warning(
          "shard #{shard_id} #{message_fun.()} " <>
            "(#{suppressed} similar warnings suppressed in the previous second)"
        )

      :suppress ->
        :ok
    end
  end

  defp do_execute(
         {pid, _ref, conn, shard_id, scope, token_version, opts} = handle,
         %Stmt{sql: sql} = stmt
       ) do
    # Classify the statement ONCE — dml?/ddl? each slice+downcase the statement head, and the old
    # shape recomputed them up to 3× per statement (twice in this cond, again in to_stmt_result).
    #
    # The statement HEAD is computed once here (expert review 2026-10-17 #11) and handed to every
    # pure-prefix classifier below; each used to re-run `lead/2` (strip + slice + Unicode downcase)
    # ~15-20 times per statement. `head/1` is the single normaliser's only consumer.
    head = head(sql)
    dml? = dml?(head)
    ddl? = ddl?(head)
    write? = dml? or ddl?
    note_session_state(conn, sql, head)
    # ONE ETS read for both fence clauses below (expert review 2026-10-20 #35); it used to be two.
    fenced? = WriteFence.fenced?(shard_id)

    cond do
      # Statements no tenant may run, regardless of scope or config (expert review 2026-08-01
      # #1/#8). Checked first so it cannot be reached around. The SQLite authorizer on the
      # tenant handle is the real enforcement — this branch exists to return a *diagnosable*
      # error code instead of a bare "not authorized"/"authorization denied" from the engine,
      # and to cover the pragma names the authorizer cannot express per-name.
      blocked = blocked_statement(sql, head) ->
        {:error, blocked}

      # A read-only token (#24) may only read: refuse any write (DML or DDL) with a distinct 403 so
      # export/analytics/BI credentials can't mutate a tenant. Checked before DDL-block/run so a `ro`
      # token is refused even where a full token would be allowed.
      #
      # This is now DEFENCE IN DEPTH, not the enforcement: a `:ro` stream's handle is opened
      # `mode: :readonly`, so SQLite refuses the write even when this leading-keyword test
      # misses it (a `/* */` prefix, a CTE-prefixed DML, a durable PRAGMA — all verified
      # bypasses before #7).
      scope == :ro and write? ->
        {:error,
         %Error{message: "read-only token cannot write", code: "FILO_READONLY", status: 403}}

      denied = lifecycle_denied(shard_id) ->
        {:error, denied}

      # The write circuit-breaker (expert review 2026-07-19 #3): this node's heartbeat has been
      # not-valid long enough (> ttl + steal_margin) that a peer may already have stolen the shard,
      # so a write ACKed here would be quarantined on partition-heal. Refuse writes with a retryable
      # 503 while READS still serve from the local copy (the flag is set only for provably-stealable
      # shards, and only when :fence_writes_when_stealable is on — default prod). Lock-free ETS read,
      # only on writes.
      # THE TOKEN'S REVOCATION FLOOR, RE-CHECKED PER STATEMENT (expert review 2026-08-20 #22).
      #
      # `HranaAuth.authorize/2` runs exactly ONCE per Hrana WebSocket, at `hello`. Every later
      # `open_stream` reuses the stashed context, `Filo.Socket` has no idle timeout and no maximum
      # connection lifetime, and a django-libsql stream lives for hours between requests. So a
      # revoke — the compromise-response path, documented as IMMEDIATE — stopped only NEW
      # connections: an attacker holding a stolen token's socket kept reading and writing
      # indefinitely while every dashboard and ledger row said the credential was revoked. It also
      # defeated `:hrana_token_max_age`, which prod refuses to boot without: that bounds how long a
      # stolen token can START a session, never how long one runs.
      #
      # Reads AND writes, because a revoked credential must not keep reading a tenant's data
      # either — unlike the write fence below, which is about durability and deliberately lets
      # reads through. Cache-only, so this never reaches Postgres; an unknown floor allows, since
      # `authorize/2` already did the authoritative check when the connection opened.
      # Expiry, per statement, beside the revocation floor (expert review 2026-09-29 #23):
      # `max_age` was only ever checked at `authorize/2`, once per WebSocket / baton chain.
      HranaAuth.expired?(token_version) ->
        {:error, token_expired(shard_id)}

      not HranaAuth.version_current?(shard_id, token_version) ->
        {:error,
         %Error{
           message: "the token for shard \"#{shard_id}\" has been revoked",
           code: "FILO_UNAUTHORIZED",
           status: 401
         }}

      # `write_candidate?/1`, NOT `write?` (expert review 2026-08-26 #1). See its definition for
      # why the fence needs a wider, fail-closed predicate than the one driving `read_only?`.
      # Cheap ETS membership first, the head test only when fenced (expert review 2026-10-17 #11).
      fenced? and write_candidate?(head) ->
        {:error,
         %Error{
           message:
             "shard \"#{shard_id}\" lease is stale on this node (storage unreachable); retry",
           code: "FILO_STALE_LEASE",
           status: 503
         }}

      # A COMMIT/END/RELEASE that FINALIZES writes accepted earlier in this transaction is refused
      # on a fenced shard too (expert review 2026-09-05 #29). `@read_shaped` exempts commit
      # boundaries from `write_candidate?/1` on the reasoning that the STEALABLE fence already
      # refused the individual DML — but on the TERMINATE fence (the `conns > 0` terminate clause
      # publishing `WriteFence.fence/1`) those DML were accepted while the coordinator was healthy,
      # and letting the COMMIT land after `snapshot_and_upload/1` took its consistent read ACKs a
      # write the released object never contains — lost the moment the tenant is routed to a peer on
      # the deploy. `txn_wrote?/1` is exactly what distinguishes the two fences: on the stealable
      # fence the refused DML set nothing, so it is false and the COMMIT still passes (nothing to
      # un-ACK, no client wedged); on the terminate fence it is true. ROLLBACK is
      # `commit_boundary?`-false and left alone, so the stream's teardown can still abandon the
      # transaction and the client retries against the successor with nothing acknowledged.
      fenced? and commit_boundary?(head) and txn_wrote?(conn) ->
        {:error,
         %Error{
           message:
             "shard \"#{shard_id}\" lease is stale on this node (terminating); retry the transaction",
           code: "FILO_STALE_LEASE",
           status: 503
         }}

      # Block client-issued DDL on a tenant shard when strict mode is on (expert review 2026-07-14
      # #7): a direct `manage.py migrate` against a tenant advances its schema + `django_migrations`
      # while fathom's three-place version stamp stays at 0, so the shard then reads as a laggard, the
      # engine replays the captured chain onto the already-migrated file, hits "already exists", and
      # quarantines the tenant. Refuse loudly at the client instead — schema evolution goes through the
      # template + migration engine, never a direct tenant migrate. The template (the capture source)
      # is exempt, and the engine's own replay uses `Connection` directly (not this Hrana path), so
      # neither is affected. Off by default (`:block_tenant_ddl`); enable in prod to enforce the model.
      opts.block_ddl? and not opts.template? and ddl? ->
        {:error,
         %Error{
           message:
             "schema changes must go through the migration engine on the template shard, not a " <>
               "direct migrate on tenant \"#{shard_id}\"",
           code: "FILO_DDL_BLOCKED",
           status: 400
         }}

      # `PRAGMA user_version = N` is fathom's OWN O(1) schema-version gate AND the migrator's
      # crash-forward signal (expert review 2026-09-05 #21). It stays in @tenant_pragma_allow because
      # stamping it is a documented, durability-tested capability — but a :rw tenant setting it can
      # forge its convergence state (stamp itself to HEAD with no DDL, so `converged` counts it done
      # while its app fails) or force its own quarantine (`ahead_of_target` ×5). It is not DDL, so
      # `:block_tenant_ddl` — the lever that already routes schema evolution through the migration
      # engine — did not cover it. Gate the ASSIGNMENT behind the same lever (the bare READ stays
      # allowed, and the template is exempt as the migration source), so a fleet that locks DDL down
      # has also locked the stamp.
      opts.block_ddl? and not opts.template? and user_version_write?(sql, head) ->
        {:error,
         %Error{
           message:
             "PRAGMA user_version cannot be set on tenant \"#{shard_id}\"; the schema-version " <>
               "stamp is advanced by the migration engine, not a direct tenant write",
           code: "FILO_PRAGMA_BLOCKED",
           status: 403
         }}

      # The migration capture on the template records positional args only; replaying a named
      # statement from it would bind nothing. Refuse loudly rather than capture a broken chain
      # (expert review 2026-10-20 #10).
      opts.template? and stmt.named_args != [] ->
        {:error,
         %Error{
           message: "named_args are not supported on the template shard (migration capture)",
           code: "FILO_NAMED_ARGS_UNSUPPORTED",
           status: 400
         }}

      # ONE STATEMENT PER `execute` (expert review 2026-11-07 #19). `sqlite3_prepare_v3` compiles the
      # first statement and hands back the tail, and exqlite discards it, so `"INSERT …; INSERT …"`
      # used to run one insert and answer success. The gates above look only at statement 1 as well,
      # so this is refusal of a dropped tail, not a bypass fix. sqld refuses the same string; the
      # multi-statement request is `sequence`. Checked after every gate so a blocked statement keeps
      # reporting its own error, and before the quorum round so a refusal never waits on one. The
      # hot path pays one `:binary.match` for the `;` byte; only a string containing one is scanned.
      multiple_statements?(sql) ->
        multiple_statements_error()

      # Last, because it may wait a replication round: every cheaper refusal above wins first.
      # ROLLBACK (either form) reads nothing and must stay possible, or a client is stuck inside a
      # transaction it is trying to abandon (the same exemption as the write fence above).
      refusal =
          not String.starts_with?(head, "rollback") and confirm_quorum(shard_id, pid, opts) ->
        {:error, refusal}

      true ->
        run_statement(handle, stmt, head, dml?, ddl?)
    end
  end

  # Jepsen finding 7 (2026-10-25): a commit that failed its quorum is still visible locally, so a
  # read here could return a value that vanishes if another node takes the shard over. Before any
  # statement on a shard holding such a commit, run one more quorum round (it ships everything
  # committed so far); serve only once that round succeeds. Reads too: the hazard IS the read.
  # One ETS lookup per statement on a healthy shard. See `QuorumFence` for the gen rule.
  defp confirm_quorum(shard_id, pid, opts) do
    case QuorumFence.marked(shard_id) do
      nil ->
        nil

      gen ->
        sync? = deferred_sync?(opts)

        case Session.commit(shard_id, Shard.db_path(shard_id) <> "-wal", pid, sync: sync?) do
          :ok ->
            QuorumFence.clear(shard_id, gen)
            nil

          {:error, reason} ->
            no_quorum_error(shard_id, reason)
        end
    end
  end

  # A failure to set the cap is logged, not fatal: refusing every DDL because one pragma could not be
  # set would turn a defence into an outage, and the statement it guards is still size-bounded per
  # statement by the deadline.
  defp cap_temp(conn) do
    case Connection.cap_temp(conn) do
      :ok -> :ok
      {:error, reason} -> Logger.warning("could not cap the TEMP schema: #{inspect(reason)}")
    end
  end

  defp run_statement(
         {pid, _ref, conn, shard_id, _scope, _ver, opts},
         %Stmt{sql: sql, args: args, named_args: named_args},
         head,
         dml?,
         ddl?
       ) do
    # Hrana `named_args` (expert review 2026-10-20 #10) are bound by name in `Connection.query`;
    # the common positional-only statement keeps the plain list.
    bind = if named_args == [], do: args, else: {args, named_args}
    started = System.monotonic_time()
    schema_before = if ddl?, do: schema_version(conn)

    # Every TEMP table, index, view and trigger is born from a CREATE, so the temp schema is capped
    # before any DDL and never for anything else (expert review 2026-10-08 #9; why not at open:
    # `Connection.cap_temp/1`).
    if ddl?, do: cap_temp(conn)

    read? = read_verb?(head)

    # A CTE-prefixed `WITH … INSERT/UPDATE/DELETE` is DML, but the leading-keyword `dml?/1` cannot
    # see it (expert review 2026-11-07 #68): it counted as a read, so a `… RETURNING` reported 0
    # affected rows and no rowid while SQLite changed N. Decided by the CTE's MAIN verb, NOT by
    # `changes > 0` as the review suggested: `sqlite3_changes()` is inherited across statements, so
    # a read-only `WITH … SELECT` right after a write would report that write's count (the 2026-07-14
    # #42 defect from the other side). Evaluated only for a `with` head, after every gate, so it is
    # off the path of every other statement.
    dml? = dml? or (not read? and cte_dml?(sql, head))

    # Expert review 2026-10-20-2027 #1: a transaction-control statement has no counters of its own;
    # `Connection.query` skips both getters for it (see `txn_control?/1`). Expert review 2026-11-07
    # #68: so does DDL / ANALYZE / REINDEX. SQLite resets `sqlite3_changes()` / `last_insert_rowid()`
    # for none of them, so `CREATE INDEX` after a 5-row INSERT reported 5 affected rows and the
    # previous rowid. This flag only feeds the counters: durability is decided by `wrote?/4` from the
    # statement text, and DDL is still classified a write there.
    control? = not dml? and not read? and (ddl? or txn_control?(head) or maintenance?(head))
    # Read once per statement and shared with `maybe_replicate/6`: no extra `get_env`. With
    # replication ON a DML statement also needs the autocommit flag right after the step, which
    # `Connection.query` can return in the same dispatch as changes + rowid (expert review
    # 2026-10-17 #6).
    repl_on? = Session.enabled?()

    case Connection.query(conn, sql, bind,
           dml?: dml?,
           read?: read?,
           control?: control?,
           deadline: true,
           tag_blobs: true,
           # Named for every statement the pre-statement fence would refuse (`write_candidate?/1`), so a
           # DDL or maintenance statement that waits on a BUSY is re-checked too (2026-12-04 review #5).
           fence_shard: if(write_candidate?(head), do: shard_id),
           conn_state?: repl_on? and (dml? or commit_boundary?(head))
         ) do
      {:ok, result} ->
        # A write bumps the shard's write counter so the periodic durability flush knows local
        # holds un-flushed changes; a read-only shard stays clean and skips the upload (the
        # durability-flush storm fix). Lock-free ETS from this stream process — no per-write cast
        # to the coordinator (finding #27). Also bump on the COMMIT/END boundary: a periodic flush
        # landing mid-transaction captures WriteCounter (which already counts the in-flight
        # INSERTs) but its VACUUM INTO snapshot — on a separate connection — excludes the
        # uncommitted rows and then advances the watermark past them. In the common case the COMMIT
        # inherits the last data statement's changes()>0 so wrote?/2 already re-bumps; but if the
        # transaction's last data statement modified 0 rows (a no-op UPDATE/DELETE) changes() is 0
        # and wrote?/2 is false, so an idle drop_clean could delete a committed row that never
        # reached storage. Bumping on the commit boundary re-dirties the shard so the next flush
        # re-snapshots the now-committed data. Over-counting is the safe direction (an extra flush,
        # never lost data).
        # Expert review 2026-07-24 #3: the commit-boundary bump used to be UNCONDITIONAL, so a
        # transaction in which nothing wrote still dirtied the shard. Django's ATOMIC_REQUESTS (and
        # any transaction.atomic() around a read view) wraps reads in BEGIN…COMMIT, so a purely
        # read-only tenant was dirty at every tick and paid a full VACUUM INTO + full-object PUT
        # every :shard_flush_interval_ms — defeating the write-gated flush ("PUTs track writes, not
        # open-shard count"). Gate it on whether this connection actually wrote since BEGIN. The
        # race the unconditional bump existed for is untouched: it needs an in-flight write, which
        # sets the flag. A transaction with no write has nothing uncommitted to lose.
        wrote? = wrote?(result, sql, head, read?)

        if wrote? or (commit_boundary?(head) and txn_wrote?(conn)) do
          Fathom.Shard.WriteCounter.bump(shard_id)
          # Tell the coordinator once per checkout that this stream has written (expert review
          # 2026-08-01 #42). A served-but-clean shard polls at a reduced flush cadence; this is
          # the clean→dirty edge that restores the full rate. Guarded by a process-dictionary
          # flag — the same single-owner-connection idiom as the statement cache — so a
          # write-heavy stream sends exactly one message, not one per statement.
          signal_dirty_once(pid, conn)
        end

        # A2 quorum replication (off unless :replication_enabled). Computed BEFORE
        # track_txn_write/3, which clears the in-transaction flag this decision reads.
        repl =
          maybe_replicate(
            shard_id,
            pid,
            conn,
            head,
            wrote?,
            repl_on?,
            result.autocommit?,
            deferred_sync?(opts)
          )

        track_txn_write(conn, sql, head, wrote?)

        # On the reserved template shard, feed each successful statement to the
        # migration capture so a Django migrate becomes a fleet version.
        # prepare_v2 recompiles a cached statement on a schema change, so the STATEMENT stays
        # valid — but the column list now cached beside it does not (review 2026-07-24 #17). Drop
        # the cache on DDL so a later `SELECT *` cannot report pre-ALTER columns for post-ALTER
        # rows. Off the hot path: only DDL pays it, and fathom blocks client DDL on tenant shards
        # entirely when :block_tenant_ddl is on.
        if ddl? do
          # Purge THIS connection's cache, and tell every OTHER connection on this node that its
          # cached column lists may be stale (expert review 2026-08-26 #7). The local purge alone
          # was the 2026-07-24 #17 fix; it cannot see a sibling stream on the same shard, whose
          # cached `SELECT *` then reports the pre-DDL column names against post-DDL rows.
          Connection.purge_statements(conn)

          # ONLY WHEN THE MAIN SCHEMA ACTUALLY MOVED (expert review 2026-10-01 perf #9). The
          # generation is node-global, so a bump makes every cached statement of every tenant on
          # the node re-prepare. `ddl?/1` matches by leading keyword, so a no-op
          # `CREATE TABLE IF NOT EXISTS` and a connection-local `CREATE TEMP TABLE` (neither
          # visible to any other connection) used to bump it too, and frameworks issue both on
          # every boot or request. `PRAGMA schema_version` is SQLite's own counter of main-schema
          # changes; a read failure on either side counts as "moved", the safe direction.
          case schema_version(conn) do
            v when is_integer(v) and v == schema_before -> :ok
            _ -> bump_schema_gen(conn)
          end
        else
          bump_if_ddl_transaction_ended(conn)
        end

        capture(opts.template?, conn, sql, args)
        stmt_result = to_stmt_result(result, dml?)
        latency = System.monotonic_time() - started

        # Per-shard load + tail latency: the "which shard is hot / slow" signals for the
        # rebalancer. Lock-free ETS bumps, riding one :shard_load gate check here (the two
        # modules each re-reading the same key was a doubled env lookup on every query —
        # review 2026-07-23 #7). ShardLatency's per-shard ETS histogram is deliberately NOT a
        # metric tag (a per-shard Prometheus label is cardinality death); the read API is the
        # interface.
        if Fathom.ShardLoad.enabled?() do
          Fathom.ShardLoad.record_query(
            shard_id,
            stmt_result.rows_read,
            stmt_result.rows_written
          )

          Fathom.ShardLatency.record(shard_id, latency)
        end

        # Node-wide query latency for the metrics layer (Prometheus distribution / the dashboard's
        # latency chart). Deliberately UN-tagged, for the same cardinality reason. On success only,
        # matching the cold_open convention. A no-op when no reporter is attached.
        :telemetry.execute([:fathom, :shard, :query], %{duration: latency}, %{})

        # The client's success is gated on the follower quorum. The local commit ALREADY happened
        # — SQLite committed before the WAL could be read and there is no un-commit — so this
        # reports an error for a write that is durable locally and will still reach S3. That is
        # deliberate: the client asked for a quorum-durable write and did not get one. See
        # Fathom.Shard.Replication.Session on the at-least-once hazard that follows.
        case repl do
          :ok -> {:ok, stmt_result}
          {:error, reason} -> {:error, no_quorum_error(shard_id, reason)}
        end

      # Per-query resource bounds (expert review 2026-07-14 #26) — distinct, non-SQLITE codes so a
      # client can tell "my query was too expensive" from an ordinary SQL error.
      # A write that queued behind the lock and found the shard fenced meanwhile (audit 2026-12-01 #29):
      # the same refusal the pre-statement check gives, so the client retries on the successor.
      {:error, :fenced} ->
        {:error,
         %Error{
           message: "shard \"#{shard_id}\" lease is stale on this node (terminating); retry",
           code: "FILO_STALE_LEASE",
           status: 503
         }}

      {:error, :query_timeout} ->
        query_error(:timeout)

        {:error,
         %Error{
           message: "query exceeded the statement timeout",
           code: "FILO_QUERY_TIMEOUT",
           status: 503
         }}

      {:error, {:too_many_rows, cap}} ->
        query_error(:too_large)

        # THE ERROR RETURN IS NOT "NOTHING COMMITTED" (expert review 2026-11-07 #5). The cap trips
        # AFTER SQLite performed an `INSERT/UPDATE/DELETE … RETURNING` in full on the first step,
        # and `Connection`'s `reset_if_abandoned` then `sqlite3_reset`s the statement, which in
        # autocommit COMMITS it (probe: capped 10-row `INSERT … RETURNING`, reset, `changes` = 10,
        # `count(*)` = 10). The client is told FILO_RESULT_TOO_LARGE for a write that is locally
        # committed and visible; without the success-branch bookkeeping the shard stayed "clean" and
        # the idle drop deleted it. Inside an open transaction the rows are pending in that
        # transaction and `account_failed_write/7` marks the transaction as having written.
        #
        # Why this is accounting and not a SAVEPOINT rollback: the ROLLBACK TO alternative IS legal
        # (probed 2026-11-07: `ROLLBACK TO` over an un-reset RETURNING step succeeds and the rows
        # vanish), but it would wrap every capped DML in two extra statements and move the commit
        # from the step to the RELEASE, so it is a semantic change to the hot path that this fix does
        # not need. Not `read?` (select/values/explain) because those cannot have mutated anything.
        unless read?, do: account_failed_write(pid, conn, shard_id, sql, head, repl_on?, opts)

        {:error,
         %Error{
           message: "result exceeded the #{cap}-row cap",
           code: "FILO_RESULT_TOO_LARGE",
           status: 400
         }}

      {:error, {:non_finite_real, cols}} ->
        query_error(:sql_error)

        # The cell raised while the NIF built the row, after SQLite had stepped the statement: a DML
        # `RETURNING` has already performed (and, on the reset, committed) its write. Same accounting
        # as the row cap above.
        unless read?, do: account_failed_write(pid, conn, shard_id, sql, head, repl_on?, opts)

        {:error,
         %Error{
           message:
             "a result column holds a non-finite REAL (Infinity), which cannot be returned " <>
               "(Hrana carries no Infinity); result columns: #{Enum.join(cols, ", ")}",
           code: "FILO_NON_FINITE_REAL",
           status: 400
         }}

      {:error, {:bind_out_of_range, which}} ->
        query_error(:sql_error)

        {:error,
         %Error{
           message:
             "integer value for #{which} is outside SQLite's signed 64-bit INTEGER range " <>
               "(-9223372036854775808..9223372036854775807)",
           code: "FILO_BIND_OUT_OF_RANGE",
           status: 400
         }}

      {:error, reason} ->
        query_error(if(reason == :busy, do: :busy, else: :sql_error))
        {:error, %Error{message: reason_to_string(reason), code: sqlite_code(reason)}}
    end
  end

  # Failure-branch-only counter: statement failures by bounded class (never shard_id). No work is
  # added to the success path.
  defp query_error(class),
    do: :telemetry.execute([:fathom, :shard, :query, :error], %{count: 1}, %{class: class})

  # The error-return counterpart of the success branch's bookkeeping, for a statement that MAY have
  # written although it reports an error (expert review 2026-11-07 #5): bump the WriteCounter (the
  # idle drop deletes a "clean" shard's local copy), tell the coordinator, SHIP what committed
  # (under A2 `QuorumFence.mark` alone only makes the NEXT statement run a round, and a failed
  # statement may be the last one; a failed round still fences via `mark_if_unconfirmed/2`), and
  # record the write against the open transaction. Over-counting is the documented safe direction.
  #
  # The shipping result is dropped: the client is already being told about the primary error, and a
  # failed round has fenced the shard for the next statement.
  defp account_failed_write(pid, conn, shard_id, sql, head, repl_on?, opts) do
    Fathom.Shard.WriteCounter.bump(shard_id)
    signal_dirty_once(pid, conn)
    _ = maybe_replicate(shard_id, pid, conn, head, true, repl_on?, nil, deferred_sync?(opts))
    track_txn_write(conn, sql, head, true)
  end

  # Did this statement change the shard file? Check `num_changes` FIRST: an
  # `INSERT/UPDATE/DELETE ... RETURNING` returns columns *and* mutates rows, so the old
  # columns-first test classified every RETURNING write as a read — the shard stayed
  # clean, dropped its only local copy on idle, and silently lost the rows (Django emits
  # `... RETURNING "id"` on every insert). A row-returning read (SELECT) reports 0 changes
  # so it still classifies clean; a no-column, no-change statement is DDL (`CREATE TABLE` =
  # 0 changes) or transaction/PRAGMA control — treat control as read and everything else
  # (DDL) as a write so DDL is never dropped from durability.
  #
  # sqlite3_changes() is not reset by a SELECT, a BEGIN, a COMMIT or a ROLLBACK, so a statement
  # following a write on the same connection inherits that write's change count. For a *data*
  # statement that over-marks dirty, which is the safe direction and costs nothing (the shard is
  # already dirty from the write).
  #
  # For a CONTROL statement it was actively harmful (expert review 2026-07-24 #3), which is why
  # `control_statement?` is now tested BEFORE `changes`: a COMMIT on a long-lived connection that
  # once wrote inherited changes()>0 and classified as a write forever after, so every read-only
  # transaction re-dirtied the shard and paid a full VACUUM INTO + full-object PUT. That is the
  # primary production topology — Django's recommended CONN_MAX_AGE keeps connections alive across
  # requests — so the finding's win exists only with this ordering. No control statement can itself
  # set sqlite3_changes, so the reorder removes inherited noise and nothing else. The commit
  # boundary is instead governed by the per-transaction write flag below, which tracks actual
  # writes precisely (including the `exec` script path).
  #
  # The RETURNING rationale is untouched: `INSERT ... RETURNING` returns columns *and* mutates
  # rows, and is not control-prefixed, so it still reaches `changes > 0` and classifies as a write.
  # Durable PRAGMA assignments (`user_version`) are likewise not control — `control_statement?`
  # returns false for them — so they still classify as writes via the DDL fallthrough.
  #
  # A durable pragma that RETURNS a column (`PRAGMA optimize` → cols ["optimize"], and
  # `PRAGMA journal_mode = wal` → cols ["journal_mode"]) must be checked before the `cols != []`
  # clause below, or the "result has columns ⇒ read" rule drops it: expert review 2026-10-10 #24.
  defp wrote?(%{columns: cols, num_changes: changes}, sql, head, read?) do
    cond do
      control_statement?(sql, head) -> false
      durable_pragma_statement?(sql, head) -> true
      cols != [] and read? -> false
      changes > 0 -> true
      cols != [] -> false
      true -> true
    end
  end

  # Statements whose leading verb is PROVABLY incapable of mutating the database file, so their
  # result may ignore the inherited `sqlite3_changes()` (review 2026-07-24 #3). Without this, the
  # first plain SELECT after any write on a long-lived connection re-classified as a write —
  # re-dirtying the shard on every read of a Django CONN_MAX_AGE connection, which is the topology
  # the finding is about.
  #
  # This is a WHITELIST, and it must stay one. The tempting inverse — "returns columns and is not
  # `dml?` ⇒ read" — LOSES DATA: `dml?/1` is leading-keyword only and its own comment documents
  # that a CTE-prefixed `WITH x AS (...) INSERT INTO t ... RETURNING id` is not detected, so the
  # only thing classifying that statement as a write today is the `changes > 0` branch below.
  # Blacklisting would make it a read, leave the shard clean, and let drop_clean delete the
  # committed rows. **Never add `with` here.**
  #
  # Why the set is closed: no top-level SELECT can mutate the file (triggers fire only on
  # INSERT/UPDATE/DELETE, SQLite has no writing table-valued functions, and the one extension
  # `Fathom.Shard.Connection` loads, `fathom_udf` (Django's missing backend functions, hashes, the
  # WAL commit/page counters, and the connection-local `fathom_backstop` / `fathom_busy_timeout` /
  # `fathom_pragma_guard`), registers only functions that are pure or touch connection/process state,
  # never the database file — a future UDF that wrote the file would break this invariant and must
  # not be reachable from a read verb); VALUES is a pure row constructor; EXPLAIN [QUERY PLAN] compiles and reports, it
  # does not execute the inner statement's effects.
  #
  # Anything unrecognized — a leading comment, an unusual verb — simply misses the whitelist and
  # falls through to the conservative path. The failure direction is always an extra flush, never
  # a lost write.
  @read_verbs ~w(select values explain)

  # The six classifiers below each used to carry a `defp foo?(_sql), do: false` catch-all. Dialyzer
  # proves every one unreachable: they are only reached from `wrote?/2` and the transaction tracker,
  # both of which run AFTER a statement has executed, so SQLite already compiled the string and it
  # is necessarily a binary. None of the catch-alls was commented, and the documented safety
  # property they look like they serve — "anything unrecognized falls through to the conservative
  # path, so the failure direction is an extra flush, never a lost write" — is carried by the
  # `is_binary` clause itself, which returns false for an unknown verb. The catch-alls only ever
  # answered the non-binary case, which cannot occur. A future caller that broke that now fails at
  # the dialyzer gate rather than silently classifying a write as a read.
  defp read_verb?(head), do: Enum.any?(@read_verbs, &String.starts_with?(head, &1))

  @control_prefixes ~w(begin commit end rollback savepoint release pragma)

  # Expert review 2026-10-20-2027 #1: the statements whose counters are always 0 / nil: the
  # transaction-control subset of `@control_prefixes`, plus PRAGMA (see the r7 #21 note below). Such a statement changes no row, so it reports
  # 0 affected rows / no rowid. SQLite's `sqlite3_changes()` / `last_insert_rowid()` keep the
  # PREVIOUS write's values across it, so before this the wire said "BEGIN changed 3 rows" after
  # an INSERT of 3, and the statement paid two extra dirty dispatches to read them. (sqld's own
  # value for BEGIN-after-write could not be verified offline; 0/nil is the only sensible report
  # for a statement that modifies nothing.)
  #
  # Expert review 2026-10-21 r7 #21: PRAGMAs are INCLUDED for the counters (not for durability). A
  # PRAGMA never sets `sqlite3_changes()`, so after a write it reported the previous request's
  # affected rows and rowid on the wire and paid the two getter dispatches (Django's first
  # statement on a pooled handle, `PRAGMA foreign_keys = ON`). Durability is unaffected: `wrote?/4`
  # decides every pragma (`control_statement?` / `durable_pragma_statement?`) before it looks at
  # `changes`, so a durable assignment (`user_version`, …) still dirties the shard.
  defp txn_control?(head) do
    Enum.any?(@control_prefixes, &String.starts_with?(head, &1))
  end

  # Header-writing pragma ASSIGNMENTS are durable file mutations that report
  # num_changes == 0 and no columns, so the blanket "pragma is control" rule dropped
  # them on idle (expert review #15): the shard stayed clean, drop_clean deleted the
  # local copy without a flush, and the acknowledged stamp vanished. Pointed because
  # `user_version` is fathom's own O(1) schema-version gate — external migration
  # tooling stamping it through the data path is exactly the write that was lost.
  # Whitelist (not "any pragma with ="): connection-local assignments like
  # busy_timeout must stay clean, or per-connection setup pragmas would re-dirty
  # read-only shards into needless durability uploads.
  # `page_size` and `journal_mode` added 2026-08-03 (expert review #21): both rewrite the database
  # HEADER, so a client setting either changes bytes that must reach storage. Classifying them as
  # control ⇒ read meant such a statement did not even mark the shard dirty. `page_size` matters
  # beyond dirtiness — it is the unit the size cap is denominated in (see
  # `Connection.maybe_max_page_count/1`), so a shard whose page size changes underneath a
  # page-denominated cap silently changes its own byte ceiling.
  # `auto_vacuum` added 2026-08-31 (expert review #20): `PRAGMA auto_vacuum = <mode>` rewrites the
  # database HEADER's auto-vacuum flag, a durable file change reported as num_changes == 0 / no
  # columns — so control ⇒ read left the shard clean and drop_clean discarded it on idle. It needs
  # the `=` form (a bare `PRAGMA auto_vacuum` is a QUERY of the current mode, not a write), so it
  # belongs in this `=`-gated set. `incremental_vacuum` is handled separately below — it takes the
  # `(N)` argument form, not `=`.
  @durable_pragmas ~w(user_version application_id schema_version page_size journal_mode auto_vacuum)

  # Slice + downcase a few head chars rather than the whole statement — this runs on every
  # no-column/no-change result, and the full-statement downcase was an O(len) binary copy per
  # query (a multi-KB ORM statement paid it on every execution). 9 covers the longest prefix
  # ("savepoint"); only a pragma needs the full text (durable_pragma_write? scans the body for
  # `=` and the header-writing names), and pragma statements are short, so the full downcase
  # is confined to that branch.
  defp control_statement?(sql, head) do
    cond do
      String.starts_with?(head, "pragma") ->
        not durable_pragma_write?(String.downcase(strip_lead_noise(sql)))

      Enum.any?(@control_prefixes, &String.starts_with?(head, &1)) ->
        true

      true ->
        false
    end
  end

  # A transaction-committing statement (COMMIT / END — SQLite treats END as a COMMIT synonym).
  # This is the durability boundary where in-flight INSERTs become committed; see the bump site
  # in do_execute/2 for why the commit must re-dirty the shard. ROLLBACK is deliberately excluded
  # (it discards the writes, so there is nothing new to flush). Matches the leading token of the
  # whole statement, so a trigger body's inner `... BEGIN ... END` (the statement starts with
  # CREATE) is never mistaken for a transaction commit. Slice-first for the same per-query
  # reason as control_statement?/1 — this runs on every clean (SELECT) result.
  defp ends_transaction?(head) do
    String.starts_with?(head, "commit") or String.starts_with?(head, "end")
  end

  # --- per-transaction write tracking (expert review 2026-07-24 #3) -------------------------
  #
  # Did this connection write since its transaction opened? Lives in the OWNING process's
  # dictionary keyed by the conn ref — the same idiom (and the same race-freedom argument) as the
  # prepared-statement cache and the deadline watchdog: a connection is single-owner by design,
  # one per Hrana stream, used only by that stream process.
  #
  # Deliberately NOT derived from the shared WriteCounter ETS value across the BEGIN/COMMIT pair:
  # a concurrent stream writing to the same shard would bump that counter and spuriously re-dirty
  # us on commit — safe, but common on a hot shard, which is exactly the case this finding is
  # trying to make cheap.
  # One `:became_dirty` cast per checkout (expert review 2026-08-01 #42). Keyed by the
  # connection ref in the owning process's dictionary — the same single-owner idiom as the
  # statement cache and the txn-write flag — and a write-heavy stream costs exactly one message
  # rather than one per statement.
  #
  # It does NOT "die with the stream" on its own: a `Filo.Socket` runs every stream of a WebSocket
  # session in one long-lived process, so `close/1` must delete it (expert review 2026-09-29 #29).
  # Left behind, it grew the socket's dictionary by one entry per stream for the life of the
  # session, and a pooled conn reused in the same process inherited a stale `true` and skipped
  # its `:became_dirty` signal (masked only by `wrote_during_checkout?` stickiness).
  @dirty_signalled_key :dirty_signalled

  defp signal_dirty_once(pid, conn) do
    key = {__MODULE__, @dirty_signalled_key, conn}

    unless Process.get(key, false) do
      Process.put(key, true)
      Fathom.Shard.signal_dirty(pid)
    end

    :ok
  end

  defp forget_dirty_signalled(conn), do: Process.delete({__MODULE__, @dirty_signalled_key, conn})

  @txn_wrote_key :txn_wrote

  defp txn_wrote?(conn), do: Process.get({__MODULE__, @txn_wrote_key, conn}, false)

  # BEGIN opens a fresh transaction ⇒ nothing written yet. COMMIT/END/ROLLBACK close it ⇒ reset,
  # so a subsequent read-only transaction can't inherit this one's dirtiness. Any write sets it.
  # Order matters: a write is recorded even on a statement that also ends a transaction (there is
  # no such statement in SQLite today, but the ordering makes the flag's meaning unambiguous).
  defp track_txn_write(conn, sql, head, wrote?) do
    key = {__MODULE__, @txn_wrote_key, conn}

    cond do
      # BEGIN first, deliberately: a BEGIN cannot itself write, so it always opens a clean
      # transaction regardless of how the classifier scored it.
      begins_transaction?(head) -> Process.put(key, false)
      wrote? -> Process.put(key, true)
      # Only a statement that actually ENDS the transaction may clear the flag. Notably absent:
      # RELEASE (an inner savepoint release commits nothing — the outer COMMIT must still re-bump
      # if a flush straddles it) and `ROLLBACK TO <savepoint>` (see rolls_back?/1).
      ends_transaction?(head) or rolls_back?(sql, head) -> Process.delete(key)
      true -> :ok
    end

    :ok
  end

  # Mark the connection as having written, without a statement to classify — the `exec` script
  # path, which presumes a write and bumps unconditionally. Without this, a BEGIN (query path) →
  # write (exec path) → COMMIT (query path) sequence would find the flag false at COMMIT and skip
  # the boundary re-bump, reopening the mid-transaction watermark race for scripts.
  defp mark_txn_write(conn), do: Process.put({__MODULE__, @txn_wrote_key, conn}, true)

  defp forget_txn_write(conn), do: Process.delete({__MODULE__, @txn_wrote_key, conn})

  # SESSION STATE A POOLED HANDLE MUST NOT CARRY (expert review 2026-09-29 #6). `reset_for_reuse/2`
  # rolls back and (for `:rw`) re-runs `configure/1`, and that is all it CAN undo. Several
  # allow-listed pragmas are connection-local switches it never touches — `ignore_check_constraints`
  # disables CHECKs, `case_sensitive_like` changes LIKE, `recursive_triggers`, `legacy_alter_table`,
  # `reverse_unordered_selects`, `temp_store`, … — and some (`case_sensitive_like`) have no read
  # form, so they cannot be detected after the fact. So the stream that SETS one marks its handle,
  # and `close/1` closes a marked handle instead of pooling it. These are the pragmas that are safe
  # to pool after: `configure/1` re-applies them on `:rw` reuse (`foreign_keys`, `cache_size`), or
  # they are durable/one-shot rather than a session switch.
  @pool_safe_pragmas ~w(foreign_keys cache_size user_version application_id wal_checkpoint
                        incremental_vacuum shrink_memory optimize)

  @session_mutated_key :session_mutated

  defp note_session_state(conn, sql, head) do
    if session_pragma?(sql, head), do: mark_session_mutated(conn)
    :ok
  end

  # A script is opaque (`Connection.exec/2`), so it is presumed to have set session state.
  # Scripts are migration-rare; not pooling after one costs nothing measurable.
  defp mark_session_mutated(conn), do: Process.put({__MODULE__, @session_mutated_key, conn}, true)

  defp take_session_mutated(conn),
    do: Process.delete({__MODULE__, @session_mutated_key, conn}) == true

  defp session_pragma?(sql, head) do
    cond do
      String.starts_with?(head, "pragma") ->
        {name_raw, tail} = pragma_name_and_tail(sql)
        name = String.downcase(name_raw)

        not bare_read_tail?(tail) and name not in @pool_safe_pragmas and
          not introspect_pragma?(name)

      # `EXPLAIN PRAGMA x = …` applies parse-time pragmas without running the VDBE, the same reason
      # `blocked_statement/1` recurses here.
      String.starts_with?(head, "explain") ->
        case explain_inner(sql) do
          {:ok, inner} -> session_pragma?(inner, head(inner))
          :not_explain -> false
        end

      true ->
        false
    end
  end

  # ---------------------------------------------------------------------------------------------
  # A2 quorum replication (expert-reviewed design in docs/a2-quorum-replication.md)
  # ---------------------------------------------------------------------------------------------

  # Ship this shard's newly committed WAL frames and wait for a follower quorum. Entirely inert
  # unless `:replication_enabled` — the gate is checked before anything else, so a node with the
  # feature off pays one `Application.get_env` per write and nothing more.
  #
  # `repl_on?` is the caller's one read of the gate; `autocommit` is the flag the statement step
  # already returned (`Connection.query` `conn_state?`), or nil to ask SQLite.
  #
  # `sync?` (expert review 2026-10-21 #7): this stream's handle runs `synchronous=NORMAL` under the
  # deferred WAL sync, so SQLite did NOT sync this commit. It is acked only after an fdatasync that
  # started after the COMMIT: the Session's round sync when replication is on, or — if replication
  # was turned off at runtime under a live deferred handle — a sync right here in the stream
  # process. There is no path on which a deferred handle's commit is acked without one.
  defp maybe_replicate(shard_id, pid, conn, head, wrote?, repl_on?, autocommit, sync?) do
    cond do
      repl_on? and ships_now?(conn, head, wrote?, autocommit) ->
        Session.commit(shard_id, Shard.db_path(shard_id) <> "-wal", pid, sync: sync?)
        |> mark_if_unconfirmed(shard_id)

      sync? and ships_now?(conn, head, wrote?, autocommit) ->
        fallback_sync(shard_id, pid)

      true ->
        :ok
    end
  end

  # A failed round leaves the commit visible but not on a quorum: fence the shard until a later round
  # confirms it (`confirm_quorum/3`). A failed local WAL sync is not a quorum failure and has its own
  # fence (`WalSync.poison/2`), so it is left out.
  defp mark_if_unconfirmed({:error, {:wal_sync_failed, _}} = err, _shard_id), do: err

  defp mark_if_unconfirmed({:error, _} = err, shard_id) do
    QuorumFence.mark(shard_id)
    err
  end

  defp mark_if_unconfirmed(:ok, _shard_id), do: :ok

  # The replication-off fallback sync (rv6 F6). It honours and sets the same coordinator-keyed
  # poison as the Session: a shard whose fdatasync failed acks nothing more until it is reopened,
  # whichever path saw the failure. An open failure ran no sync, so it fails only this write.
  # The fd is fresh (no Session holds one here), so it can miss an error a checkpoint consumed
  # (rv6 F1); this path exists only for a runtime replication-off flip, and the next reuse of the
  # handle reopens it FULL.
  defp fallback_sync(shard_id, coordinator) do
    case WalSync.poisoned(coordinator) do
      nil ->
        case WalSync.sync(Shard.db_path(shard_id) <> "-wal") do
          :ok ->
            :ok

          {:error, {:open, _} = reason} ->
            {:error, {:wal_sync_failed, reason}}

          {:error, reason} ->
            WalSync.poison(coordinator, reason)
            {:error, {:wal_sync_failed, reason}}
        end

      reason ->
        {:error, {:wal_sync_failed, {:poisoned, reason}}}
    end
  end

  # Tolerates a handle built before the key existed (tests construct handles by hand).
  defp deferred_sync?(opts), do: Map.get(opts, :deferred_sync?, false) == true

  # Only where the frames are actually COMMITTED: an autocommit write, or a commit boundary closing
  # a transaction that wrote. Shipping on every write statement inside a transaction would pay a
  # network round trip per statement, for frames SQLite has not committed and a follower would
  # ignore until the commit frame arrives anyway.
  #
  # "Inside a transaction" is SQLite's own answer (`Connection.autocommit?/1`, read AFTER the
  # statement ran), NOT the text-parsed `txn_wrote` flag (expert review 2026-10-10 #H2). That flag
  # is only updated by statements that SUCCEED, so it goes stale whenever SQLite ends the
  # transaction itself (interrupt, SQLITE_FULL/IOERR auto-rollback, `ON CONFLICT ROLLBACK` -- the
  # client's follow-up ROLLBACK then errors and never clears it) and after an outermost
  # SAVEPOINT/RELEASE with no BEGIN. A stale "in a transaction" made every later autocommit write
  # skip the quorum ship and be ACKED undurable -- on a node where replication is on in prod.
  # The flag now answers only "did this transaction write", for the commit-boundary arm.
  @doc false
  def ships_now?(conn, head, wrote?, autocommit \\ nil) do
    # Cheap operands first: `autocommit?/1` is a dirty-IO NIF dispatch, and for a read `wrote?` is
    # false and no commit boundary, so evaluating it first paid a second dispatch per SELECT with
    # replication ON (expert review 2026-10-17 #3). Pure boolean reorder, same result.
    #
    # `autocommit` (expert review 2026-10-17 #6) is SQLite's own flag as already read by the
    # statement step, so the NIF dispatch is skipped; nil falls back to asking.
    (wrote? or (commit_boundary?(head) and txn_wrote?(conn))) and
      if(is_nil(autocommit), do: Connection.autocommit?(conn), else: autocommit)
  end

  # Distinct from a SQLite error, and a 503 rather than a 400: nothing is wrong with the statement,
  # the node could not reach enough followers. A client should retry — accepting the at-least-once
  # hazard the Session moduledoc describes — not rewrite its SQL.
  #
  # The reason can carry a data path and a pid (a Session call exit names both), so the tenant gets
  # the fixed message and the reason goes to the server log (expert review 2026-10-13 #23).
  @doc false
  # A failed deferred WAL sync (expert review 2026-10-21 #7) is not a quorum problem, so it gets its
  # own code. Same posture as a quorum failure: the commit is local and visible, it was NOT made
  # durable as asked, and the client must not be told it was. 503: the statement was fine.
  def no_quorum_error(shard_id, {:wal_sync_failed, reason}) do
    :telemetry.execute([:fathom, :replication, :wal_sync_failed], %{count: 1}, %{})
    query_error(:wal_sync_failed)

    if Fathom.LogLimiter.check(:wal_sync_failed) != :suppress do
      Logger.error("shard #{shard_id} write not acked: WAL fdatasync failed: #{inspect(reason)}")
    end

    %Error{
      message: "write not durably synced to local disk",
      code: "FILO_WAL_SYNC_FAILED",
      status: 503
    }
  end

  def no_quorum_error(shard_id, reason) do
    :telemetry.execute([:fathom, :replication, :no_quorum], %{count: 1}, %{
      reason: no_quorum_reason(reason)
    })

    query_error(:no_quorum)

    # Rate-limited per node (expert review 2026-10-19 #14): one line per failed write cost 62 µs/call
    # at 16 concurrent writers exactly while the node is degraded. The telemetry counter above keeps
    # the per-write signal; the log names the incident and one summary carries the suppressed count.
    case Fathom.LogLimiter.check(:no_quorum) do
      :log ->
        Logger.warning(
          "shard #{shard_id} write not replicated to a follower quorum: #{inspect(reason)}"
        )

      {:log, suppressed} ->
        Logger.warning(
          "shard #{shard_id} write not replicated to a follower quorum: #{inspect(reason)} " <>
            "(#{suppressed} similar warnings suppressed in the previous second)"
        )

      :suppress ->
        :ok
    end

    %Error{
      message: "write not replicated to a follower quorum",
      code: "FILO_NO_QUORUM",
      status: 503
    }
  end

  defp no_quorum_reason({:no_quorum, why}), do: no_quorum_reason(why)

  defp no_quorum_reason(why)
       when why in [:impossible, :catching_up, :timeout, :wal_index_unreadable],
       do: why

  defp no_quorum_reason({:session_down, :timeout}), do: :timeout
  defp no_quorum_reason(_), do: :other

  defp begins_transaction?(head), do: String.starts_with?(head, "begin")

  # Statements at which in-flight writes become durable-able and the shard must be re-dirtied if
  # the transaction wrote: COMMIT/END, plus RELEASE. RELEASE matters because `ends_transaction?`
  # matches only commit/end, while a client using savepoints alone (`SAVEPOINT a; …; RELEASE a`)
  # never issues a COMMIT — so without this a flush straddling the savepoint would advance the
  # watermark past the uncommitted rows and the idle drop would lose them. Django opens nested
  # `atomic()` blocks as savepoints, so this is a live shape. An inner RELEASE that commits nothing
  # costs at most one spurious bump (over-dirty, the safe direction).
  defp commit_boundary?(head), do: ends_transaction?(head) or releases_savepoint?(head)

  defp releases_savepoint?(head), do: String.starts_with?(head, "release")

  # A plain `ROLLBACK` [TRANSACTION] discards the whole transaction — nothing is left to flush, so
  # the flag resets. `ROLLBACK [TRANSACTION] TO [SAVEPOINT] name` does NOT end the transaction: it
  # rewinds to a savepoint, leaving every pre-savepoint write live and uncommitted. Clearing the
  # flag there would drop that write's re-bump at the eventual COMMIT and lose it on idle drop —
  # exactly Django's nested-atomic-raises-then-outer-commit shape. When in doubt, KEEP the flag:
  # keeping over-bumps (safe), clearing loses data.
  # The 12-byte head cannot see past `rollback` far enough to tell a full ROLLBACK from `ROLLBACK
  # [TRANSACTION] TO <savepoint>`, so only a rollback pays for the grammar check
  # (`SqlLead.rollback_to_savepoint?/1`, shared with the migration capture; expert review
  # 2026-10-20 #35). It reads the grammar, not a spaced " to ": `ROLLBACK\nTO s` is a savepoint
  # rollback too (cleanliness audit 2026-11-13 #2).
  defp rolls_back?(sql, head) do
    String.starts_with?(head, "rollback") and not Fathom.SqlLead.rollback_to_savepoint?(sql)
  end

  # The assignment form (`pragma [db.]name = value`) of a header-writing pragma; the
  # bare read form (`pragma user_version`) has no `=` and stays a read.
  defp durable_pragma_statement?(sql, head) do
    String.starts_with?(head, "pragma") and
      durable_pragma_write?(String.downcase(strip_lead_noise(sql)))
  end

  defp durable_pragma_write?(lead) do
    # `PRAGMA incremental_vacuum(N)` (or the no-arg form) reclaims freelist pages — a durable
    # file mutation reported as num_changes == 0 / no columns, and it uses `(N)` not `=`, so
    # the `=`-gated set above cannot catch it (expert review 2026-08-31 #20). It is the only
    # pragma with this name and every form of it writes, so a name match is exact — a bare
    # `PRAGMA incremental_vacuum` still reclaims ALL free pages.
    # `PRAGMA optimize` runs ANALYZE, which writes `sqlite_stat1` (a durable table). It takes no
    # `=` and no argument form that is a pure read, so it is name-matched like incremental_vacuum
    # (expert review 2026-10-10 #24): classified as a read, it left the shard clean and the idle
    # drop discarded the statistics.
    #
    # Match the PARSED pragma name, never a substring of the text (expert review 2026-10-10 R2-2):
    # `PRAGMA table_info(optimize_x)` contains "optimize" and used to classify as a write, so a
    # `:ro` token could force a durability flush every interval. A durable header pragma writes
    # when it has ANY argument (`= v` or `(v)` — SQLite accepts both); the bare form is a query.
    # Over-classifying as a write is the safe direction; the old substring test was neither.
    String.starts_with?(lead, "pragma") and
      (
        {name, tail} = pragma_name_and_tail(lead)
        name = String.downcase(name)

        name in ["optimize", "incremental_vacuum"] or
          (name in @durable_pragmas and not bare_read_tail?(tail))
      )
  end

  # Report the connection's REAL autocommit state (expert review 2026-07-14 #35). Hrana 3's
  # `get_autocommit` / `is_autocommit` batch conditions are consumed by libSQL SDK batch builders
  # (`{:not, :is_autocommit}`-guarded COMMIT/ROLLBACK steps), so a hardcoded `true` skipped those
  # steps mid-transaction — leaving an open transaction dangling on the connection, holding the WAL
  # write lock until stream teardown. exqlite exposes `transaction_status`, so answer truthfully.
  @impl true
  def autocommit?({_pid, _ref, conn, _shard_id, _scope, _ver, _opts}),
    do: Connection.autocommit?(conn)

  # The coordinator is the connection's owner (Filo's owner seam): the stream holding this
  # handle monitors it and tears down — closing the exqlite connection — if it dies. Without
  # this, a stream outliving a crashed coordinator kept writing as an orphan: the NEXT
  # checkout re-creates a fresh coordinator (restart: :temporary) that doesn't know the old
  # connection exists, so its idle flush-and-drop checkpoints past the orphan's un-folded WAL
  # frames and unlinks the db/wal/shm under it — the orphan's writes land in unlinked inodes
  # and vanish (finding #8, the residual orphan-writer race).
  @impl true
  def owner({pid, _ref, _conn, _shard_id, _scope, _ver, _opts}), do: pid

  @doc """
  Asks the process holding one of this shard's connections to let go of it, so a coordinator drain
  can finish instead of waiting out its window (expert review 2026-10-10 panel2 H4). `holder` is the
  process that called `open/2`, which the coordinator already monitors:

    * a `Filo.Stream` (an HTTP baton stream) gets `Filo.Stream.drain/1`: it closes if it is not in a
      transaction, and the client's next request reopens on the successor;
    * a Bandit connection process (where a WebSocket's `open/2` runs) gets `Filo.Socket.drain/1`: the
      socket closes 1001 once no stream on it is in a transaction. The same process type also runs
      the stateless v1 HTTP request, whose Bandit handler ignores the message;
    * anything else (a migration job, a harness, an internal `:trusted` caller) is left alone.

  A stream in a transaction is never cut here: it keeps the drain window, and if the window lapses
  the drain aborts (or, on a node drain, the shutdown that follows rolls it back).
  """
  @spec drain_holder(pid()) :: :ok
  def drain_holder(holder) when is_pid(holder) do
    case holder_kind(:proc_lib.translate_initial_call(holder)) do
      :filo_stream -> Filo.Stream.drain(holder)
      :bandit_connection -> Filo.Socket.drain(holder)
      :other -> :ok
    end
  end

  # Classifies a holder by its initial call (pure, so it is testable without a live listener).
  # `translate_initial_call/1` answers `{Module, :init, 1}` for a GenServer, and for a dead or
  # non-proc_lib process an `{:proc_lib, :init_p, 5}` placeholder, which falls to `:other`.
  @doc false
  @spec holder_kind(mfa()) :: :filo_stream | :bandit_connection | :other
  def holder_kind({Filo.Stream, :init, 1}), do: :filo_stream
  def holder_kind({Bandit.DelegatingHandler, :init, 1}), do: :bandit_connection
  def holder_kind({Bandit.InitialHandler, :init, 1}), do: :bandit_connection
  def holder_kind(_), do: :other

  # Runs a SQL script (the Hrana `sequence` request — libSQL's `executescript()`, #34): one or more
  # statements for side effects, no rows. A read-only token can't run one (a script writes), and the
  # tenant-DDL block applies to its leading statement.
  @impl true
  def execute_sequence({pid, _ref, conn, shard_id, scope, token_version, opts}, sql)
      when is_binary(sql) do
    cond do
      # Same per-statement revocation re-check as execute/2 — a script is not a loophole.
      # Expiry, per statement, beside the revocation floor (expert review 2026-09-29 #23):
      # `max_age` was only ever checked at `authorize/2`, once per WebSocket / baton chain.
      HranaAuth.expired?(token_version) ->
        {:error, token_expired(shard_id)}

      not HranaAuth.version_current?(shard_id, token_version) ->
        {:error,
         %Error{
           message: "the token for shard \"#{shard_id}\" has been revoked",
           code: "FILO_UNAUTHORIZED",
           status: 401
         }}

      scope == :ro ->
        {:error,
         %Error{
           message: "read-only token cannot run a script",
           code: "FILO_READONLY",
           status: 403
         }}

      denied = lifecycle_denied(shard_id) ->
        {:error, denied}

      # A SCRIPT IS A WRITE (expert review 2026-08-26 #1). `execute_sequence/2` never consulted the
      # write fence at all, even though this clause already presumes a script writes — it bumps
      # `WriteCounter` unconditionally below. So `executescript()` was an unconditional way past
      # the one circuit breaker that stops a stale-lease node ACKing writes a peer will quarantine.
      # No `write_candidate?/1` check here: a multi-statement script's leading keyword says nothing
      # about the rest of it, and the conservative answer for a script is always "it writes".
      WriteFence.fenced?(shard_id) ->
        {:error,
         %Error{
           message:
             "shard \"#{shard_id}\" lease is stale on this node (storage unreachable); retry",
           code: "FILO_STALE_LEASE",
           status: 503
         }}

      true ->
        # EVERY STATEMENT IN THE SCRIPT GOES THROUGH THE SAME GATE AS `execute/2` (expert review
        # 2026-08-20 #18, verified by execution against this project's own exqlite 0.37.0).
        #
        # This clause used to call Connection.exec/2 directly, checking only `ddl?(sql)` — and
        # `ddl?/1` is a LEADING-keyword test, so on a multi-statement script it inspected the first
        # statement and nothing else. `blocked_statement/1` was not called at all. Measured:
        #
        #     "SELECT 1; PRAGMA synchronous=OFF; PRAGMA max_page_count=777; CREATE TABLE evil(a);"
        #     #=> :ok — synchronous 0, max_page_count 777, table `evil` created
        #
        # ATTACH/DETACH/VACUUM survived because the SQLite AUTHORIZER enforces them at the engine,
        # which is the correct second layer — but `blocked_statement/1`'s own moduledoc says it
        # exists in part "to cover the pragma names the authorizer cannot express per-name", and
        # exqlite's authorizer is an action deny-list with no per-name granularity. So the half of
        # the gate with no engine backstop was exactly the half `sequence` skipped.
        #
        # Checked BEFORE anything runs, and one bad statement refuses the WHOLE script: a script
        # is the tenant's unit of intent, and half-applying it is worse than refusing it.
        case refuse_script(sql, opts, shard_id) do
          %Error{} = err ->
            {:error, err}

          nil ->
            run_script(pid, conn, sql, shard_id, opts)
        end
    end
  end

  defp run_script(pid, conn, sql, shard_id, opts) do
    mark_session_mutated(conn)

    # A script can hide a CREATE TEMP anywhere in it, and scripts are migration-rare, so cap the temp
    # schema before every one (expert review 2026-10-08 #9).
    cap_temp(conn)

    # The main schema's change counter BEFORE the script, so the bump below fires only when the
    # script actually moved it (expert review 2026-11-07 #20; the same gate as the statement path's
    # 2026-10-01 perf #9). nil on a failed read counts as "moved", the safe direction.
    schema_before = schema_version(conn)

    case Connection.exec_script(conn, sql) do
      :ok ->
        # THE DURABILITY TRAP (#34): `exec` bypasses the `wrote?`-based WriteCounter bump in the
        # single-statement path, so a script-only session would leave the shard CLEAN and its
        # write-gated idle flush would drop the local copy WITHOUT uploading — silently losing the
        # script's writes (same class as the RETURNING bug). A script is presumed to write, so
        # bump unconditionally.
        Fathom.Shard.WriteCounter.bump(shard_id)

        # …and tell the coordinator, as the statement path does. Without this a script-only writer
        # never reached `:became_dirty`, so neither the fast flush cadence nor the first-write
        # sidecar fsync (expert review 2026-09-29 #14) fired until the slow safety-net poll.
        signal_dirty_once(pid, conn)

        # …and record it against the open transaction, so a BEGIN (query) → write (exec) →
        # COMMIT (query) sequence still re-bumps at the commit boundary (review 2026-07-24 #3).
        mark_txn_write(conn)
        # A script is opaque and may contain DDL, so drop the statement cache unconditionally
        # (review 2026-07-24 #17). Scripts are migration-rare; the cost is irrelevant here.
        Connection.purge_statements(conn)

        # …and every OTHER connection's (expert review 2026-11-07 #20). The purge above reaches only
        # THIS stream's cache: a sibling stream, or a pooled handle, that had cached `SELECT *`
        # kept the pre-ALTER column list while SQLite recompiled the statement at step and returned
        # wider rows (two names over three-wide rows). Scripts were the one DDL path that skipped the
        # bump.
        bump_after_script(conn, schema_before)
        # On the template shard, a script is (part of) a migration — feed it to capture.
        # A Hrana `sequence` is opaque SQL text with no bind parameters, so there are no args
        # to record for it (unlike the `execute` path, where Django's parameterized statements
        # carry their values separately and must be stored to replay).
        capture(opts.template?, conn, sql, [])

        # QUORUM SHIP + OWNERSHIP GATE (expert review 2026-10-12 #4). A script used to be acked as
        # soon as it was locally committed: it never reached `Session.commit`, so with A2 on it was
        # neither shipped to a follower quorum nor gated by `ack_if_owned` (a zombie owner acked it).
        # A script is presumed to write (`wrote? = true`). Same error mapping as `execute/2`: the
        # local commit already happened, the client asked for a quorum-durable write and did not
        # get one, so it gets the 503.
        #
        # SHIPPED WHATEVER THE FINAL AUTOCOMMIT STATE (expert review 2026-10-21 rv6 F4). This used
        # to pass `nil`, so `ships_now?/4` read SQLite's flag AFTER the whole script and declined
        # whenever the script ENDED inside a transaction. But the end state says nothing about
        # the middle: `INSERT ...; BEGIN;` commits the INSERT and then opens a transaction, and was
        # acked with no quorum ship and, on a deferred-sync handle, no fdatasync. A later ROLLBACK
        # is not a commit boundary, so nothing ever covered it. Shipping here is safe while a
        # transaction is open: the Session ships only the COMMITTED extent (the wal-index
        # `mxFrame`, which SQLite publishes only at a commit, or the walk's last commit frame), it
        # reads the files directly and takes no SQLite lock, and its checkpoint is PASSIVE behind a
        # read pin. A script that committed nothing ships nothing new and costs one round, which
        # is fine for a migration-rare request. `mark_txn_write` above still makes the COMMIT that
        # closes an open transaction ship its frames.
        case maybe_replicate(
               shard_id,
               pid,
               conn,
               sql,
               true,
               Session.enabled?(),
               true,
               deferred_sync?(opts)
             ) do
          :ok -> :ok
          {:error, reason} -> {:error, no_quorum_error(shard_id, reason)}
        end

      {:error, reason} ->
        # A FAILED SCRIPT MAY HAVE COMMITTED (expert review 2026-11-07 #5). `sqlite3_exec` runs the
        # statements in order and stops at the first error, but in autocommit each statement before
        # it has already COMMITTED: `CREATE TABLE t…; INSERT …; INSERT <bad>` returns an error with
        # a table and a row on disk. Every bookkeeping step above lived in the `:ok` branch, so such
        # a shard stayed "clean" and the idle drop deleted the committed statements without an
        # upload (and, under A2, without shipping them). Inside an open transaction the statements
        # before the error are pending in it; `mark_txn_write` makes the COMMIT that closes it
        # re-bump.
        #
        # Which statement failed is not known, so this is over-dirty by design (the safe
        # direction): a script with at least two statements, one of them not provably read-shaped.
        # A single statement is atomic, so a lone failing statement committed nothing and costs no
        # flush. Probing `total_changes()` before and after was rejected: it does not move for DDL,
        # a header pragma or `VACUUM`, which are exactly what a migration script holds.
        #
        # The frames that did commit are shipped here too (`maybe_replicate`, as on success): under
        # A2 `QuorumFence.mark` only makes the NEXT statement run a round, and this may be the last.
        # A failed round fences the shard through `mark_if_unconfirmed/2`; the client still gets the
        # script's own error.
        if script_may_have_committed?(sql) do
          Fathom.Shard.WriteCounter.bump(shard_id)
          signal_dirty_once(pid, conn)
          mark_txn_write(conn)
          # Partial DDL is possible, so the cached column lists are as suspect as after success.
          Connection.purge_statements(conn)
          # Partial DDL is just as visible to a sibling (a failed script is exactly where it
          # happens: `ALTER TABLE …; <bad>`), so the node-wide bump is not for the success path only.
          bump_after_script(conn, schema_before)

          _ =
            maybe_replicate(
              shard_id,
              pid,
              conn,
              sql,
              true,
              Session.enabled?(),
              true,
              deferred_sync?(opts)
            )
        end

        {:error, %Error{message: reason_to_string(reason), code: sqlite_code(reason)}}
    end
  end

  # The per-statement gate for a script. Returns the first `%Error{}` any statement trips, or nil.
  defp refuse_script(sql, opts, shard_id) do
    sql
    |> split_statements()
    |> Enum.find_value(fn stmt ->
      cond do
        opts.block_ddl? and not opts.template? and ddl?(head(stmt)) ->
          %Error{
            message:
              "schema changes must go through the migration engine on the template shard, not a " <>
                "direct script on tenant \"#{shard_id}\"",
            code: "FILO_DDL_BLOCKED",
            status: 400
          }

        # The same stamp gate execute/2 applies (expert review 2026-09-05 #21) — without it a
        # Hrana `sequence` carrying `PRAGMA user_version = N` forged the stamp that execute/2
        # refuses (expert review 2026-09-29 #30).
        opts.block_ddl? and not opts.template? and user_version_write?(stmt, head(stmt)) ->
          %Error{
            message:
              "PRAGMA user_version cannot be set on tenant \"#{shard_id}\"; the schema-version " <>
                "stamp is advanced by the migration engine, not a direct tenant write",
            code: "FILO_PRAGMA_BLOCKED",
            status: 403
          }

        true ->
          blocked_statement(stmt)
      end
    end)
  end

  # A statement splitter for SQLite, hand-written because there is nothing to delegate to.
  # exqlite's `prepare/2` discards the tail SQLite's own `sqlite3_prepare_v2` returns, and the
  # authorizer is an action deny-list with no per-name granularity — so neither the binding nor
  # the engine can answer "where does this statement end". AGENTS.md's bar for hand-rolling a
  # grammar is exactly that sentence, and it is met here; the code is small and lives in one place.
  #
  # THE SAFETY DIRECTION IS DELIBERATE. Over-splitting is harmless: an extra fragment is checked
  # against the same allowlist and a legitimate one passes. UNDER-splitting is the bypass — it
  # happens only if the scanner believes it is inside a quoted region when it is not, so every
  # quoting form SQLite has is tracked, including the doubling escapes (`'it''s'`), the bracket and
  # backtick identifier forms, and both comment styles. `split_statements_test` pins each one.
  @doc false
  def split_statements(sql) when is_binary(sql), do: do_split(sql, "", [])

  defp do_split(<<>>, acc, out), do: Enum.reverse(emit(acc, out))

  defp do_split(<<?;, rest::binary>>, acc, out), do: do_split(rest, "", emit(acc, out))

  # Quoted regions: consume to the matching close, keeping the bytes so the fragment stays runnable.
  defp do_split(<<?\', rest::binary>>, acc, out) do
    {chunk, rest} = quoted(rest, ?\', "")
    do_split(rest, acc <> "\'" <> chunk, out)
  end

  defp do_split(<<?\", rest::binary>>, acc, out) do
    {chunk, rest} = quoted(rest, ?\", "")
    do_split(rest, acc <> "\"" <> chunk, out)
  end

  defp do_split(<<?`, rest::binary>>, acc, out) do
    {chunk, rest} = quoted(rest, ?`, "")
    do_split(rest, acc <> "`" <> chunk, out)
  end

  # `[...]` has no doubling escape in SQLite: the first `]` closes it.
  defp do_split(<<?[, rest::binary>>, acc, out) do
    {chunk, rest} = until(rest, "]", "")
    do_split(rest, acc <> "[" <> chunk, out)
  end

  defp do_split(<<"--", rest::binary>>, acc, out) do
    {chunk, rest} = until(rest, "\n", "")
    do_split(rest, acc <> "--" <> chunk, out)
  end

  defp do_split(<<"/*", rest::binary>>, acc, out) do
    {chunk, rest} = until(rest, "*/", "")
    do_split(rest, acc <> "/*" <> chunk, out)
  end

  # SQLite's variable token (`$name`, `:name`, `@name`, `#name`), INCLUDING its TCL-style
  # `name(...)` form, which swallows every byte up to whitespace or `)` with no quote or comment
  # meaning at all: in `SELECT $a('); DROP TABLE t; SELECT $b(')` the `'` is part of a variable, so
  # SQLite runs three statements where a scanner that opens a string at that `'` sees one (perf-free
  # security finding, audit 2026-11-22 #1). The splitter must end a fragment exactly where SQLite does.
  defp do_split(<<v, rest::binary>>, acc, out) when v in [?:, ?@, ?#] do
    {tok, rest} = variable_token(rest, 0, "")
    do_split(rest, acc <> <<v>> <> tok, out)
  end

  # `$` is an identifier character in SQLite, so it starts a variable only when it does NOT continue an
  # identifier: `t$x('a b;' TEXT)` is the identifier `t$x` followed by a real string literal, and
  # scanning `x(...)` as a TCL variable there would hide the statement after the literal (found in
  # review of the first version of this clause). `:`, `@`, `#` are not identifier characters.
  defp do_split(<<?$, rest::binary>>, acc, out) do
    if id_tail?(acc) do
      do_split(rest, acc <> "$", out)
    else
      {tok, rest} = variable_token(rest, 0, "")
      do_split(rest, acc <> "$" <> tok, out)
    end
  end

  defp do_split(<<c::utf8, rest::binary>>, acc, out),
    do: do_split(rest, acc <> <<c::utf8>>, out)

  # A sequence arrives as raw protobuf bytes and Filo does not validate UTF-8, so an invalid byte
  # reaches here (expert review 2026-10-13 #33). Pass it through as a byte, so the scanner keeps its
  # quote state and the statement after it is still gated.
  defp do_split(<<c, rest::binary>>, acc, out), do: do_split(rest, acc <> <<c>>, out)

  # A doubled quote character is an escaped literal, not a close — the one case that, gotten wrong,
  # leaves the scanner inside-out for the rest of the script and hides every later statement.
  defp quoted(<<q, q, rest::binary>>, q, acc), do: quoted(rest, q, acc <> <<q, q>>)
  defp quoted(<<q, rest::binary>>, q, acc), do: {acc <> <<q>>, rest}
  defp quoted(<<c::utf8, rest::binary>>, q, acc), do: quoted(rest, q, acc <> <<c::utf8>>)
  # An invalid byte inside a quoted region is kept as a byte (expert review 2026-10-13 #33).
  defp quoted(<<c, rest::binary>>, q, acc), do: quoted(rest, q, acc <> <<c>>)
  # Unterminated: return what we have. The fragment is still gated, and SQLite will reject it.
  defp quoted(<<>>, _q, acc), do: {acc, <<>>}

  # Does the text so far end in an identifier character (ASCII alphanumeric, `_`, `$`, or a byte >=
  # 0x80, SQLite's `IdChar`)? Then a following `$` continues that identifier instead of starting a
  # variable.
  #
  # A UTF-8 byte order mark (EF BB BF) is the exception to "bytes >= 0x80 are identifier characters":
  # SQLite's tokenizer returns it as WHITESPACE when it begins a token (`CC_BOM`), and only folds it
  # into an identifier that is already running. So a trailing BOM is judged by what precedes it:
  # nothing or a non-identifier character means it was a space (the `$` starts a variable); an
  # identifier character means it belonged to that identifier. Found by the security review of this
  # fix: `SELECT <BOM>$a('); CREATE TABLE evil(x); SELECT $b(')` hid the middle statement.
  #
  # The other exception is a numbered parameter: `?` followed by digits is a complete token (SQLite's
  # `CC_VARNUM` ends at the last digit and does not absorb an identifier character), so in `?1$a(')`
  # the `$` starts a TCL-style variable even though the last byte is a digit. Getting that wrong hides
  # statements behind `EXPLAIN CREATE VIRTUAL TABLE v USING m(a ?1$a(')); ...; SELECT $b(')`, whose
  # module arguments accept any token sequence (audit 2026-11-28 #1; measured on exqlite's SQLite).
  defp id_tail?(<<>>), do: false

  defp id_tail?(acc)
       when byte_size(acc) >= 3 and binary_part(acc, byte_size(acc), -3) == <<0xEF, 0xBB, 0xBF>>,
       do: id_tail?(binary_part(acc, 0, byte_size(acc) - 3))

  defp id_tail?(acc) do
    c = :binary.last(acc)

    (c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_ or c == ?$ or c >= 0x80) and
      not numbered_parameter_end?(acc, byte_size(acc))
  end

  # True when `acc[0, size)` ends in `?` + one or more ASCII digits. Scans back over the digits only.
  defp numbered_parameter_end?(acc, size), do: numbered_parameter_end?(acc, size, 0)

  defp numbered_parameter_end?(_acc, 0, _digits), do: false

  defp numbered_parameter_end?(acc, size, digits) do
    case :binary.at(acc, size - 1) do
      d when d in ?0..?9 -> numbered_parameter_end?(acc, size - 1, digits + 1)
      ?? -> digits > 0
      _ -> false
    end
  end

  # What follows the sigil of an SQLite variable, mirroring `sqlite3GetToken`'s CC_DOLLAR/CC_VARALPHA
  # branch (sqlite3.c, built WITHOUT SQLITE_OMIT_TCL_VARIABLE): identifier characters (ASCII
  # alphanumerics, `_`, `$`, any byte >= 0x80) extend the name; `::` is skipped over inside it; and a
  # `(` after at least one name character starts the TCL form, which consumes bytes up to the first
  # whitespace or `)` (the `)` is part of the token; hitting whitespace first makes the token illegal,
  # which makes SQLite stop with an error, so over- or under-consuming there cannot hide a statement
  # that would have run). Anything else ends the token without being consumed.
  defp variable_token(<<c, rest::binary>>, n, acc)
       when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_ or c == ?$ or c >= 0x80,
       do: variable_token(rest, n + 1, acc <> <<c>>)

  defp variable_token(<<"::", rest::binary>>, n, acc), do: variable_token(rest, n, acc <> "::")

  defp variable_token(<<?(, rest::binary>>, n, acc) when n > 0, do: tcl_variable(rest, acc <> "(")
  defp variable_token(rest, _n, acc), do: {acc, rest}

  defp tcl_variable(<<?), rest::binary>>, acc), do: {acc <> ")", rest}

  defp tcl_variable(<<c, rest::binary>>, acc) when c in [?\s, ?\t, ?\n, ?\v, ?\f, ?\r],
    do: {acc, <<c, rest::binary>>}

  defp tcl_variable(<<c, rest::binary>>, acc), do: tcl_variable(rest, acc <> <<c>>)
  defp tcl_variable(<<>>, acc), do: {acc, <<>>}

  defp until(bin, delim, acc) do
    case :binary.match(bin, delim) do
      {at, len} ->
        {binary_part(bin, 0, at + len), binary_part(bin, at + len, byte_size(bin) - at - len)}

      :nomatch ->
        {bin <> acc, <<>>}
    end
  end

  defp emit(acc, out) do
    case String.trim(acc) do
      "" -> out
      stmt -> [stmt | out]
    end
  end

  # The statements of `sql` as SQLite would run them, for the two questions "how many" and "could an
  # earlier one have committed". `split_statements/1` over-splits on purpose (it is a gate), which is
  # wrong for COUNTING in two ways, both handled here:
  #
  #   * a fragment that is only a comment or an empty statement is not a statement
  #     (`Fathom.SqlLead.strip/1 == ""`, the head classifiers' own definition of "nothing there");
  #   * a `CREATE TRIGGER` body is ONE statement that contains `;`, so its tail fragments (everything
  #     up to and including the closing `END`) are folded into it. SQLite's grammar has no other
  #     statement with a top-level `;` inside it. A trigger with no closing `END` swallows the rest,
  #     which is the right answer: SQLite refuses it as incomplete input.
  defp statement_fragments(sql) do
    fragments =
      sql
      |> split_statements()
      |> Enum.reject(&(Fathom.SqlLead.strip(&1) == ""))

    # Folding only matters with two or more fragments: `merge_trigger_bodies/1` of one fragment is
    # that fragment, trigger or not (the head is kept, and the tail it would drop is empty). Skipping
    # it avoids `trigger_create?/1`'s strip + Unicode downcase + regex for the single-fragment
    # statement whose `;` is followed by a comment or a literal (2026-12-07 perf review #13). Exactly
    # equivalent, so it changes nothing the multi-statement gate decides.
    case fragments do
      [_, _ | _] -> merge_trigger_bodies(fragments)
      _ -> fragments
    end
  end

  defp merge_trigger_bodies([]), do: []

  defp merge_trigger_bodies([first | rest]) do
    if trigger_create?(first) do
      [
        first
        | rest
          |> Enum.drop_while(&(not trigger_end?(&1)))
          |> Enum.drop(1)
          |> merge_trigger_bodies()
      ]
    else
      [first | merge_trigger_bodies(rest)]
    end
  end

  defp trigger_create?(fragment) do
    code = fragment |> strip_lead_noise() |> this_statement_code("") |> String.downcase()
    Regex.match?(~r/\Acreate\s+(?:temp\s+|temporary\s+)?trigger\b/, code)
  end

  defp trigger_end?(fragment),
    do: Regex.match?(~r/\Aend\b/i, strip_lead_noise(fragment))

  # Could a statement of this script, other than the one that failed, have committed? Which one
  # failed is unknown, so: two or more statements and at least one that is not provably read-shaped.
  # See `run_script/5`'s error branch.
  defp script_may_have_committed?(sql) do
    case statement_fragments(sql) do
      [_, _ | _] = fragments -> Enum.any?(fragments, &(not read_shaped?(head(&1))))
      _ -> false
    end
  end

  # Does this single-statement string actually hold more than one statement? A string with no `;`
  # byte cannot, so the ordinary statement pays one `:binary.match` and nothing else. A `;` inside
  # a literal, identifier or comment is not a separator (the scanner tracks every quote form), and a
  # trailing `;`, empty statements and a trailing comment do not make a second statement
  # (`statement_fragments/1`).
  #
  # The common ORM/SDK shape is ONE statement ending in `;` (the libSQL Rust SDK appends one to every
  # statement), and the scanner walks the whole string byte by byte, trims with Unicode rules and
  # downcases the whole statement for the trigger check: a measured ~28.6 µs per 1 KB statement, 8x
  # the same statement without the `;` (perf audit 2026-11-19 #2, throwaway probe through
  # `execute/2`: 4.0 µs without, 32.6 µs with). So: when the FIRST `;` is followed only by ASCII
  # whitespace, the string has exactly one `;` and nothing after it, hence at most one non-empty
  # fragment, so it is one statement, with no scan. The proof leans on `;` being the only separator
  # (a `;` inside a quote is one too, which only lowers the count). Everything else, a comment or any
  # other byte after the `;`, falls through to the scanner unchanged, and the ASCII whitespace set is
  # a subset of what `String.trim/1` drops, so the scanner would have discarded the same tail.
  defp multiple_statements?(sql) do
    case :binary.match(sql, ";") do
      :nomatch ->
        false

      {pos, 1} ->
        rest = binary_part(sql, pos + 1, byte_size(sql) - pos - 1)
        not ascii_blank?(rest) and match?([_, _ | _], statement_fragments(sql))
    end
  end

  defp ascii_blank?(<<c, rest::binary>>) when c in [?\s, ?\t, ?\n, ?\r, ?\v, ?\f],
    do: ascii_blank?(rest)

  defp ascii_blank?(<<>>), do: true
  defp ascii_blank?(_), do: false

  defp multiple_statements_error do
    {:error,
     %Error{
       message:
         "execute accepts exactly one SQL statement; send several as a sequence (executescript)",
       code: "FILO_MULTIPLE_STATEMENTS",
       status: 400
     }}
  end

  # Introspects a statement without running it (the Hrana `describe` request, #34): its parameters,
  # result columns, and whether it's an EXPLAIN / read-only. `is_readonly` is the leading-keyword
  # classification (a SELECT/PRAGMA read vs a DML/DDL write) — the hint a libSQL client wants.
  #
  # DESCRIBE IS A STATEMENT PATH AND CARRIES THE SAME TWO GATES AS EXECUTE (expert review
  # 2026-08-24 #2, verified by execution). It used to run NONE of them — not the blocked-statement
  # check, not the revocation re-check — on the assumption that preparing a statement without
  # stepping it cannot have an effect. SQLite implements several pragmas OUTSIDE the VDBE, so they
  # take effect during `sqlite3_prepare` with no step at all. Measured on a real shard with the
  # tenant authorizer set:
  #
  #     before:                               writable_schema = 0, synchronous = 2
  #     describe "PRAGMA writable_schema=ON"  -> {:ok, %Describe{is_readonly: true}}
  #     describe "PRAGMA synchronous=OFF"     -> {:ok, %Describe{is_readonly: true}}
  #     after:                                writable_schema = 1, synchronous = 0
  #
  # So `describe` voided the pragma gate outright, and voided 2026-08-20 #22's per-statement
  # revocation floor — a revoked credential holding a live socket kept enumerating the tenant's
  # schema indefinitely. `describe` is reachable on both transports (`Filo.Request.handle/4`,
  # `%{"type" => "describe"}`).
  #
  # There is deliberately NO `:ro` write refusal here: a read-only client legitimately describes
  # a SELECT, and `blocked_statement/1` is what stops the pragma for every scope.
  @impl true
  def describe({_pid, _ref, conn, shard_id, _scope, token_version, _opts}, sql)
      when is_binary(sql) do
    with :ok <- describe_allowed(shard_id, token_version, sql) do
      do_describe(conn, sql)
    end
  end

  defp describe_allowed(shard_id, token_version, sql) do
    cond do
      # Expiry, per statement, beside the revocation floor (expert review 2026-09-29 #23):
      # `max_age` was only ever checked at `authorize/2`, once per WebSocket / baton chain.
      HranaAuth.expired?(token_version) ->
        {:error, token_expired(shard_id)}

      not HranaAuth.version_current?(shard_id, token_version) ->
        {:error,
         %Error{
           message: "the token for shard \"#{shard_id}\" has been revoked",
           code: "FILO_UNAUTHORIZED",
           status: 401
         }}

      blocked = blocked_statement(sql) ->
        {:error, blocked}

      denied = lifecycle_denied(shard_id) ->
        {:error, denied}

      # `describe` prepares the first statement and drops the tail exactly as `execute` does, so
      # `"select 1; garbage"` described fine (expert review 2026-11-07 #19).
      multiple_statements?(sql) ->
        multiple_statements_error()

      true ->
        :ok
    end
  end

  # THE TENANT-LIFECYCLE DENIES, RE-CHECKED PER STATEMENT (expert review 2026-08-24 #5).
  #
  # These live in `Fathom.Shards.ensure/1`, which runs once per CHECKOUT — and a checkout is
  # taken in `open/2` and released in `close/1`, i.e. once per Hrana stream. `HranaAuth`'s own
  # docstring claimed that was enough ("ensure/1 already re-checks the tombstone and suspension
  # gates on every checkout, so those two lifecycle denies did reach a live connection"). It is
  # the same reasoning error 2026-08-20 #22 corrected for token revocation: a django-libsql
  # stream lives for HOURS between requests, so per-checkout is per-session, not per-request.
  #
  # Two sequences it left open. An attacker holds a WS stream on `acme`; an operator suspends
  # `acme`; `Tenants.suspend/1` drains with a 5 s budget and the stream outlives it, so the
  # coordinator keeps serving and the attacker reads and writes indefinitely. And on a multi-node
  # fleet the control-plane call lands on whichever node the LB picked, while `Shards.drain/2`
  # and `Shards.stop/1` are local-`Registry` lookups that no-op elsewhere — so a suspend or a
  # delete issued on node A never touches the coordinator on node B, and a DELETED tenant's data
  # stays readable through the stream already open there.
  #
  # Both levers exist precisely for abusive or compromised clients, which is exactly the posture
  # of a client that already has a stream open. Two O(1) `:ets.member` reads, never Postgres —
  # the same cost argument that justified the revocation re-check beside it. The cross-node
  # coordinator-stop problem is tracked separately (`rebalance_commands` in
  # docs/component-notes.md); this makes it moot for correctness.
  defp lifecycle_denied(shard_id) do
    cond do
      Fathom.Tenants.tombstoned?(shard_id) -> open_error(:shard_tombstoned)
      Fathom.Tenants.suspended?(shard_id) -> open_error(:shard_suspended)
      true -> nil
    end
  end

  defp do_describe(conn, sql) do
    case Connection.describe(conn, sql) do
      {:ok, %{params: params, col_meta: col_meta}} ->
        {:ok,
         %Describe{
           params: params,
           cols: col_meta,
           is_explain: explain?(sql),
           is_readonly: not (dml?(head(sql)) or ddl?(head(sql)))
         }}

      {:error, reason} ->
        {:error, %Error{message: reason_to_string(reason), code: sqlite_code(reason)}}
    end
  end

  @impl true
  def close({pid, ref, conn, _shard_id, scope, _ver, opts}) do
    forget_txn_write(conn)
    forget_ddl_in_txn(conn)
    forget_dirty_signalled(conn)
    if opts.template?, do: Capture.forget(conn)

    # Read (and clear) BEFORE the branch, so the key never outlives the stream on either path.
    session_mutated? = take_session_mutated(conn)

    # With pooling on, hand the handle back to the coordinator's pool (checkin/4) instead of closing
    # it, so the next stream of this shard reuses it. NEVER pool a template handle — its DDL-capture
    # state is not part of what reset_for_reuse/2 scrubs. `checkin/4` owns the handle's fate (pool or
    # close); a plain `checkin/2` + local close is the non-pooled path, byte for byte as before.
    # Nor a handle carrying SESSION STATE `reset_for_reuse/2` cannot undo (expert review 2026-09-29
    # #6): a connection-local pragma this stream set, or TEMP objects. Checked here, in the stream
    # process, before the handle is handed off; such a handle is closed and the next stream opens
    # fresh, which is exactly the pre-pooling behaviour for that one handle.
    # One fused probe for the temp schema AND the autocommit flag (expert review 2026-10-20-2027
    # #18): was a `step` here plus a `transaction_status` in `rollback_if_open/1` below.
    {temp_empty?, autocommit?} =
      if connection_pool?() and not opts.template? and not session_mutated?,
        do: Connection.checkin_probe(conn),
        else: {false, true}

    if temp_empty? do
      # Stop THIS stream's watchdog, and DETACH (not release) its prepared statements so they travel
      # with the handle to the next stream (perf review 2026-10-14 #10: re-preparing them cost 41 vs
      # 24 us for a three-statement stream). They used to be finalized here because the coordinator
      # could not reach them; now it holds them with the handle, and every close of a pooled handle
      # is `Connection.close_pooled/1`, which finalizes them first — the `sqlite3_close_v2` invariant
      # `Connection.release_owner_state/1` describes still holds.
      handle = {conn, Connection.detach_statements(conn)}
      Connection.release_watchdog(conn)

      # Roll back any transaction this stream left open BEFORE the handle is pooled (expert review
      # 2026-09-18 #3). reset_for_reuse/2 also rolls back, but LAZILY on the NEXT reuse — so a handle
      # checked in mid-BEGIN would sit in the idle pool holding the SQLite write lock and pinning the
      # WAL for the whole idle interval, blocking every other :rw writer with SQLITE_BUSY and growing
      # the WAL unbounded. Like the finalize above, this MUST run here in the STREAM process — the
      # coordinator that owns the pool is the shard's fence authority and must never block on a tenant
      # SQLite call. A handle that will not roll back is not poolable: close it and take the
      # non-pooled checkin, so the next stream opens fresh.
      #
      # A DEAD COORDINATOR CANNOT TAKE THE HANDLE (expert review 2026-09-29 #22). `checkin/4` is a
      # cast and a cast to a dead pid is silently dropped, so the handle was never closed — and the
      # dead-coordinator case is not rare, it is exactly when Filo calls this: `Filo.Socket` and
      # `Filo.Stream` close their streams on the coordinator's DOWN (a self-fence, a tenant delete,
      # a crash). The leak held an fd, a mapped `-shm` and page cache for the life of a WebSocket,
      # and an extra open connection on a reopened inode stops the last close from checkpointing.
      # Close it here instead. The liveness check goes AFTER the cast (expert review 2026-10-12 #9):
      # checked before it, a coordinator dying between the check and the cast dropped the handle;
      # checked after, a coordinator that is gone by now is caught whether it died before or during
      # the cast, and `Connection.close` is idempotent, so closing a handle the coordinator also got
      # to is harmless. (A monitor + `demonitor(:info)` cannot replace `alive?` here: demonitor
      # signals are asynchronous, so it reports `true` even for an already-dead pid.) A coordinator
      # that dies with the cast still in its mailbox closes it in terminate
      # (`close_pending_checkins`); the residual is a cast landing in the instant between that drain
      # and the process exiting.
      case if(autocommit?, do: :ok, else: Connection.rollback_if_open(conn)) do
        :ok ->
          Shard.checkin(pid, ref, handle, scope)
          unless Process.alive?(pid), do: Connection.close_pooled(handle)

        {:error, _reason} ->
          Connection.close_pooled(handle)
          Shard.checkin(pid, ref)
      end
    else
      Connection.close(conn)
      Shard.checkin(pid, ref)
    end

    :ok
  end

  defp connection_pool?, do: Application.get_env(:fathom, :connection_pool, false)

  # Leading-keyword EXPLAIN detection for describe/2 (only ever called with binary sql).
  defp explain?(sql) do
    String.starts_with?(lead(sql, 7), "explain")
  end

  # --- migration capture (template shard only) ---

  # First arg is the handle's precomputed `template?` boolean (see stream_opts/1).
  defp capture(true, conn, sql, args) when is_binary(sql), do: observe(conn, sql, args)
  defp capture(_template?, _conn, _sql, _args), do: :ok

  defp observe(conn, sql, args) do
    case Capture.classify(sql) do
      :begin ->
        Capture.begin(conn, migrations_count(conn))

      :commit ->
        Capture.commit(conn, migrations_count(conn))

      :rollback ->
        Capture.rollback(conn)

      :other ->
        # Django's `INSERT INTO django_migrations` bookkeeping row is what marks a migration applied,
        # and its SQLite backend sometimes emits it AFTER the COMMIT (it has to commit before it can
        # re-enable FK checks). Route it to Capture.bookkeeping/4 so a buffer parked awaiting that row
        # is recorded — otherwise the count-rose boundary test reads the whole migration as a no-op
        # and the fleet silently never receives the version. Costs one count query on that single
        # statement; every other statement still takes the plain append. Note capture runs AFTER the
        # statement succeeded, so the count here already includes this INSERT.
        if Capture.bookkeeping?(sql) do
          Capture.bookkeeping(conn, sql, args, migrations_count(conn))
        else
          # Django's `post_migrate` writes (content types / permissions) carry the TEMPLATE's literal
          # `content_type_id`; resolve them to natural keys NOW, on the template connection, so the
          # buffer holds replay-safe idempotent statements (`Fathom.Migrator.PostMigrate`). Every
          # other statement is `[{sql, args}]` unchanged. Template stream only: `capture/4` never
          # reaches here for a tenant.
          for {s, a} <- PostMigrate.capture_pairs(sql, args, &content_type_keys(conn, &1)),
              do: Capture.append(conn, s, a)
        end
    end

    :ok
  rescue
    e ->
      Logger.warning("template capture failed: #{inspect(e)}")
      :ok
  catch
    :exit, reason ->
      Logger.warning("template capture unavailable: #{inspect(reason)}")
      :ok
  end

  # Per-stream config resolved ONCE at open (review 2026-07-23 #7 + #21): template?/1 re-cast
  # the CONSTANT configured template id through the ShardId regex on every successful statement
  # (and again at close), and block_tenant_ddl? re-read the app env per statement. Both are
  # operator config — a stream seeing a consistent value for its lifetime is the correct
  # semantic (the DDL guard / template identity never flip mid-stream), and every existing
  # test configures them before opening.
  defp stream_opts(template?, deferred?) do
    %{template?: template?, block_ddl?: block_tenant_ddl?(), deferred_sync?: deferred?}
  end

  # `shard_id` here is already canonical (normalized in open/1), so normalize the configured
  # template id the same way before comparing — otherwise a mixed-case `:template_shard_id` would
  # never match and capture would silently never fire (finding #19).
  defp template?(shard_id) do
    case Fathom.ShardId.cast(Application.get_env(:fathom, :template_shard_id)) do
      {:ok, template} -> template == shard_id
      :error -> false
    end
  end

  defp migrations_count(conn) do
    case Connection.query(conn, "SELECT count(*) FROM django_migrations", [], deadline: true) do
      {:ok, %{rows: [[n]]}} -> n
      _ -> 0
    end
  end

  # `%{id => {app_label, model}}` for the given `django_content_type` ids, read on the TEMPLATE
  # connection (its own table is the source of truth for the ids it just bound). Ids it cannot find
  # are simply absent, which `PostMigrate.capture_pairs/3` treats as "do not rewrite".
  defp content_type_keys(conn, ids) do
    case Connection.query(conn, PostMigrate.lookup_sql(ids), ids, deadline: true) do
      {:ok, %{rows: rows}} ->
        Map.new(rows, fn [id, app_label, model] -> {id, {app_label, model}} end)

      _ ->
        %{}
    end
  end

  # HTTP status hints (Filo surfaces them on the pipeline path — else the transport default): a bad
  # id is a client error (400); a full node is a retryable overload (503); anything else is a 500.
  @doc false
  def open_error(:invalid_shard_id),
    do: %Error{message: "invalid shard id", code: "FILO_SHARD_OPEN", status: 400}

  def open_error(:node_at_capacity),
    do: %Error{message: "node at capacity", code: "FILO_AT_CAPACITY", status: 503}

  # An over-rate NOVEL shard creation (finding #14): the caller is asking to mint a
  # brand-new shard faster than the node's budget. 429 (back off), not 503 — the node
  # is healthy and existing shards keep serving.
  def open_error(:novel_shard_rate_limited),
    do: %Error{message: "shard creation rate limited", code: "FILO_RATE_LIMITED", status: 429}

  # A drain is a routine, short-lived migration state ("the caller should retry
  # later"), not a server fault: 503, so client SDKs back off and retry instead of
  # treating every planned blue/green window as an error (expert review #33 — the
  # fallthrough's status-less error surfaced as the transport-default 500).
  def open_error(:draining),
    do: %Error{message: "shard draining", code: "FILO_DRAINING", status: 503}

  # The shard already holds its max concurrent streams (#26): one tenant can't monopolize a node's
  # streams. 503 (retry later) — a checked-in stream frees a slot, and the shard is otherwise healthy.
  def open_error(:shard_at_stream_capacity),
    do: %Error{message: "shard at stream capacity", code: "FILO_SHARD_BUSY", status: 503}

  # A suspended tenant (#20): administratively disabled, not a transient fault — 403 so the
  # client sees a distinct "forbidden" (a retry won't help; the operator must resume it).
  def open_error(:shard_suspended),
    do: %Error{message: "tenant suspended", code: "FILO_TENANT_SUSPENDED", status: 403}

  # A deleted tenant (#15): the shard is gone for good — 410 Gone, distinct from a 400/500, so
  # the client can tell "this tenant no longer exists" from "bad request" / "server error".
  def open_error(:shard_tombstoned),
    do: %Error{message: "tenant deleted", code: "FILO_TENANT_DELETED", status: 410}

  # Another node currently owns the lease (expert review 2026-08-01 #15). This is the SAME
  # class of routine, short-lived state as `:draining` above, and it fell through the catch-all
  # into a status-less error, which Filo's plug renders as a 500.
  #
  # The single largest producer is the migration engine: `ShardMigration.run/3` holds a
  # `migrator@<node>` lease for the whole drain → retain → pull → copy → replay → PUT →
  # cutover sequence. The holder is a LIVE node, so no steal-soon retry path applies. That made
  # every fleet schema rollout — the project's headline capability — a user-facing 500 in each
  # tenant's migration window, rather than a retry the client SDK backs off on.
  #
  # The owner is deliberately NOT in the message: it named the holding node, leaking internal
  # topology to a tenant.
  def open_error({:shard_held, _owner, _stealable_at}),
    do: %Error{
      message: "shard temporarily owned by another node; retry",
      code: "FILO_SHARD_HELD",
      status: 503
    }

  # A lazy migration another worker holds (`Shards.checkout` -> `{:shard_migrating, _}`): the same
  # routine retry-later class as `:shard_held` (expert review 2026-10-10 #H6).
  def open_error({:shard_migrating, _reason}),
    do: %Error{
      message: "shard is being migrated; retry",
      code: "FILO_SHARD_BUSY",
      status: 503
    }

  # The coordinator stopped between lookup and checkout and the bounded retry ran out.
  def open_error(:unavailable),
    do: %Error{
      message: "shard temporarily unavailable; retry",
      code: "FILO_UNAVAILABLE",
      status: 503
    }

  # Retryable open failures (expert review 2026-10-12 #13). These fell into the 500 catch-all, so
  # SDKs treated a transient storage/lease blip as permanent. All are "try again shortly":
  # a lease the storage backend could not grant right now, the 75 s cold-open `GenServer.call`
  # timing out, `:normal` (the coordinator stopped under a checkout and the bounded retry ran out),
  # and an open that exited mid-flight (`{:open_failed, {:exit, _}}`: a storage call timing out or
  # a peer dying). A raw exception in `{:open_failed, e}` is a code/data fault and stays a 500.
  # The reason is logged server-side only.
  def open_error({:lease_unavailable, _} = reason), do: retryable_open_error(reason)
  def open_error(:timeout), do: retryable_open_error(:timeout)
  def open_error(:normal), do: retryable_open_error(:normal)
  def open_error({:open_failed, {:exit, _}} = reason), do: retryable_open_error(reason)

  # The node runs the heartbeat but it cannot answer right now (booting or restarting): the open is
  # refused BEFORE it acquires anything, so no coordinator latches legacy liveness for life (expert
  # review 2026-11-07 #59). It clears when the Heartbeat is back, so it is a retry.
  def open_error({:heartbeat_unavailable, _} = reason), do: retryable_open_error(reason)

  # THE TYPED OPEN REFUSALS (follow-up to the 2026-11-07 batch D). These fell to the catch-all, so a
  # client got a 500 `FILO_OPEN_FAILED` for refusals that clear on a retry, and an SDK treats a 500 as
  # permanent. The open path stops with these reasons (`Shard.handle_continue(:open)`):
  #
  #   * `{:local_stat_failed, _}` — the warm-vs-cold stat failed (EIO, ESTALE, EACCES); the open
  #     refused before the lease or any pull so nothing was touched (expert review 2026-11-07 #21).
  #   * `{:retained_claim_failed | :retained_claim_unavailable, _}` — claiming a clean retained copy
  #     failed (a rename error, or the Retained server not answering).
  #   * `{:pull_failed, reason}` — the pull / promotion / sidecar step could not make the file
  #     available (`Shard.open_failure_reason/1`). `reason` is `:pull_temp_missing` (reaped temp: the
  #     retry re-pulls), a pull timeout/crash/exit/exception, `{:pull_temp_unreadable, _}`,
  #     `{:sidecar_write_failed, _}`, `{:etag_unavailable, _}`, or a raw storage error: all retryable.
  #     The recovery refusal window and a failed peer pull arrive as `{:open_failed, %UnderQuorum{}}`
  #     (`FILO_RECOVERING`, below), not here.
  #
  # EXCEPT the two that need an operator: `:sidecar_corrupt` and `:no_provenance` are a warm file whose
  # provenance cannot be trusted and could not be quarantined (`Materializer.await_pull/3` refuses
  # rather than adopt an unknown lineage). A retry reads the same file, so they get a stable
  # NON-retryable code, distinct from the unclassified `FILO_OPEN_FAILED`, so an SDK and an alert can
  # tell "will not heal" from "unknown". The reason is logged, never sent.
  def open_error({:local_stat_failed, _} = reason), do: retryable_open_error(reason)
  def open_error({:retained_claim_failed, _} = reason), do: retryable_open_error(reason)
  def open_error({:retained_claim_unavailable, _} = reason), do: retryable_open_error(reason)

  def open_error({:pull_failed, reason} = refusal)
      when reason in [:sidecar_corrupt, :no_provenance] do
    # Per client request while the shard stays unopenable: rate-limited per node (review #45).
    Fathom.LogLimiter.log(:open_unrecoverable, :error, fn ->
      "cannot open shard (needs an operator, a retry will not help): #{inspect(refusal)}"
    end)

    %Error{
      message: "shard needs operator repair; retrying will not help",
      code: "FILO_SHARD_UNRECOVERABLE",
      status: 500
    }
  end

  def open_error({:pull_failed, _} = reason), do: retryable_open_error(reason)

  # Peer recovery heard too few definite answers to rule out a fresher replica (expert review
  # 2026-10-12 #5). Deliberate and bounded (`:replication_recovery_underquorum_window_ms`): the
  # client retries while the partition heals. Its own code so a rig run or an SDK log can tell it
  # from a storage blip.
  def open_error({:open_failed, %Fathom.Shard.Replication.Recovery.UnderQuorum{}}),
    do: %Error{
      message: "shard recovering from a failover; retry",
      code: "FILO_RECOVERING",
      status: 503
    }

  # Anything unclassified: a generic 500 with a FIXED message. `inspect(reason)` used to go to the
  # tenant -- internal terms, file paths, node names -- and the status-less error rendered as a
  # 500 anyway. The reason is logged server-side (expert review 2026-10-10 #H6).
  def open_error(reason) do
    Fathom.LogLimiter.log(:open_failed, :error, fn -> "cannot open shard: #{inspect(reason)}" end)
    %Error{message: "cannot open shard", code: "FILO_OPEN_FAILED", status: 500}
  end

  defp retryable_open_error(reason) do
    Fathom.LogLimiter.log(:open_retryable, :warning, fn ->
      "shard open failed (retryable): #{inspect(reason)}"
    end)

    %Error{
      message: "shard temporarily unavailable; retry",
      code: "FILO_UNAVAILABLE",
      status: 503
    }
  end

  @doc """
  Resolves the shard id for a request. Primary: the **Host subdomain** (e.g.
  `acme.fathom.example` → `acme`), which is how libSQL clients address a database
  (`libsql-client` rejects unknown URL query params, so a subdomain is the only
  thing the WebSocket client can carry). The `?db=` / `x-fathom-shard` fallbacks are
  a curl/dev convenience gated by `:allow_shard_override` (off in prod — see
  `maybe_override/1`); otherwise a request resolves to the configured `:default_shard`, or **`nil`
  when none is set** — the prod fail-closed posture (finding #26), which `open/1` refuses with a 400
  rather than commingling the caller into a shared shard. The result is case-normalized (#19).
  Used as `Filo.Plug`'s `:open_arg`.
  """
  @spec shard_from_conn(Plug.Conn.t()) :: String.t() | nil
  def shard_from_conn(conn) do
    (shard_from_host(conn.host) || maybe_override(conn) || default_shard())
    |> normalize_resolved()
  end

  # The fallback shard when nothing else resolves. Unset (nil) in prod ⇒ a hostless/anonymous
  # request fails closed (open(nil) → 400) instead of commingling into a shared shard (finding #26);
  # dev/test set it to "demo" for curl/localhost convenience.
  defp default_shard, do: Application.get_env(:fathom, :default_shard)

  # Downcase the resolved id (finding #19) so routing names the same canonical shard the data path
  # opens, regardless of Host case. Nil-safe: a fail-closed nil default (finding #26) passes through
  # as nil. Validation stays at open/1 / ensure/1 — this only canonicalizes case.
  defp normalize_resolved(nil), do: nil
  defp normalize_resolved(id) when is_binary(id), do: String.downcase(id, :ascii)
  # Fail closed on any non-binary reaching the trust boundary (expert review #36):
  # Plug parses `?db[]=a` into a list and `?db[k]=v` into a map, and a
  # FunctionClauseError here crashed the whole resolve path (a remote 500 oracle
  # wherever the override is enabled). nil falls through to open(nil)'s 400.
  defp normalize_resolved(_other), do: nil

  # The `?db=` / `x-fathom-shard` fallbacks are an unauthenticated shard-selection primitive
  # (finding #4): a caller who reaches a node directly controls the Host, so a bare/IP host
  # forces this fallback and `?db=<victim>` would open any shard. Gate it behind config, off
  # by default (prod-safe); dev/test/curl opt in via `:allow_shard_override`. With it off, a
  # hostless request falls through to `@default_shard`, never an attacker-named one. The
  # LB-routed subdomain path above is unaffected — it is tried first and can't be overridden.
  defp maybe_override(conn) do
    if Application.get_env(:fathom, :allow_shard_override, false),
      do: shard_from_params(conn),
      else: nil
  end

  defp shard_from_host(host) do
    # A multi-label host like "acme.fathom.example" yields "acme"; bare hosts
    # ("localhost") and IPs are not shards. A trailing dot (a legal FQDN form
    # some clients/resolvers emit) is stripped FIRST — pre-fix "localhost." split to
    # ["localhost", ""] and promoted an otherwise-bare hostname to a shard, so the
    # same logical host routed to different shards with vs without the dot (expert
    # review #35). The sub-label and every label of the zone must be non-empty, so
    # ".."/leading-dot hosts never resolve.
    #
    # Expert review 2026-10-17 #27: the zone is normalised ONCE (see `serving_zone/0`) and the
    # host is cut at its first dot, instead of split/all?/join/downcase per request. The routing
    # outcome is pinned against a copy of the previous implementation in
    # test/fathom/shard_executor_host_routing_test.exs.
    host = String.trim_trailing(host, ".")

    with false <- ip?(host),
         {i, 1} when i > 0 <- :binary.match(host, "."),
         <<sub::binary-size(^i), ?., rest::binary>> <- host,
         true <- zone_matches?(rest, serving_zone()),
         true <- Fathom.ShardId.valid?(sub) do
      sub
    else
      _ -> nil
    end
  end

  # Expert review #13: the first label of ANY multi-label host used to select a
  # shard, so the primary tenant-selection path trusted a fully attacker-controlled
  # header with no domain anchoring — the same unauthenticated primitive finding #4
  # gated the ?db= override for, left open on the main path. With
  # `config :fathom, :shard_base_domain` set (prod: SHARD_BASE_DOMAIN, e.g.
  # "fathom.example"), the first label is promoted ONLY when the remaining labels
  # equal the serving zone; anything else fails closed to the default-shard chain.
  # nil (the dev/test default) keeps the unanchored behavior for localhost rigs.
  #
  # `rest` is the host after its first dot (non-empty: a trailing dot was trimmed and the host
  # has no empty label before it is compared). `{:zone, z}` is the lowercased, dot-trimmed zone.
  defp zone_matches?(rest, :any), do: rest != "" and not empty_label?(rest)
  defp zone_matches?(_rest, :none), do: false

  # ASCII-only, byte-exact after lowercasing A-Z (expert review 2026-11-07 #40). `String.downcase/1`
  # is Unicode: `String.downcase("fathom.networ\u212A") == "fathom.network"` (KELVIN SIGN folds to
  # `k`), so `Host: acme.fathom.networ<U+212A>` resolved to shard `acme` HERE while the LB — nginx's
  # `$host` lowercases ASCII only, and Bandit rejects only CR/LF/NUL in a header — hashed that Host
  # to a DIFFERENT backend and missed any LB pin entry for `acme`. No data is read across tenants
  # (the lease and the epoch fence still hold), but the node then served a shard it was not routed
  # (extra lease contention, a rebalancer-pin bypass). The two sides must agree on Host identity, and
  # the LB's is ASCII.
  defp zone_matches?(rest, {:zone, zone}), do: String.downcase(rest, :ascii) == zone

  # The previous implementation required EVERY label of the host non-empty; for the unanchored
  # (`:any`) case that still means no ".." and no leading dot in `rest`.
  defp empty_label?(rest), do: String.starts_with?(rest, ".") or String.contains?(rest, "..")

  # The serving zone, normalised once per distinct `:shard_base_domain` value and memoised in
  # :persistent_term keyed by that raw value (a config change, e.g. a test's put_env, is a new key,
  # so there is nothing to invalidate; the set of values a node ever sees is tiny).
  #
  #   * `:any`  -- unset (dev/test default), or blank: runtime.exs treats a blank env var as unset
  #     (round-2 #35) and this is the belt for a blank value arriving through any other path. The
  #     misconfiguration is logged ONCE, when the value is first normalised (it used to log on every
  #     request).
  #   * `:none` -- a zone with an empty INNER label ("a..b"): no host can equal it, because the
  #     host's labels must all be non-empty. Fails closed, exactly as before.
  #   * `{:zone, z}` -- compare `String.downcase(rest) == z`.
  defp serving_zone do
    raw = Application.get_env(:fathom, :shard_base_domain)
    key = {__MODULE__, :serving_zone, raw}

    case :persistent_term.get(key, :unset) do
      :unset ->
        zone = normalize_zone(raw)
        :persistent_term.put(key, zone)
        zone

      zone ->
        zone
    end
  end

  defp normalize_zone(nil), do: :any

  defp normalize_zone(raw) do
    case raw |> String.trim() |> String.trim_leading(".") |> String.trim_trailing(".") do
      "" ->
        Logger.warning("shard_base_domain is blank; treating as unset (misconfig)")
        :any

      normalized ->
        if "" in String.split(normalized, "."),
          do: :none,
          else: {:zone, String.downcase(normalized, :ascii)}
    end
  end

  defp shard_from_params(conn) do
    conn = Plug.Conn.fetch_query_params(conn)

    case conn.query_params["db"] do
      # Only a plain string selects a shard — `?db[]=`/`?db[k]=` arrive as list/map
      # and must not crash resolution (expert review #36).
      db when is_binary(db) -> db
      _ -> conn |> Plug.Conn.get_req_header("x-fathom-shard") |> List.first()
    end
  end

  # A dotted-quad must start with a digit, so a name host never reaches the regex (expert review
  # 2026-10-19 #22): probe, 426 ns -> 6 ns per call on "acme.fathom.example"; an IP host still pays
  # the regex (477 ns), as before. Same verdict for every input.
  defp ip?(<<c, _::binary>> = host) when c in ?0..?9, do: host =~ ~r/^\d+\.\d+\.\d+\.\d+$/
  defp ip?(_host), do: false

  # A read-only statement (SELECT / read PRAGMA) returns columns but mutates nothing → report no
  # affected rows / rowid (SQLite otherwise leaks the previous write's counters). But an
  # `INSERT/UPDATE/DELETE ... RETURNING` returns columns AND mutates, so classifying by
  # "returns columns" alone reported affected_row_count 0 / last_insert_rowid nil / rows_written 0
  # for every RETURNING write (expert review 2026-07-14 #42). exqlite exposes no
  # `sqlite3_stmt_readonly`, so use the leading DML keyword: a column-returning statement is
  # read-only unless it is a mutation.
  defp to_stmt_result(
         %{
           columns: cols,
           col_meta: col_meta,
           cols_encoded: cols_encoded,
           rows: rows,
           row_count: row_count,
           num_changes: changes,
           last_insert_rowid: rowid
         },
         dml?
       ) do
    read_only? = cols != [] and not dml?

    %StmtResult{
      # `%{name:, decltype:}` per column: a libSQL client feeds the decltype to its type
      # converters (Python's `sqlite3` `date` / `datetime` / `bool`), so a null there turns a raw
      # cursor's dates into strings.
      cols: col_meta,
      # Pre-built wire form from the statement cache (expert review 2026-10-19 #10): filo splices
      # it instead of rebuilding a map per column on every execution.
      cols_encoded: cols_encoded,
      rows: rows,
      affected_row_count: if(read_only?, do: 0, else: changes),
      last_insert_rowid: if(not read_only? and changes > 0, do: rowid, else: nil),
      # Counted once during collect — the old `length(rows)` here was a second full O(R)
      # walk of the just-materialized list (review 2026-07-23 #16).
      rows_read: row_count,
      rows_written: if(read_only?, do: 0, else: changes)
    }
  end

  @dml_prefixes ~w(insert update delete replace)

  # Leading-keyword mutation detection so a `... RETURNING` write is classified as a mutation, not
  # a query. A CTE-prefixed `WITH ... INSERT` is not detected HERE (this runs before the gates, and
  # a CTE needs a scan); `run_statement/5` adds it through `cte_dml?/2` once the statement has
  # passed them.
  defp dml?(head), do: Enum.any?(@dml_prefixes, &String.starts_with?(head, &1))

  # Is a `WITH` statement's MAIN statement INSERT/UPDATE/DELETE/REPLACE? The CTE list is
  # `name [(cols)] AS [[NOT] MATERIALIZED] (body) {, …}` followed by the main statement, so the main
  # verb is the first word after a closing `)` at depth 0 that is not `AS` / `NOT` / `MATERIALIZED`
  # and not preceded by `,`. Quotes, `[…]`, both comment forms and nested parentheses are skipped,
  # so a `)` or a DML word inside a literal, an identifier or a comment cannot mislead it. An
  # unparseable statement is "not DML": SQLite refuses or runs it, and the durability path never
  # depends on this (`wrote?/4` decides it from `num_changes`).
  defp cte_dml?(sql, "with" <> _) do
    <<_with::binary-size(4), rest::binary>> = strip_lead_noise(sql)
    cte_main_verb(rest, 0) in @dml_prefixes
  end

  defp cte_dml?(_sql, _head), do: false

  defp cte_main_verb(<<>>, _depth), do: nil

  defp cte_main_verb(<<"--", rest::binary>>, depth) do
    {_comment, rest} = until(rest, "\n", "")
    cte_main_verb(rest, depth)
  end

  defp cte_main_verb(<<"/*", rest::binary>>, depth) do
    {_comment, rest} = until(rest, "*/", "")
    cte_main_verb(rest, depth)
  end

  defp cte_main_verb(<<q, rest::binary>>, depth) when q in [?\', ?\", ?`] do
    {_literal, rest} = quoted(rest, q, "")
    cte_main_verb(rest, depth)
  end

  defp cte_main_verb(<<?[, rest::binary>>, depth) do
    {_identifier, rest} = until(rest, "]", "")
    cte_main_verb(rest, depth)
  end

  defp cte_main_verb(<<?(, rest::binary>>, depth), do: cte_main_verb(rest, depth + 1)
  defp cte_main_verb(<<?), rest::binary>>, 1), do: cte_after_group(skip_noise(rest))
  defp cte_main_verb(<<?), rest::binary>>, depth), do: cte_main_verb(rest, depth - 1)
  defp cte_main_verb(<<_, rest::binary>>, depth), do: cte_main_verb(rest, depth)

  # Just past a `)` that closed a depth-0 group: a `,` starts the next CTE, `AS` / `NOT` /
  # `MATERIALIZED` means the `)` closed a column list and the body is still to come, and anything
  # else is the main statement's verb.
  defp cte_after_group(<<?,, rest::binary>>), do: cte_main_verb(rest, 0)

  defp cte_after_group(bin) do
    case read_word(bin, "") do
      {"", _rest} -> nil
      {word, rest} when word in ["as", "not", "materialized"] -> cte_main_verb(rest, 0)
      {word, _rest} -> word
    end
  end

  defp read_word(<<c, rest::binary>>, acc) when c in ?a..?z or c in ?A..?Z or c == ?_,
    do: read_word(rest, <<acc::binary, c>>)

  defp read_word(rest, acc), do: {String.downcase(acc), rest}

  defp skip_noise(<<c, rest::binary>>) when c in [?\s, ?\t, ?\n, ?\r, ?\f], do: skip_noise(rest)

  defp skip_noise(<<"--", rest::binary>>) do
    {_comment, rest} = until(rest, "\n", "")
    skip_noise(rest)
  end

  defp skip_noise(<<"/*", rest::binary>>) do
    {_comment, rest} = until(rest, "*/", "")
    skip_noise(rest)
  end

  defp skip_noise(bin), do: bin

  # ANALYZE / REINDEX write the file but set no `sqlite3_changes()` of their own, like DDL.
  @maintenance_prefixes ~w(analyze reindex)
  defp maintenance?(head), do: Enum.any?(@maintenance_prefixes, &String.starts_with?(head, &1))

  # THE FENCE'S OWN PREDICATE. Deliberately separate from `dml?/1`, and deliberately FAIL-CLOSED.
  #
  # `Fathom.Shard.WriteFence` is the circuit breaker that stops a provably-stealable node from
  # ACKing writes a peer will quarantine on partition-heal. Unlike the `:ro` scope it has NO engine
  # backstop — SQLite refuses a write on a `mode: :readonly` handle no matter how the SQL is
  # spelled, but a fenced shard's handle is perfectly writable, so this predicate IS the entire
  # enforcement. Two holes were verified by execution (expert review 2026-08-26 #1):
  #
  #   * `WITH src(v) AS (VALUES (?1)) INSERT INTO t(x) SELECT v FROM src` mutates
  #     (num_changes: 1) while `lead(sql, 7)` is "with sr" — matching no `@dml_prefixes` and no
  #     `@ddl_leads`, so `write? == false` and the fence was never consulted.
  #   * `execute_sequence/2` never consulted the fence at all.
  #
  # WHY NOT JUST ADD "with" TO @dml_prefixes: `dml?/1` also drives `to_stmt_result/2`'s
  # `read_only?`, so a read-only `WITH … SELECT` would start reporting the inherited
  # `sqlite3_changes()` as `affected_row_count` — re-opening the defect fixed by 2026-07-14 #42
  # from the other side. The two questions are genuinely different: "did this statement mutate"
  # wants to be precise, "might this statement mutate" wants to be paranoid.
  #
  # So this returns true for anything NOT known to be a pure read. The trade is explicit: while a
  # shard is fenced, a read-only CTE (and any statement whose head this file does not recognise) is
  # also refused — on a node that has already lost its lease and is returning 503s for writes
  # anyway. Refusing a read there is cheap; ACKing a write that will be quarantined is not.
  defp write_candidate?(head), do: not read_shaped?(head)

  # The only statement heads that cannot mutate the tenant's data.
  #
  #   * `with` is absent ON PURPOSE — a CTE can prefix INSERT/UPDATE/DELETE, which is the bypass
  #     this predicate exists to close.
  #   * `pragma` and `analyze` are absent on purpose too, and were in the first draft of this list.
  #     A pragma ASSIGNMENT can change the file (`journal_mode`, `max_page_count`), and `ANALYZE`
  #     writes `sqlite_stat1`. Both are writes; on a fenced shard both should be refused.
  #   * Transaction control IS listed, but only for the STEALABLE fence. Refusing COMMIT there would
  #     not un-ACK anything — the statements inside the transaction were already gated individually —
  #     and refusing ROLLBACK would leave the stream's transaction open with no way to close it.
  #     Blocking them wedges clients without preventing a single write. The TERMINATE fence is the
  #     exception (expert review 2026-09-05 #29): its DML were accepted while the coordinator was
  #     healthy, so `do_execute/2` refuses a `commit_boundary?` statement THERE when `txn_wrote?/1`
  #     is set — do not "simplify" that clause away by trusting this list, which is written for the
  #     stealable case. ROLLBACK stays exempt in both.
  @read_shaped ~w(select explain begin commit rollback savepoint release)

  # The head this reads must be AS LONG AS THE LONGEST verb, or `String.starts_with?/2` can never
  # match it: a 7-char head cannot start with 8-char "rollback" or 9-char "savepoint", so both fell
  # through to `write_candidate? == true` and a fenced shard 503'd a client's ROLLBACK/SAVEPOINT —
  # abandoning the connection instead of letting it cleanly abort/checkpoint the transaction (the
  # `write_candidate?/1` caller used a hard-coded `lead(sql, 7)`; expert review 2026-09-05 follow-up).
  # Derived from the list so a longer verb added later stays covered — do NOT hard-code it back.
  @read_shaped_lead @read_shaped |> Enum.map(&byte_size/1) |> Enum.max()

  defp read_shaped?(head), do: Enum.any?(@read_shaped, &String.starts_with?(head, &1))

  # --- statement gate (expert review 2026-08-01 #1, #7, #8) ---------------------------------
  #
  # `String.trim_leading/1` removes whitespace, NOT SQL comments, so every leading-keyword
  # classifier here was defeated by a `/* c */` or `-- c\n` prefix. That was only a
  # *durability* miss for the whitelists (an unrecognized head falls through to the
  # conservative "assume it wrote" path), but for the two AUTHORIZATION gates riding
  # `dml?/ddl?` — the `:ro` refusal and `:block_tenant_ddl` — it was a bypass:
  # `/* c */ INSERT …` classified as a read.
  #
  # Hot path: this runs on every statement, so the common case (a statement starting with a
  # letter) costs one extra 2-byte match over the previous `trim_leading`. Only a statement
  # that actually opens with a comment pays the scan.
  #
  # `head/1` is that normalisation plus a bounded, ASCII-only lowercase of the first @head_bytes
  # BYTES (expert review 2026-10-17 #11). Every keyword the classifiers match is ASCII and
  # SQLite's tokenizer folds only ASCII case, so a byte cut and `:ascii` downcase classify exactly
  # as the old grapheme slice + Unicode downcase did, minus the grapheme walk -- and a Unicode
  # fold (U+212A KELVIN SIGN -> "k") no longer makes a non-ASCII spelling match a keyword SQLite
  # would not. A cut mid-codepoint is harmless: nothing compares past an ASCII keyword prefix. It
  # is computed ONCE per statement in `do_execute/2` and passed to the prefix classifiers.
  @head_bytes 12

  # The head must reach the end of the longest `@read_shaped` verb or that verb can never match
  # (the 2026-09-05 ROLLBACK/SAVEPOINT regression). It is the SINGLE normaliser every classifier and
  # authorization gate reads (expert review 2026-10-20 #35 shortened it from 40 to 12 bytes: the
  # longest verb any classifier matches is 9, `savepoint`; `rolls_back?/2` needs the longer form of a
  # rollback and reads it through `SqlLead.rollback_to_savepoint?/1`). Do not add a second normaliser.
  if @head_bytes < @read_shaped_lead,
    do: raise("@head_bytes shorter than the longest @read_shaped verb")

  defp head(sql) when is_binary(sql) do
    stripped = strip_lead_noise(sql)
    stripped |> binary_part(0, min(byte_size(stripped), @head_bytes)) |> String.downcase(:ascii)
  end

  defp lead(sql, n) do
    head = head(sql)
    binary_part(head, 0, min(n, byte_size(head)))
  end

  # Normalize the FRONT of a statement to the first byte SQLite's parser will actually run:
  # strip, in a loop, insignificant leading whitespace, both SQL comment forms, AND empty
  # statements (a bare `;` — `ecmd ::= SEMI` in SQLite's grammar, so `;PRAGMA …` parses and RUNS
  # the pragma). Every head classifier and every authorization gate keys on this one function
  # (via `lead/2` or directly), so a prefix trick cannot be seen through by one classifier and
  # missed by another — the defect class of expert review 2026-08-20 #19, 2026-08-24 #1, and
  # 2026-09-05 #1. The last was the leading `;`, verified by execution: `;PRAGMA
  # max_page_count=777` ran the pragma while the gate saw head ";pragma" and matched nothing.
  # Lives in `Fathom.SqlLead` since expert review 2026-09-29 #18, so the migration capture's lint
  # uses the SAME definition of "where the statement starts" (see that module).
  defp strip_lead_noise(sql), do: Fathom.SqlLead.strip(sql)

  # Verbs a tenant may never run. `attach`/`detach` are the cross-tenant read+write breach
  # (#1); `vacuum` covers `VACUUM INTO '<any path>'`, an arbitrary-file-write primitive that a
  # read-only handle does NOT stop (#8). All three are already denied by the authorizer on the
  # tenant handle — this list exists so the client gets a code it can act on.
  @blocked_verbs ~w(attach detach vacuum)

  # Pragma ASSIGNMENTS a tenant may set. An allow-list, not a deny-list: the pragmas that
  # matter are fathom's own safety mechanisms, and every one of them was re-settable by
  # client SQL (verified — `max_page_count=999999999` defeated the size cap,
  # `synchronous=OFF` defeated per-commit durability, and `journal_mode=DELETE` is a DURABLE,
  # database-level change that `control_statement?/1` classified as clean, so an idle
  # `drop_clean` discarded the local copy without flushing).
  #
  # These are the connection-local pragmas a real client legitimately sets: Django's SQLite
  # backend issues `foreign_keys` and, during migrations, `legacy_alter_table` and
  # `defer_foreign_keys`. READ forms (`PRAGMA synchronous`, `PRAGMA table_info(t)`) are
  # always allowed — only assignment is gated. Widen with `:tenant_pragma_allow` rather than
  # editing this list, so a client that needs one more knob does not need a fathom release.
  # `user_version`/`application_id` are deliberately ALLOWED for a `:rw` stream. `user_version`
  # is fathom's own O(1) schema-version gate, and stamping it through the data path is a
  # documented, tested capability — expert review #15 fixed the opposite bug (the stamp being
  # classified as clean and then LOST on an idle drop), and shard_durability_test.exs pins the
  # round trip. The hole finding #7 actually named is a READ-ONLY credential rewriting the gate,
  # and that is closed at the engine: a `:ro` stream gets a `mode: :readonly` handle, so SQLite
  # refuses the write outright. `:block_tenant_ddl` remains the lever for "schema evolution goes
  # through the migration engine, not the tenant".
  #
  # `schema_version` WAS in this list and is NOT fathom's stamp — do not re-add it (expert review
  # 2026-08-24 #4, verified by execution). It was admitted here on the reasoning above, but
  # fathom's three-place stamp is `django_migrations`, `PRAGMA user_version`, and
  # `shards.schema_version` — the last being a POSTGRES COLUMN, not a SQLite pragma. `PRAGMA
  # schema_version` is SQLite's internal schema cookie: the engine compares it on every statement
  # to decide whether a cached prepared statement must be recompiled, and SQLite's own
  # documentation says "Misuse of this pragma can result in database corruption." Verified with
  # the tenant authorizer set: `PRAGMA schema_version = 999` succeeded, persisted to the file
  # header, and a second connection read back 999.
  #
  # Freezing it defeats the engine half of review 2026-07-24 #17. That fix purges the statement
  # cache on DDL THIS executor sees; a schema change made on ANOTHER stream is caught only by
  # `prepare_v2` recompilation, which keys on this cookie. Frozen, a cached statement keeps its
  # pre-ALTER column list, so `SELECT *` returns pre-ALTER columns for post-ALTER rows — the same
  # class as the recorded `Copy.migrate/4` "no such table: app_thing" incident, and reachable
  # from the migration replay and the coordinator's snapshot connections too.
  #
  # Django does not need it: `test/support/fixtures/django_migrate_capture.json`, captured from a
  # real `manage.py migrate`, contains no `PRAGMA schema_version` at all (its only pragma is
  # `foreign_key_check`). It stays in `@durable_pragmas` on purpose — that list governs whether a
  # pragma write DIRTIES the shard, and if this one is ever reached again it must still flush.
  #
  # `wal_checkpoint` is a maintenance operation, not a safety defeat — it is the same
  # checkpoint the coordinator runs after each snapshot, and fathom's own durability tests
  # drive it through this path.
  #
  # `cache_size` is NOT here (expert review 2026-10-08 #8, measured). The `:shard_cache_size_kb`
  # ceiling is only each connection's starting value, and every Hrana stream is its own connection
  # with its own page cache, so a tenant of any scope raising it per stream grew node RSS with
  # streams x cache: six streams at `cache_size=-2000000` over a 125 MB shard took RSS from 174 MB
  # to 922 MB. Django does not set it. The bare read stays allowed; an operator who needs a client
  # to set it can widen with `:tenant_pragma_allow`.
  #
  # Nor is `temp_store` (expert review 2026-10-08 #9). `temp_store=MEMORY` moves the TEMP schema —
  # which the shard size cap does not cover — into node RAM: four 100 MB TEMP inserts took a node
  # from 166 MB to 584 MB RSS under a 50 MB cap. Django does not set it. (Capping TEMP itself at open
  # was built and measured: it forces SQLite to create every connection's temp database, +~85 KiB
  # per connection, which the served-density bench gate refused. That half is parked.)
  @tenant_pragma_allow ~w(foreign_keys defer_foreign_keys legacy_alter_table
                          recursive_triggers ignore_check_constraints
                          case_sensitive_like automatic_index reverse_unordered_selects
                          analysis_limit threads user_version application_id
                          wal_checkpoint incremental_vacuum shrink_memory)

  # Pragmas no configuration may re-open, checked BEFORE `extra_pragma_allow()` (expert review
  # 2026-08-24 #3). `query_only` is not merely another protective knob: on the one path where a
  # `:ro` handle cannot be opened `mode: :readonly` — a database whose `-wal` needs recovery —
  # it IS the read-only scope, and `Fathom.Shard.Connection` says so where it sets it. A
  # `:tenant_pragma_allow` entry naming it would silently convert every such stream's scope into
  # an advisory one, so the widening lever deliberately cannot reach it.
  #
  # `writable_schema`, `trusted_schema` and `cell_size_check` are the engine-hardening floor set
  # by `Fathom.Shard.Connection.maybe_harden/2` (expert review 2026-09-05 #3). Denying them here —
  # checked BEFORE `extra_pragma_allow()` — keeps a `:tenant_pragma_allow` config from widening a
  # tenant back into turning the floor off, and keeps the tenant from re-enabling `writable_schema`
  # to hand the node a hostile schema.
  #
  # `busy_timeout` is DENIED, not merely un-allowed (expert review 2026-09-29 #4). SQLite routes
  # `PRAGMA busy_timeout=N` to `sqlite3_busy_timeout()`, which REPLACES exqlite's cancellable busy
  # handler with the engine default — a bare sleep loop the watchdog's interrupt cannot cut
  # (2026-07-24 #1, pinned in `query_bounds_test`). That fix removed fathom's own use but left the
  # pragma on the tenant allow-list, so one tenant could set it huge, hold `BEGIN IMMEDIATE`, and park
  # a dirty-IO thread per blocked stream uninterruptibly; ten of them (`+SDio 10`) stall every
  # co-resident tenant's SQLite call. It also outlived the stream on a pooled handle, since
  # `reset_for_reuse`'s `set_busy_timeout` does not reinstall the handler. On the deny list so a
  # `:tenant_pragma_allow` config cannot re-open it either. The bare read form stays allowed.
  @tenant_pragma_deny ~w(query_only writable_schema trusted_schema cell_size_check busy_timeout)

  # SQLite spells an argument-taking READ the same way it spells a setter — `PRAGMA
  # table_info(t)` and `PRAGMA journal_mode(delete)` are syntactically identical — so the
  # gate cannot classify assignment-vs-read from the shape alone. These are the
  # introspection pragmas, which take an argument but mutate nothing; a client (Django's
  # schema editor and introspection layer especially) needs them.
  #
  # A BARE pragma (`PRAGMA journal_mode`, no argument) is a read and is never gated — it
  # discloses only this connection's own configuration.
  @tenant_pragma_introspect ~w(table_info table_xinfo table_list foreign_key_list index_list
                               index_info index_xinfo database_list collation_list
                               function_list module_list pragma_list compile_options
                               freelist_count page_count quick_check integrity_check
                               foreign_key_check stats optimize)

  defp introspect_pragma?(name), do: name in @tenant_pragma_introspect

  defp blocked_statement(sql) when is_binary(sql), do: blocked_statement(sql, head(sql))
  defp blocked_statement(_sql), do: nil

  # Security review 2026-11-10 #1. `fts3_tokenizer` stores or returns a raw tokenizer-module
  # pointer and SQLite allows both forms for a BOUND parameter even with the engine flag off, so a
  # tenant (a `:ro` one too) can disclose a code address or register one. With the `fathom_udf`
  # extension loaded its authorizer refuses the function by name at the engine
  # (native/fathom_udf/src/pragma_guard.rs, `function_denied`), however the SQL spells it. WITHOUT
  # the extension (dev/test, or a prod node booted with ALLOW_NO_UDF) exqlite's authorizer denies by
  # ACTION only and cannot express that, so this text gate is the only layer.
  #
  # A substring check on purpose, not a parser: SQLite has no identifier escape that spells the name
  # without those literal bytes, so quoting, comments and EXPLAIN cannot hide it. The only false
  # positive is a tenant with that word inside an inline string literal. Gated on the extension being
  # absent (one `Application.get_env` and a `:persistent_term` read) so the normal path pays nothing.
  # An open handle only lacks the extension when `Extension.path/0` is nil: with a path configured a
  # failed load fails the open.
  defp blocked_statement(sql, head) do
    if tokenizer_function_blocked?(sql) do
      %Error{
        message: "statement not permitted on a tenant shard",
        code: "FILO_STATEMENT_BLOCKED",
        status: 403
      }
    else
      blocked_by_head(sql, head)
    end
  end

  defp tokenizer_function_blocked?(sql) do
    not Fathom.Shard.Extension.available?() and Regex.match?(~r/fts3_tokenizer/i, sql)
  end

  defp blocked_by_head(sql, head) do
    cond do
      Enum.any?(@blocked_verbs, &String.starts_with?(head, &1)) ->
        %Error{
          message: "statement not permitted on a tenant shard",
          code: "FILO_STATEMENT_BLOCKED",
          status: 403
        }

      String.starts_with?(head, "pragma") ->
        blocked_pragma(sql)

      # EXPLAIN [QUERY PLAN] <inner>: SQLite runs the inner statement's PARSE-TIME pragmas (every
      # PragTyp_FLAG, synchronous, locking_mode, wal_autocheckpoint, hard_heap_limit, …) during
      # `sqlite3_prepare`, BEFORE the VDBE it then merely lists — so `EXPLAIN PRAGMA
      # synchronous=OFF` sets it, and `EXPLAIN PRAGMA query_only=OFF` flips a :ro handle's only
      # guard. Re-run the gate on the inner statement (recursively, so a nested EXPLAIN or
      # `EXPLAIN QUERY PLAN` is covered). EXPLAIN of a DML genuinely does NOT execute it, so this
      # touches only the blocked-verb / pragma gate, never the read/write classifiers (expert
      # review 2026-09-05 #2, verified by execution).
      String.starts_with?(head, "explain") ->
        case explain_inner(sql) do
          {:ok, inner} -> blocked_statement(inner)
          :not_explain -> nil
        end

      true ->
        nil
    end
  end

  # Strip a leading `EXPLAIN` (and an optional `QUERY PLAN`), returning `{:ok, inner}`; return
  # `:not_explain` when the head only looks like the keyword (an identifier that starts with
  # those bytes, e.g. `EXPLAINX`). The inner keeps its own leading noise — the recursive
  # `blocked_statement/1` re-normalizes it.
  defp explain_inner(sql) do
    case take_word(strip_lead_noise(sql), "explain") do
      {:ok, after_explain} -> {:ok, drop_query_plan(after_explain)}
      :error -> :not_explain
    end
  end

  defp drop_query_plan(sql) do
    with {:ok, after_query} <- take_word(strip_lead_noise(sql), "query"),
         {:ok, after_plan} <- take_word(strip_lead_noise(after_query), "plan") do
      after_plan
    else
      :error -> sql
    end
  end

  # `bin` begins with `word` (case-insensitive) followed by a token boundary — SQLite whitespace
  # or end-of-input. Returns {:ok, rest_after_word} or :error. The boundary check is what keeps
  # `EXPLAINX` (one identifier token to SQLite) from being read as the EXPLAIN keyword.
  defp take_word(bin, word) do
    wlen = byte_size(word)

    case bin do
      <<candidate::binary-size(^wlen), rest::binary>> ->
        if String.downcase(candidate) == word and word_boundary?(rest),
          do: {:ok, rest},
          else: :error

      _ ->
        :error
    end
  end

  # SQLite ends a keyword at the first byte that cannot be part of an identifier, NOT only at
  # whitespace: `EXPLAIN/**/PRAGMA x=1`, `EXPLAIN--c\nPRAGMA x=1` and `EXPLAIN QUERY/**/PLAN PRAGMA ...` all
  # parse as EXPLAIN [QUERY PLAN] <inner>. Accepting only whitespace here made those read as
  # `:not_explain`, so the text gate allowed an inner PRAGMA that SQLite then ran at prepare time
  # (audit 2026-11-22 #9; with the extension loaded the engine authorizer still refused it). An
  # identifier character (ASCII alphanumeric, `_`, `$`, any byte >= 0x80) keeps the word going, which
  # is what keeps `EXPLAINX` an identifier.
  defp word_boundary?(""), do: true

  defp word_boundary?(<<c, _::binary>>),
    do: not (c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_ or c == ?$ or c >= 0x80)

  # `PRAGMA [schema.]name = value` / `PRAGMA [schema.]name(value)` is an assignment;
  # `PRAGMA [schema.]name` alone is a read. SQLite accepts both setter forms, so both are
  # gated. The schema qualifier is stripped — `PRAGMA main.journal_mode=delete` sets the same
  # thing as `PRAGMA journal_mode=delete`.
  # THE NAME IS EXTRACTED STRUCTURALLY, NOT FROM A FIXED WINDOW (expert review 2026-08-20 #19).
  #
  # This used to be `String.slice(6, 200)` followed by `String.split(body, ["=", "("], parts: 2)`,
  # with a single-element result read as "no `=` and no `(` — a bare read". Insignificant
  # whitespace between PRAGMA and the name pushes the `=` past 200 characters, the split returns
  # one element, and the gate concludes "bare read" and executes the assignment.
  #
  # Verified against this project's own exqlite 0.37.0 with the tenant authorizer set:
  #
  #     "PRAGMA" <> String.duplicate(" ", 210) <> "max_page_count=12345"
  #     #=> gate: NOT BLOCKED; engine: PRAGMA max_page_count -> 12345
  #
  # Every protective pragma was settable that way: `max_page_count` defeats :shard_max_bytes (a
  # shard that keeps ACKNOWLEDGING writes past the cap and can never upload again — unbounded RPO
  # for that tenant AND a node-wide disk-fill outage for every co-tenant), `synchronous=OFF`
  # defeats per-commit durability, `wal_autocheckpoint=0` and `locking_mode=EXCLUSIVE` are
  # noisy-neighbour levers against the coordinator's flush path.
  #
  # Scanning to the first delimiter is also CHEAPER than the old slice: O(name) rather than
  # O(200), on a path that runs for every statement.
  defp blocked_pragma(sql) do
    {name_raw, tail} = pragma_name_and_tail(sql)
    name = String.downcase(name_raw)

    allowed? =
      name not in @tenant_pragma_deny and
        (name in @tenant_pragma_allow or name in @tenant_pragma_introspect or
           name in extra_pragma_allow()) and
        checkpoint_mode_ok?(name, tail)

    cond do
      allowed? ->
        nil

      # Nothing after the name but whitespace, comments or a terminator: a bare read, always allowed.
      bare_read_tail?(tail) ->
        nil

      true ->
        %Error{
          message: "PRAGMA #{name} cannot be set on a tenant shard",
          code: "FILO_PRAGMA_BLOCKED",
          status: 403
        }
    end
  end

  # `wal_checkpoint` is allowed for tenants ONLY in PASSIVE mode (expert review 2026-10-10 #33b).
  # `TRUNCATE`, `RESTART` and `FULL` block on the WAL and rewrite it to zero, so a tenant looping
  # `PRAGMA wal_checkpoint(TRUNCATE)` was a checkpoint-churn lever on the shared replication link.
  # PASSIVE never blocks and never truncates, so it stays. The bare read is always allowed. The
  # argument is matched against the closed set {PASSIVE} in the `(…)` or `= …` form, after the
  # statement tail was already isolated by `pragma_name_and_tail/1`; anything else (a quoted mode,
  # an unknown word, a second argument) is refused, so the gate fails closed.
  defp checkpoint_mode_ok?("wal_checkpoint", tail) do
    bare_read_tail?(tail) or Regex.match?(~r/\A\s*(?:\(\s*PASSIVE\s*\)|=\s*PASSIVE)\s*\z/i, tail)
  end

  defp checkpoint_mode_ok?(_name, _tail), do: true

  # `PRAGMA [schema.]name` — read STRUCTURALLY, tolerating insignificant whitespace and SQLite
  # quoting at every position an identifier may carry them. Returns {unquoted_name, tail}.
  #
  # THE WHITESPACE IS THE WHOLE POINT (expert review 2026-08-24 #1). The previous parser scanned
  # the name to the first `=`, `(`, `;` or whitespace and never treated `.` specially, so
  #
  #     PRAGMA main . writable_schema = ON
  #
  # yielded name_raw = "main" and tail = " . writable_schema = ON". `pragma_assignment?/1` trims
  # and sees "." — not "=" or "(" — concludes "bare read, always allowed", and the assignment
  # executed. Verified against exqlite with the tenant authorizer set: `writable_schema`,
  # `max_page_count` and `synchronous` were all settable that way, and `PRAGMA main. foo = 1`
  # (space only AFTER the dot) plus tab/newline variants worked identically. This is the same
  # defect class as 2026-08-20 #19 (the `String.slice(6, 200)` window), reintroduced by the
  # parser that replaced it — hence structural parsing rather than a third delimiter tweak.
  defp split_pragma_name(rest) do
    {first, after_first} = read_identifier(rest)

    case String.trim_leading(after_first) do
      "." <> after_dot -> after_dot |> String.trim_leading() |> read_identifier()
      _ -> {first, after_first}
    end
  end

  # A SQLite identifier: bare, "double-quoted", [bracketed], or `backticked`. Doubling escapes
  # the delimiter in the `"` and backtick forms; SQLite's `[...]` form has NO escape, so `]`
  # always closes it. The name is returned UNQUOTED, so `PRAGMA "writable_schema" = ON` compares
  # against the allow-list as `writable_schema`. Those quoted forms happened to fail closed
  # before this change (the name kept its quotes and matched nothing) — but only by accident,
  # and they would have failed OPEN the moment anyone added unquoting without fixing the parse.
  defp read_identifier(<<?", rest::binary>>), do: read_delimited(rest, ?", true, "")
  defp read_identifier(<<?`, rest::binary>>), do: read_delimited(rest, ?`, true, "")
  defp read_identifier(<<?[, rest::binary>>), do: read_delimited(rest, ?], false, "")
  defp read_identifier(bare), do: split_at_pragma_delim(bare, "")

  defp read_delimited(<<c::utf8, c2::utf8, rest::binary>>, close, true, acc)
       when c == close and c2 == close,
       do: read_delimited(rest, close, true, acc <> <<c::utf8>>)

  defp read_delimited(<<c::utf8, rest::binary>>, close, _doubling?, acc) when c == close,
    do: {acc, rest}

  defp read_delimited(<<c::utf8, rest::binary>>, close, doubling?, acc),
    do: read_delimited(rest, close, doubling?, acc <> <<c::utf8>>)

  # Unterminated quote. Return what we have: the name will not match the allow-list and the
  # statement is refused, which is the safe direction for a malformed identifier.
  defp read_delimited("", _close, _doubling?, acc), do: {acc, ""}

  # The bare pragma name runs to the first `=`, `(`, `;`, `.` or whitespace. `.` is a delimiter
  # so the unspaced `PRAGMA main.foreign_keys=ON` splits the same way the spaced form does —
  # without it, the name would read as "main.foreign_keys" and Django's own pragmas would 403.
  defp split_at_pragma_delim(<<c::utf8, rest::binary>>, acc)
       when c not in [?=, ?(, ?;, ?., ?\s, ?\t, ?\n, ?\r],
       do: split_at_pragma_delim(rest, acc <> <<c::utf8>>)

  defp split_at_pragma_delim(tail, acc), do: {acc, tail}

  # `{name, tail}` for a statement already known to lead with PRAGMA. The text after the keyword is
  # first reduced to THIS statement's code — comments removed, cut at the first unquoted `;` — and
  # only then parsed, so a comment can sit at no token boundary the parser has to know about.
  #
  # COMMENTS ARE SKIPPED, NOT CUT AT (expert review 2026-10-08 #1, verified by execution). Before,
  # the name parse and two tail checks each ran on raw text: `pragma_assignment?` looked only at
  # the tail's first non-blank byte, `argumentish_tail?` cut the statement at the first `;` with a
  # plain `String.split`, and the bare-name scan stopped at a `;` inside a comment. So
  # `PRAGMA synchronous /*;*/ = OFF`, `PRAGMA x -- ;\n = v` and `PRAGMA /*;*/ x = v` all read as
  # bare reads and SQLite ran the assignment. Every protective pragma was settable that way, from a
  # `:ro` token too, including the process-global `hard_heap_limit`, which then failed every
  # co-resident tenant's allocations with "out of memory" until the BEAM restarted (the limit can
  # only be lowered). The fifth parser defect in this gate, so the fix normalizes the input once,
  # with the same comment- and quote-aware rules as `split_statements/1`, rather than tweaking
  # another delimiter.
  defp pragma_name_and_tail(sql) do
    sql
    |> strip_lead_noise()
    |> String.slice(6..-1//1)
    |> this_statement_code("")
    |> String.trim_leading()
    |> split_pragma_name()
  end

  # Whether the tail after the pragma name is EMPTY, the only shape of a bare read: SQLite's pragma
  # grammar is `PRAGMA name [= value | (value)]`, so anything left is an argument, and for a name
  # the allow-list does not cover the gate refuses rather than guesses which kind. The tail comes
  # from `pragma_name_and_tail/1`, already comment-free and scoped to this statement, so a bare
  # read followed by unrelated batched statements stays a read: `PRAGMA journal_mode; UPDATE t SET a=1`.
  defp bare_read_tail?(tail), do: String.trim(tail) == ""

  # The code of the current statement with every comment removed (each replaced by a space, as
  # SQLite's tokenizer treats it), cut at the first `;` that is outside a quote or comment. Quoted
  # regions are kept whole so a `;` or `--` inside a literal neither ends the statement nor hides
  # what follows. An unterminated comment runs to end of input, as in SQLite.
  defp this_statement_code(<<>>, acc), do: acc
  defp this_statement_code(<<?;, _::binary>>, acc), do: acc

  defp this_statement_code(<<"--", rest::binary>>, acc) do
    {_comment, rest} = until(rest, "\n", "")
    this_statement_code(rest, acc <> " ")
  end

  defp this_statement_code(<<"/*", rest::binary>>, acc) do
    {_comment, rest} = until(rest, "*/", "")
    this_statement_code(rest, acc <> " ")
  end

  defp this_statement_code(<<q, rest::binary>>, acc) when q in [?\', ?\", ?`] do
    {chunk, rest} = quoted(rest, q, "")
    this_statement_code(rest, acc <> <<q>> <> chunk)
  end

  defp this_statement_code(<<?[, rest::binary>>, acc) do
    {chunk, rest} = until(rest, "]", "")
    this_statement_code(rest, acc <> "[" <> chunk)
  end

  # The same variable-token rule as `do_split/3`: its `(...)` form hides quotes, comments and `;`.
  defp this_statement_code(<<v, rest::binary>>, acc) when v in [?:, ?@, ?#] do
    {tok, rest} = variable_token(rest, 0, "")
    this_statement_code(rest, acc <> <<v>> <> tok)
  end

  defp this_statement_code(<<?$, rest::binary>>, acc) do
    if id_tail?(acc) do
      this_statement_code(rest, acc <> "$")
    else
      {tok, rest} = variable_token(rest, 0, "")
      this_statement_code(rest, acc <> "$" <> tok)
    end
  end

  defp this_statement_code(<<c::utf8, rest::binary>>, acc),
    do: this_statement_code(rest, acc <> <<c::utf8>>)

  # Not valid UTF-8: keep the byte — it is still "something after the name", so the gate refuses.
  defp this_statement_code(<<c, rest::binary>>, acc), do: this_statement_code(rest, acc <> <<c>>)

  # A `PRAGMA [schema.]user_version = N` / `(N)` ASSIGNMENT (not the bare read), for the
  # :block_tenant_ddl gate (#21). Reuses the same structural parse as blocked_pragma/1 so a prefix
  # trick (`;`, comments, `schema.`, insignificant whitespace) cannot slip an assignment past it.
  defp user_version_write?(sql, head) do
    if String.starts_with?(head, "pragma") do
      {name_raw, tail} = pragma_name_and_tail(sql)

      String.downcase(name_raw) == "user_version" and not bare_read_tail?(tail)
    else
      false
    end
  end

  # No non-binary catch-all: the only caller passes `%Stmt{sql: sql}` (a binary), and `do_execute/2`
  # has already called `dml?/1`/`ddl?/1` on it in the same `cond`, so `sql` is provably a binary
  # here. The clause was flagged dead once #29's `commit_boundary?(sql)` guard tightened the cond's
  # type inference; a non-binary would now raise (a loud should-never-happen) rather than silently
  # returning false and mis-gating a DDL.

  defp extra_pragma_allow, do: Application.get_env(:fathom, :tenant_pragma_allow, [])

  # The names `blocked_pragma/1` lets a tenant ASSIGN, minus the hard deny list — computed in the
  # same order as that function's `allowed?` (deny wins over every allow source).
  @tenant_pragma_assignable_base (@tenant_pragma_allow ++ @tenant_pragma_introspect) --
                                   @tenant_pragma_deny

  @doc """
  The pragma names a tenant may ASSIGN: `@tenant_pragma_allow`, `@tenant_pragma_introspect` and the
  operator's `:tenant_pragma_allow`, minus `@tenant_pragma_deny` — exactly what this module's text
  gate admits.

  `Fathom.Shard.Connection` hands this list to the `fathom_udf` extension's engine-level PRAGMA
  authorizer on every tenant handle (expert review 2026-10-08 #1, tier b), so the backstop and the
  gate are built from ONE list and cannot drift.
  """
  @spec tenant_pragma_assignable() :: [String.t()]
  def tenant_pragma_assignable do
    case extra_pragma_allow() do
      [] -> @tenant_pragma_assignable_base
      extra -> @tenant_pragma_assignable_base ++ (extra -- @tenant_pragma_deny)
    end
  end

  defp block_tenant_ddl?, do: Application.get_env(:fathom, :block_tenant_ddl, false)

  @ddl_leads ~w(create alter drop)

  # Leading-keyword schema-DDL detection (CREATE/ALTER/DROP — table/index/view/trigger). Cheap
  # slice, since this runs on every statement when strict mode is on. Comment-stripped: this
  # gates `:block_tenant_ddl`, which a `/* c */ CREATE TABLE` prefix defeated (#7).
  defp ddl?(head), do: Enum.any?(@ddl_leads, &String.starts_with?(head, &1))

  # The main schema's change counter, or nil if it cannot be read. Only ever called for a DDL
  # statement, so it adds two tiny queries to DDL and nothing to anything else.
  # DDL INSIDE AN EXPLICIT TRANSACTION (expert review 2026-10-01 perf #9, verified 2026-10-04).
  # The generation is bumped when the DDL statement runs, which is BEFORE its COMMIT. A sibling
  # stream that read in that window re-read the columns of the still-COMMITTED schema (correct at
  # the time) and cached them under the NEW generation; the COMMIT then bumped nothing, so the
  # sibling kept serving them. Measured: `BEGIN; ALTER TABLE t ADD COLUMN y`, sibling
  # `SELECT *`, `COMMIT`, sibling `SELECT *` -> columns ["id", "x"] over rows [1, "hello", "0"].
  # So a DDL that leaves a transaction open marks it, and the statement that ends the transaction
  # bumps again. Detected by the connection returning to autocommit rather than by SQL keyword,
  # so COMMIT, END, a RELEASE of the outermost savepoint and a ROLLBACK are all covered; a
  # ROLLBACK's extra bump only costs one round of re-reads. The mark is per connection, in this
  # stream's dictionary, like the statement cache: a stream that dies mid-transaction committed
  # nothing.
  defp bump_schema_gen(conn) do
    Fathom.Shard.SchemaGen.bump()

    unless Connection.autocommit?(conn),
      do: Process.put({__MODULE__, :ddl_in_txn, conn}, true)
  end

  defp bump_if_ddl_transaction_ended(conn) do
    key = {__MODULE__, :ddl_in_txn, conn}

    if Process.get(key) && Connection.autocommit?(conn) do
      Process.delete(key)
      Fathom.Shard.SchemaGen.bump()
    end

    :ok
  end

  # The statement path's bump rules (see `run_statement/5`), for a script that has just run: bump
  # when the main schema moved, then settle a `ddl_in_txn` mark left by an earlier statement that
  # this script's COMMIT / ROLLBACK ended. A script cannot be classified by its leading keyword, so
  # it is `PRAGMA schema_version` that decides, exactly as for one statement (expert review
  # 2026-11-07 #20). The review recommended an UNCONDITIONAL bump; that would make every cached
  # statement on every stream of every tenant on the node re-prepare after a data-only script too.
  defp bump_after_script(conn, schema_before) do
    case schema_version(conn) do
      v when is_integer(v) and v == schema_before -> :ok
      _ -> bump_schema_gen(conn)
    end

    bump_if_ddl_transaction_ended(conn)
  end

  # `close/1` MUST drop the mark (expert review 2026-11-07 #79): `Filo.Socket` runs every stream of
  # a WebSocket in one long-lived process, so a stream that abandoned `BEGIN; CREATE TABLE …` left
  # one dictionary entry per stream for the life of the socket, each pinning its `conn` NIF resource,
  # and a pooled handle's next stream inherited a spurious "DDL in a transaction" that cost a
  # node-wide bump. No bump is owed here: the transaction is rolled back with the stream, so the DDL
  # never committed and no sibling can have cached a column list that is not the committed one.
  defp forget_ddl_in_txn(conn), do: Process.delete({__MODULE__, :ddl_in_txn, conn})

  defp schema_version(conn) do
    case Connection.query(conn, "PRAGMA schema_version", [], deadline: true) do
      {:ok, %{rows: [[v]]}} when is_integer(v) -> v
      _ -> nil
    end
  end

  # `:busy` (the busy-timeout expiry from Connection) is the SQLite "database is locked"
  # condition; give it the human message a client expects instead of the inspected atom ":busy"
  # (expert review 2026-07-14 #3).
  defp reason_to_string(:busy), do: "database is locked"
  defp reason_to_string(reason) when is_binary(reason), do: reason
  defp reason_to_string(reason), do: inspect(reason)

  # Map an exqlite error reason to a real Hrana/libSQL error `code` string so a client's driver
  # can classify it (expert review 2026-07-14 #3): Django keys `IntegrityError` off
  # `SQLITE_CONSTRAINT*` and "database is locked"/`OperationalError` off `SQLITE_BUSY`, so
  # flattening everything to `SQLITE_ERROR` broke `get_or_create` race handling, unique/FK
  # violation handling, and busy-retry loops. exqlite surfaces the extended condition in the
  # message text (there's no result-code accessor), so classify on that; `:busy` is our own atom.
  defp sqlite_code(:busy), do: "SQLITE_BUSY"

  defp sqlite_code(reason) when is_binary(reason) do
    r = String.downcase(reason)

    cond do
      contains?(r, "unique constraint failed") -> "SQLITE_CONSTRAINT_UNIQUE"
      contains?(r, "foreign key constraint failed") -> "SQLITE_CONSTRAINT_FOREIGNKEY"
      contains?(r, "not null constraint failed") -> "SQLITE_CONSTRAINT_NOTNULL"
      contains?(r, "primary key constraint failed") -> "SQLITE_CONSTRAINT_PRIMARYKEY"
      contains?(r, "check constraint failed") -> "SQLITE_CONSTRAINT_CHECK"
      contains?(r, "constraint failed") -> "SQLITE_CONSTRAINT"
      contains?(r, "readonly") -> "SQLITE_READONLY"
      contains?(r, "disk is full") -> "SQLITE_FULL"
      contains?(r, "database is locked") or contains?(r, "database is busy") -> "SQLITE_BUSY"
      true -> "SQLITE_ERROR"
    end
  end

  defp sqlite_code(_), do: "SQLITE_ERROR"

  defp contains?(haystack, needle), do: String.contains?(haystack, needle)
end
