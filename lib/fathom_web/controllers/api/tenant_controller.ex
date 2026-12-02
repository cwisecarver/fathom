defmodule FathomWeb.Api.TenantController do
  @moduledoc """
  Authenticated JSON control-plane for tenant provisioning (expert review 2026-07-14 #21).

  Today tenants exist only as a side effect of traffic (novel-shard admission mints on first
  request). That's a fine data-path fallback but not a product surface — a platform customer needs
  to create/list/delete tenants and get a connection URL + token. This is that surface, on the
  `:4000` endpoint (separate from the Hrana data port), behind the same BasicAuth as `/admin`.

  Thin wrappers over the built machinery: `Fathom.Tenants.provision/1` (directory insert +
  fork-from-template birth #10 + token mint), `Fathom.Directory.list_page/1`/`get/1` (#22), and
  `Fathom.Tenants.delete/1` (#15). Ids are validated by `ShardId.cast` in those functions, so a
  malformed id is a 400, never an unsafe key.
  """
  use FathomWeb, :controller

  require Logger

  alias Fathom.{ApiKeys, Directory, HranaAuth, Snapshots, Tenants}

  # Per-action scope enforcement (expert review #8): the `api_actor` set by the router's :api_auth
  # plug must hold at least the action's required scope. read < manage < destroy. `destroy` gates the
  # irreversible data/backup operations (erase a tenant, overwrite live via restore, delete a
  # snapshot); `manage` the create/modify/credential operations; `read` the inspective ones.
  plug :require_scope

  @action_scopes %{
    index: :read,
    show: :read,
    list_snapshots: :read,
    status: :read,
    create: :manage,
    suspend: :manage,
    resume: :manage,
    fork: :manage,
    flush: :manage,
    create_snapshot: :manage,
    mint_token: :manage,
    rotate_token: :manage,
    revoke_token: :manage,
    delete: :destroy,
    restore: :destroy,
    drop_snapshot: :destroy
  }

  defp require_scope(conn, _opts) do
    # Default to the most restrictive scope for any unmapped action (fail closed).
    required = conn |> action_name() |> then(&Map.get(@action_scopes, &1, :destroy))
    required = template_credential_scope(conn, required)
    actor = conn.assigns[:api_actor]

    if actor && ApiKeys.scope_at_least?(actor.scope, required) do
      conn
    else
      conn
      |> put_status(:forbidden)
      |> json(%{error: "insufficient scope: this action requires #{required}"})
      |> halt()
    end
  end

  # A CREDENTIAL FOR THE CAPTURE TEMPLATE IS A FLEET-WIDE WRITE (expert review 2026-09-29 #19).
  # Every DDL a `:rw` template token runs is captured and, unless the data-migration lint flags it,
  # auto-advances HEAD onto EVERY shard — a `CREATE TRIGGER` on a tenant table is never flagged.
  # AGENTS.md calls the template "a fleet-wide poisoning vector", yet minting/rotating its token sat
  # at `manage`, below `destroy`, which only erases ONE tenant. So the credential actions on the
  # template require `destroy`. The id is normalized the way `ShardExecutor.template?/1` does, so a
  # mixed-case path cannot slip past.
  #
  # `create` and `fork` MINT ONE TOO (expert review 2026-10-08 #1's sibling, #3, verified by
  # execution). Both answer with `Tenants.tenant_result/2`, which carries a `:rw` token for the id
  # they just made, so the #19 fix was one door of three: a `manage` key POSTing
  # `{"shard_id": <template>}` got a template token back (201), and forking an attacker-built
  # tenant INTO the template id also seeded `template@HEAD`, which `:fork_from_template` copies into
  # every new tenant. Gated by the id each action TARGETS — `create`'s new id, `fork`'s `dst`;
  # forking FROM the template only reads it.
  defp template_credential_scope(conn, required) do
    with {:ok, raw} <- template_target(action_name(conn), conn.params),
         {:ok, id} <- Fathom.ShardId.cast(raw),
         {:ok, template} <- Fathom.ShardId.cast(Application.get_env(:fathom, :template_shard_id)),
         true <- id == template do
      :destroy
    else
      _ -> required
    end
  end

  # The id an action hands a fresh `:rw` credential for; params read as `create/2` and `fork/2` do.
  defp template_target(action, params) when action in [:mint_token, :rotate_token],
    do: {:ok, params["id"]}

  defp template_target(:create, params), do: {:ok, params["shard_id"] || params["id"]}
  defp template_target(:fork, params), do: {:ok, params["dst"] || params["to"]}
  defp template_target(_action, _params), do: :none

  # The mutating, high-blast-radius actions the audit log (#9) records. Reads (index/show/list) are
  # not audited.
  @audited_actions ~w(create delete suspend resume mint_token rotate_token revoke_token fork flush
                      restore create_snapshot drop_snapshot)a

  # Override the dispatch to write one audit event per mutating action (#9), attributing it to the
  # #8 api_actor + source IP with the action's real outcome (from the response status). After the
  # action, so a failed audit insert (best-effort) can never affect the response.
  def action(conn, _opts) do
    conn = apply(__MODULE__, action_name(conn), [conn, conn.params])
    maybe_audit(conn)
    conn
  end

  defp maybe_audit(conn) do
    action = action_name(conn)

    if action in @audited_actions do
      outcome = if is_integer(conn.status) and conn.status < 400, do: "ok", else: "error"
      Fathom.Audit.log(conn, action, audit_shard_id(conn), outcome, audit_detail(conn))
    end
  end

  defp audit_shard_id(conn), do: conn.params["id"] || conn.params["shard_id"]

  # Safe, non-secret request detail only — never a minted token (that's in the RESPONSE, not params)
  # or any credential.
  defp audit_detail(conn) do
    conn.params
    |> Map.take(["snapshot", "snapshot_id", "scope", "label", "force"])
    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
    |> Map.new()
    |> put_fork_detail(conn)
  end

  # A fork is the cheapest whole-tenant exfiltration for a `manage` key — the data is readable with
  # the freshly minted `dst` token — yet the row recorded only the SOURCE (`shard_id`), so "who
  # copied tenant X, and to which id?" was unanswerable (expert review 2026-11-07 #39). The
  # destination is an id, never a credential, and is recorded only once `Fathom.ShardId.cast/1` accepts it
  # (canonical form, so `ACME` and `acme` read the same): the request body is attacker-controlled,
  # and an unvalidated string must not ride into the audit table. `to` is `fork/2`'s alias for
  # `dst`. An id the cast refuses is simply absent (the row's outcome is `error` anyway).
  defp put_fork_detail(detail, conn) do
    if action_name(conn) == :fork do
      detail =
        case Fathom.ShardId.cast(conn.params["dst"] || conn.params["to"]) do
          {:ok, dst} -> Map.put(detail, "dst", dst)
          :error -> detail
        end

      if truthy?(conn.params["flush_source"]),
        do: Map.put(detail, "flush_source", true),
        else: detail
    else
      detail
    end
  end

  # POST /api/tenants  {"shard_id": "acme"}
  def create(conn, params) do
    case Tenants.provision(params["shard_id"] || params["id"] || "", actor: token_actor(conn)) do
      {:ok, tenant} ->
        conn |> put_status(:created) |> json(tenant)

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard id")

      {:error, :reserved_shard_id} ->
        error(conn, :unprocessable_entity, "shard id is reserved for restore-drill scratch forks")

      {:error, :already_exists} ->
        error(conn, :conflict, "tenant already exists")

      {:error, :tombstoned} ->
        error(conn, :conflict, "tenant id was deleted and cannot be reused")

      {:error, :id_not_dns_safe} ->
        error(
          conn,
          :unprocessable_entity,
          "shard id is not a DNS-safe label (no underscore, ≤63 chars, no leading/trailing hyphen); " <>
            "this deployment serves wildcard TLS, which can't reach it (#35)"
        )

      {:error, reason} ->
        reason_error(conn, :internal_server_error, "provision failed", reason)
    end
  end

  # GET /api/tenants?status=&q=&limit=&offset=
  def index(conn, params) do
    page =
      Directory.list_page(
        status: params["status"],
        q: params["q"],
        limit: parse_int(params["limit"]),
        offset: parse_int(params["offset"]) || 0
      )

    json(conn, %{
      tenants: Enum.map(page.rows, &tenant_json/1),
      total: page.total,
      limit: page.limit,
      offset: page.offset
    })
  end

  # GET /api/tenants/:id
  def show(conn, %{"id" => id}) do
    case Directory.get(id) do
      {:ok, row} -> json(conn, tenant_json(row))
      :error -> error(conn, :not_found, "no such tenant")
    end
  end

  # DELETE /api/tenants/:id
  def delete(conn, %{"id" => id}) do
    case Tenants.delete(id) do
      {:ok, :scheduled} ->
        conn |> put_status(:accepted) |> json(%{shard_id: id, status: "deleting"})

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard id")

      {:error, reason} ->
        reason_error(conn, :unprocessable_entity, "delete failed", reason)
    end
  end

  # POST /api/tenants/:id/suspend
  def suspend(conn, %{"id" => id}) do
    lifecycle(conn, Tenants.suspend(id), id, "suspended")
  end

  # POST /api/tenants/:id/resume
  def resume(conn, %{"id" => id}) do
    lifecycle(conn, Tenants.resume(id), id, "active")
  end

  # POST /api/tenants/:id/fork   {"dst": "acme-preview", "flush_source": true}
  # Clone a live tenant to a new id (#14). `flush_source: true` first force-flushes the source so
  # the fork carries its latest writes (keystone-fork of a just-migrated template, #10).
  def fork(conn, %{"id" => src} = params) do
    opts = [actor: token_actor(conn)]
    opts = if truthy?(params["flush_source"]), do: [{:flush_source, true} | opts], else: opts

    case Tenants.fork(src, params["dst"] || params["to"] || "", opts) do
      {:ok, tenant} ->
        conn |> put_status(:created) |> json(tenant)

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard or destination id")

      {:error, :reserved_shard_id} ->
        error(
          conn,
          :unprocessable_entity,
          "destination id is reserved for restore-drill scratch forks"
        )

      {:error, :already_exists} ->
        error(conn, :conflict, "destination already exists")

      {:error, :tombstoned} ->
        error(conn, :conflict, "destination id was deleted")

      {:error, :no_source} ->
        error(conn, :not_found, "no such source tenant")

      {:error, :id_not_dns_safe} ->
        error(
          conn,
          :unprocessable_entity,
          "destination id is not a DNS-safe label (wildcard TLS can't serve it) (#35)"
        )

      {:error, reason} ->
        reason_error(conn, :unprocessable_entity, "fork failed", reason)
    end
  end

  # POST /api/tenants/:id/flush   — force-flush the live coordinator so its state is durable (#10).
  # A holder on another node is flushed through the command channel; 422 if it can't be reached.
  def flush(conn, %{"id" => id}) do
    case Tenants.flush(id) do
      :ok -> json(conn, %{shard_id: id, flushed: true})
      {:error, :invalid_shard_id} -> error(conn, :bad_request, "invalid shard id")
      {:error, reason} -> reason_error(conn, :unprocessable_entity, "flush failed", reason)
    end
  end

  # POST /api/tenants/:id/snapshots   {"label": "before-import", "flush": true}
  # A point-in-time snapshot of the tenant's stored object (#12). It captures the last durably-flushed
  # state; flush: true first force-flushes the live coordinator so the snapshot is the CURRENT state.
  def create_snapshot(conn, %{"id" => id} = params) do
    # A failed force-flush must NOT be swallowed (expert review 2026-07-18 #15): flush: true is the
    # caller's request for a guaranteed-current snapshot, so a flush error (a transient store error
    # or a lease steal) has to surface — otherwise the snapshot is silently stale relative to the
    # contract. Short-circuit before creating the (stale) snapshot.
    #
    # The label is checked FIRST (expert review 2026-10-12 #38), so a bad label is a 400 without
    # having flushed the live coordinator on the way to refusing it.
    with :ok <- check_label(params["label"]),
         :ok <- maybe_flush(id, params),
         {:ok, snap} <- Snapshots.create(id, label: params["label"]) do
      conn |> put_status(:created) |> json(%{shard_id: id, snapshot_id: snap})
    else
      {:error, :invalid_label} ->
        error(conn, :bad_request, "label must be a string")

      {:error, {:flush_failed, reason}} ->
        reason_error(conn, :unprocessable_entity, "flush before snapshot failed", reason)

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard id")

      {:error, reason} ->
        reason_error(conn, :unprocessable_entity, "snapshot failed", reason)
    end
  end

  defp check_label(label) do
    if Snapshots.valid_label?(label), do: :ok, else: {:error, :invalid_label}
  end

  defp maybe_flush(id, params) do
    if truthy?(params["flush"]) do
      case Tenants.flush(id) do
        :ok -> :ok
        {:error, :invalid_shard_id} -> {:error, :invalid_shard_id}
        {:error, reason} -> {:error, {:flush_failed, reason}}
      end
    else
      :ok
    end
  end

  # GET /api/tenants/:id/snapshots   — list a tenant's snapshots (newest first), id + byte size.
  def list_snapshots(conn, %{"id" => id}) do
    case Snapshots.list(id) do
      {:ok, snaps} ->
        json(conn, %{shard_id: id, snapshots: snaps})

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard id")

      {:error, reason} ->
        reason_error(conn, :unprocessable_entity, "list snapshots failed", reason)
    end
  end

  # POST /api/tenants/:id/restore   {"snapshot": "<snapshot_id>", "force": true}
  # Point-in-time restore (#12): drains the shard, then copies the snapshot back over the live object;
  # the next connect cold-opens the restored state. Destructive — snapshot first if you might undo.
  # A restore across a schema-migration boundary is refused unless `force` is true (#7).
  def restore(conn, %{"id" => id} = params) do
    case Snapshots.restore(id, params["snapshot"] || "", force: params["force"] == true) do
      :ok ->
        json(conn, %{shard_id: id, restored: params["snapshot"]})

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard id")

      {:error, :snapshot_not_found} ->
        error(conn, :not_found, "snapshot not found")

      {:error, {:schema_version_mismatch, %{snapshot: snap, directory: dir}}} ->
        error(
          conn,
          :conflict,
          "snapshot is at schema_version #{snap} but the tenant is at #{dir}; restoring crosses a " <>
            "migration boundary — pass \"force\": true to restore and re-migrate forward"
        )

      {:error, {:shard_busy, _}} ->
        error(conn, :conflict, "shard is busy (active connections) — quiesce it and retry")

      {:error, {:held, owner, _stealable_at}} ->
        error(
          conn,
          :conflict,
          "shard is served on another node (#{owner}) — quiesce it there first"
        )

      # The BYTES landed (expert review 2026-12-01 #17); only the directory re-stamp failed. Not a
      # "restore failed": retrying the restore is wrong, re-stamping is right.
      {:error, {:directory_restamp_failed, _}} ->
        error(
          conn,
          :internal_server_error,
          "the snapshot was restored, but the directory's schema_version could not be updated to " <>
            "match; re-stamp it (Fathom.Directory.reconcile_schema_version/2) — do not retry the restore"
        )

      {:error, reason} ->
        reason_error(conn, :unprocessable_entity, "restore failed", reason)
    end
  end

  # DELETE /api/tenants/:id/snapshots/:snapshot_id   — drop a snapshot (idempotent).
  def drop_snapshot(conn, %{"id" => id, "snapshot_id" => snap}) do
    case Snapshots.drop(id, snap) do
      :ok ->
        json(conn, %{shard_id: id, dropped: snap})

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard id")

      {:error, reason} ->
        reason_error(conn, :unprocessable_entity, "drop snapshot failed", reason)
    end
  end

  # POST /api/tenants/:id/token   {"scope": "rw"|"ro"}   — mint a fresh token (#24)
  def mint_token(conn, %{"id" => id} = params) do
    scope = scope_param(params)

    case HranaAuth.token_for(id, scope: scope, actor: token_actor(conn)) do
      {:ok, token} -> json(conn, %{shard_id: id, auth_token: token, scope: to_string(scope)})
      {:error, :invalid_shard_id} -> error(conn, :bad_request, "invalid shard id")
      {:error, :version_unavailable} -> version_unavailable(conn)
    end
  end

  # POST /api/tenants/:id/token/rotate   {"scope": ...}   — zero-downtime graceful rotate (#24)
  def rotate_token(conn, %{"id" => id} = params) do
    scope = scope_param(params)

    case HranaAuth.rotate(id, scope: scope, actor: token_actor(conn)) do
      {:ok, token} -> json(conn, %{shard_id: id, auth_token: token, scope: to_string(scope)})
      {:error, :invalid_shard_id} -> error(conn, :bad_request, "invalid shard id")
    end
  end

  # The directory could not be read for the shard's revocation version (expert review 2026-11-07
  # #35). A token minted blind would embed version 1 and read as revoked, so the mint is refused and
  # the caller retries; nothing was issued.
  defp version_unavailable(conn),
    do:
      error(
        conn,
        :service_unavailable,
        "token version unavailable (directory unreachable); retry"
      )

  # DELETE /api/tenants/:id/token   — revoke every outstanding token immediately (#24)
  def revoke_token(conn, %{"id" => id}) do
    case HranaAuth.revoke(id) do
      {:ok, version} -> json(conn, %{shard_id: id, revoked_below_version: version})
      {:error, :invalid_shard_id} -> error(conn, :bad_request, "invalid shard id")
    end
  end

  # The issuance-ledger identity of whoever asked for a token: the API key's name (or the BasicAuth
  # fallback's), not a route string (expert review 2026-10-10 #W3) — the fleet-wide time-scoped
  # revoke needs to know WHICH credential minted what.
  defp token_actor(conn), do: "api:#{conn.assigns.api_actor.name}"

  # Explicit map — never String.to_atom on the request scope (atom-exhaustion hygiene).
  defp scope_param(%{"scope" => "ro"}), do: :ro
  defp scope_param(_), do: :rw

  # A JSON boolean, or a "true"/"1" string / 1 (form-ish clients), counts as true.
  defp truthy?(v), do: v in [true, "true", "1", 1]

  defp lifecycle(conn, result, id, new_status) do
    case result do
      :ok ->
        json(conn, %{shard_id: id, status: new_status})

      {:error, :invalid_shard_id} ->
        error(conn, :bad_request, "invalid shard id")

      {:error, :not_found} ->
        error(conn, :not_found, "no such tenant")

      {:error, :deleted} ->
        error(conn, :conflict, "tenant is deleted")

      {:error, reason} ->
        reason_error(conn, :unprocessable_entity, "tenant lifecycle change failed", reason)
    end
  end

  defp tenant_json(row) do
    %{
      shard_id: row.shard_id,
      status: row.status,
      schema_version: row.schema_version,
      last_active_at: iso(row.last_active_at),
      retain_until: iso(row.retain_until)
    }
  end

  defp iso(nil), do: nil
  defp iso(%DateTime{} = dt), do: DateTime.to_iso8601(dt)

  defp error(conn, status, message), do: conn |> put_status(status) |> json(%{error: message})

  # The catch-all for an unexpected `{:error, reason}`. The raw term (`inspect(reason)`) used to be
  # echoed to the API caller, leaking internals (module names, paths, Ecto/storage details); now the
  # body carries only a stable `code` (the action's phrase, upcased) and the term goes to the
  # server log (expert review 2026-10-10 #W4).
  defp reason_error(conn, status, what, reason) do
    Logger.error("api #{what}: #{inspect(reason)}")
    code = what |> String.upcase() |> String.replace(~r/[^A-Z0-9]+/, "_")
    conn |> put_status(status) |> json(%{error: what, code: code})
  end

  defp parse_int(nil), do: nil

  defp parse_int(s) when is_binary(s) do
    case Integer.parse(s) do
      {n, _} -> n
      :error -> nil
    end
  end

  defp parse_int(n) when is_integer(n), do: n
end
