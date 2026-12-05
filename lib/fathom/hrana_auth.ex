defmodule Fathom.HranaAuth do
  @moduledoc """
  In-app bearer-token auth for the Hrana data path — the host side of Filo's
  `:authorize` seam (wired in `Fathom.Application`'s Hrana listener).

  A credential is a `Phoenix.Token` signed with the endpoint's `secret_key_base`
  that grants access to exactly **one shard** (the canonical, downcased id).
  Clients present it as libSQL's `authToken`, which arrives two ways — an
  `Authorization: Bearer` header on Hrana-over-HTTP, or the `hello` message's
  `jwt` field on Hrana-over-WebSocket (django-libsql's path; the token is NOT in
  the upgrade headers, which is why this couldn't be a plain pre-plug) — and Filo
  hands both to `authorize/2` before any stream opens.

  Gated by `config :fathom, :hrana_auth`:

    * `:disabled` (default) — no in-app credential; the trust boundary is the
      network (LB-only reachability, `HRANA_BIND_IP`), as documented in
      `docs/deploy-cluster.md`.
    * `:required` — every stream open must present a token for the shard it
      names. Prod opts in with `HRANA_AUTH=required` (config/runtime.exs); a boot
      guard (`check_config!/0`) refuses `:required` without a usable secret.
      Any other configured value fails closed to `:required`.

  ## Revocation and signing secret (expert review #31)

  A token embeds the shard's `token_version` at mint time.
  `Fathom.HranaAuth.revoke/1` bumps that version in the directory, so every
  outstanding token for **that one shard** stops verifying — no fleet-wide
  `SECRET_KEY_BASE` rotation (which used to be the only lever and also logged out
  the dashboard). The current floor is read through the
  `Fathom.HranaAuth.Revocations` cache, so verification stays off the Postgres hot
  path and a Postgres outage fails **open** on the version check only (a valid
  signature still opens; revocation converges within the cache TTL).

  Signing uses a **dedicated** secret — `config :fathom, :hrana_token_secret`
  (`HRANA_TOKEN_SECRET`) — separate from the web endpoint's `secret_key_base`, so a
  data-path secret rotation never touches web sessions/CSRF and vice versa. It falls
  back to `secret_key_base` when unset (backward compatible), with a boot warning.

  Tokens don't expire by default; set `config :fathom, :hrana_token_max_age` (or
  `HRANA_TOKEN_MAX_AGE`, seconds) to bound exposure. Mint with
  `mix fathom.token <shard>` in dev, or `Fathom.HranaAuth.token_for/1` from a
  release's remote console.
  """

  require Logger

  alias Fathom.{BulkEnqueue, Directory, ShardId}
  alias Fathom.HranaAuth.{Ledger, Revocations, RevokeJob}

  # How many shards one bulk revoke insert covers. Smaller than `BulkEnqueue`'s own 5 000 chunk on
  # purpose (expert review 2026-08-26 #31): the `tokens` queue runs at concurrency 3 and each job
  # disconnects live clients, so the value of getting the FIRST shards revoking quickly beats the
  # value of one large insert. BulkEnqueue re-chunks anyway if a caller passes more.
  @revoke_enqueue_chunk 1_000

  # Keyset page size for the revoke scan. Narrowed to the caller's `:limit` when one is given, so a
  # bounded call reads a bounded number of ROWS and not merely a bounded number of results.
  @revoke_page_size 1_000

  @salt "fathom hrana shard"

  # How long after a graceful rotate the PREVIOUS token version keeps verifying (#24) — long
  # enough for the tenant to deploy the new token. Configurable via `:hrana_rotation_grace_ms`.
  @default_rotation_grace_ms 3_600_000

  # Both refusals are 401 with the same code; the message distinguishes "you sent
  # nothing" (an unconfigured client) from "what you sent doesn't grant this shard"
  # (bad signature, expired, or a foreign shard's token — deliberately not told apart,
  # so a probe can't distinguish a wrong token from a wrong shard).
  @missing %Filo.Error{message: "missing bearer token", code: "AUTH_REQUIRED", status: 401}
  @unauthorized %Filo.Error{message: "unauthorized", code: "AUTH_REQUIRED", status: 401}

  @doc """
  Filo's `:authorize` callback: may `token` open a stream on `shard_id`?

  `shard_id` is the resolved open-arg (`Fathom.ShardExecutor.shard_from_conn/1`'s
  result). On success returns `{:ok, scope}` — the token's `:rw`/`:ro` scope
  (#24) — which Filo threads to `Fathom.ShardExecutor.open/2` as the connection's
  authenticated context (see `Filo.Executor.open/2`), so the executor can enforce
  read-only per statement without a per-process side-channel.

  The context is `{scope, token_version}` (expert review 2026-08-20 #22). The VERSION rides along
  so the executor can re-check the revocation floor on every statement: this function runs exactly
  once per Hrana WebSocket, at `hello`, and a django-libsql connection lives for hours — so
  without it a revoke stopped only NEW connections. See `version_current?/2`.

  Auth-disabled or a nil shard yields `{:ok, {:rw, nil}}` — full access, no version, no re-check
  (the trust boundary is the network). A refusal is `{:error, %Filo.Error{status: 401}}`.

  Filo treats the context as OPAQUE at all four of its call sites, so widening it from an atom to
  a tuple is not a wire or API change for it.

  With a finite `:hrana_token_max_age` the version slot is `{version, expires_at}` (unix seconds,
  expert review 2026-09-29 #23), so the executor can refuse a statement once the token has
  EXPIRED as well as once it is revoked — see `expired?/1`.
  """
  @type token_ref :: integer() | {integer(), integer()} | nil

  @spec authorize(String.t() | nil, String.t() | nil) ::
          {:ok, {:rw | :ro, token_ref()}} | {:error, Filo.Error.t()}
  # No shard resolved: authorize as :rw so `ShardExecutor.open(nil, _)` refuses with its
  # clearer 400 (the fail-closed posture, finding #26) instead of a misleading 401 —
  # nothing can open on a nil shard regardless, so the scope here is moot.
  def authorize(nil, _token), do: {:ok, {:rw, nil}}

  def authorize(shard_id, token) do
    case mode() do
      :disabled -> {:ok, {:rw, nil}}
      :required -> verify(shard_id, token)
    end
  end

  defp verify(_shard_id, nil), do: reject(:missing, @missing)

  defp verify(shard_id, token) when is_binary(token) do
    with {:ok, %{"s" => granted, "v" => version} = payload} <- verify_token(token),
         {:ok, ^granted} <- ShardId.cast(shard_id),
         true <- version_ok?(version, Revocations.floor_info(granted)) do
      # The token's scope flows to the stream open as Filo's authorize context (#24) — no
      # process-dict side-channel, so it survives the HTTP request→stream process hop and
      # applies to every WS stream on the connection. Missing claim ⇒ :rw.
      # The token's VERSION rides with the scope (expert review 2026-08-20 #22). Both flow to the
      # stream open as Filo's authorize context, so the executor can re-check the revocation floor
      # per statement — `authorize/2` runs exactly ONCE per WebSocket connection, at `hello`, and
      # a django-libsql connection lives for hours.
      {:ok, {decode_scope(Map.get(payload, "sc")), with_expiry(version, payload)}}
    else
      # Bad signature/expiry, a token for a different shard, a revoked (stale-version)
      # token, or an id that doesn't cast (defense-in-depth). One opaque refusal for
      # all of them — a probe can't tell a wrong token from a wrong/revoked shard.
      # The CLASSIFIED reason goes to telemetry only (bounded `reason` tag, never shard_id); the
      # client still gets the one opaque @unauthorized above.
      {:error, :expired} -> reject(:expired, @unauthorized)
      {:error, :invalid} -> reject(:invalid, @unauthorized)
      {:error, :missing} -> reject(:missing, @unauthorized)
      {:ok, granted} when is_binary(granted) -> reject(:wrong_shard, @unauthorized)
      false -> reject(:revoked, @unauthorized)
      _ -> reject(:other, @unauthorized)
    end
  end

  defp verify(_shard_id, _token), do: reject(:other, @unauthorized)

  # VERIFY-RESULT CACHE (expert review 2026-10-17 #17). `Phoenix.Token.verify/4` (key derivation
  # lookup, base64 decode, HMAC, `binary_to_term(:safe)`) ran on every authenticated open, and
  # open-per-request clients open on every request. Only the SIGNATURE+EXPIRY result is cached,
  # keyed by `{secret, max_age, token}` - so a signing-secret rotation or a `:hrana_token_max_age`
  # change misses by construction. Everything that can change after minting is still evaluated PER
  # CALL by `verify/2`: the shard match (`ShardId.cast`) and the revocation floor
  # (`Revocations.floor_info/1`), so a revoke or rotate takes effect on the very next authorize.
  # An entry lives until min(the token's own signed expiry "e", now + @verify_cache_ttl_s); a
  # token without "e" under a finite max_age (minted before 2026-09-29 #23) is never cached,
  # because its true expiry is not knowable from the payload. Bounded by clearing the table when
  # it reaches @verify_cache_max (a flood of distinct tokens is the only way to get there). The
  # table is created by `Revocations.init/1` (the supervised owner); if it is absent (mix tasks,
  # no supervisor) every call simply verifies.
  @verify_cache Fathom.HranaAuth.VerifyCache
  @verify_cache_ttl_s 60
  @verify_cache_max 10_000

  @doc false
  @spec verify_cache_table() :: atom()
  def verify_cache_table, do: @verify_cache

  defp verify_token(token) do
    secret = secret!()
    age = max_age()
    key = {secret, age, token}
    now = System.system_time(:second)

    case cache_lookup(key) do
      {:ok, payload, until} when until > now ->
        {:ok, payload}

      _ ->
        case Phoenix.Token.verify(secret, @salt, token, max_age: age) do
          {:ok, payload} = ok ->
            cache_store(key, payload, age, now)
            ok

          other ->
            other
        end
    end
  end

  defp cache_lookup(key) do
    case :ets.lookup(@verify_cache, key) do
      [{^key, payload, until}] -> {:ok, payload, until}
      [] -> :miss
    end
  rescue
    ArgumentError -> :miss
  end

  defp cache_store(key, payload, age, now) do
    until =
      case {Map.get(payload, "e"), age} do
        {e, _} when is_integer(e) -> min(e, now + @verify_cache_ttl_s)
        {_, :infinity} -> now + @verify_cache_ttl_s
        _ -> nil
      end

    if until do
      if :ets.info(@verify_cache, :size) >= @verify_cache_max,
        do: :ets.delete_all_objects(@verify_cache)

      :ets.insert(@verify_cache, {key, payload, until})
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  # Failure path only: count the rejection by reason, return the unchanged client error.
  defp reject(reason, error) do
    :telemetry.execute([:fathom, :hrana, :auth, :rejected], %{count: 1}, %{reason: reason})
    {:error, error}
  end

  @doc """
  Does a token version still clear `shard_id`'s revocation floor? The per-statement re-check.

  REVOCATION USED TO STOP ONLY *NEW* CONNECTIONS (expert review 2026-08-20 #22). `authorize/2` is
  called exactly once per Hrana WebSocket, at `hello`; every later `open_stream` reuses the stashed
  context, `Filo.Socket` has no idle timeout and no maximum connection lifetime, and AGENTS.md
  records that a django-libsql stream "lives for hours between requests". So an attacker holding a
  stolen token's socket kept reading and writing indefinitely while every dashboard and ledger row
  said the credential was revoked — and `:hrana_token_max_age`, which prod now REFUSES TO BOOT
  without, bounded only how long a stolen token could START a session, never how long one ran.

  `Fathom.Shards.ensure/1` already re-checks the tombstone and suspension gates on every checkout,
  so those two lifecycle denies did reach a live connection. This closes the third.

  Cache-only (`Revocations.cached_floor/1`): never touches Postgres, and an unknown floor allows,
  because `authorize/2` already did the authoritative check at `hello`.
  """
  @spec version_current?(String.t(), token_ref()) :: boolean()
  def version_current?(_shard_id, nil), do: true

  def version_current?(shard_id, {version, _expires_at}), do: version_current?(shard_id, version)

  def version_current?(shard_id, version) when is_integer(version) do
    case Revocations.cached_floor(shard_id) do
      :unknown -> true
      floor_info -> version_ok?(version, floor_info)
    end
  end

  def version_current?(_shard_id, _version), do: true

  # Whether a token's embedded `version` clears the shard's revocation floor, honoring the
  # graceful-rotation grace window (#24): the CURRENT floor always verifies, and the PREVIOUS
  # version (`floor - 1`) verifies too while a rotate's `bumped_at` is within the grace window —
  # so mint-new → deploy → the old auto-hardens out with no outage. A hard revoke sets `bumped_at`
  # to nil (no grace), and a floor-read outage with no last-known-good value is `:unavailable`
  # (fail-closed refuse, round-2 #25 — not a term-ordering accident).
  defp version_ok?(_version, :unavailable), do: false

  defp version_ok?(version, {floor, bumped_at}),
    do: version >= min_live_version(floor, bumped_at)

  @doc """
  The lowest token version that still verifies against `floor` right now: the floor itself, or
  `floor - 1` while a graceful rotate's `bumped_at` is within `:hrana_rotation_grace_ms`. The ONE
  definition `version_ok?/2` and the issuance ledger (`Ledger.outstanding/1`, the sweep's selection)
  share (expert review 2026-12-01 #12): the ledger read the floor alone, so a token minted before a
  graceful rotate, still verifying for up to an hour, was neither listed nor revoked by the incident
  sweeps.
  """
  @spec min_live_version(pos_integer(), DateTime.t() | nil) :: integer()
  def min_live_version(floor, bumped_at),
    do: if(within_grace?(bumped_at), do: floor - 1, else: floor)

  @doc "The instant before which a rotate's `bumped_at` no longer grants grace (see `min_live_version/2`)."
  @spec grace_cutoff() :: DateTime.t()
  def grace_cutoff, do: DateTime.add(DateTime.utc_now(), -rotation_grace_ms(), :millisecond)

  defp within_grace?(%DateTime{} = bumped_at),
    do: DateTime.diff(DateTime.utc_now(), bumped_at, :millisecond) < rotation_grace_ms()

  defp within_grace?(_), do: false

  defp rotation_grace_ms,
    do: Application.get_env(:fathom, :hrana_rotation_grace_ms, @default_rotation_grace_ms)

  # Explicit map — never String.to_atom on the claim (it's from a signed token, but atom-exhaustion
  # hygiene is unconditional). Any unknown/missing value is the safe default: full access is only
  # granted by the absence of a claim / an explicit rw, and `ro` is the only restriction.
  defp decode_scope("ro"), do: :ro
  defp decode_scope(_), do: :rw

  @doc """
  Mints a bearer token granting access to `shard_id` (canonicalized).

  `opts` pass through to `Phoenix.Token.sign/4` (e.g. `:signed_at`, for tests). `:version` pins the
  embedded revocation version (`rotate/2` passes the version its own bump returned); without it the
  shard's current version is read from the directory.

  `{:error, :version_unavailable}` when that read fails (expert review 2026-11-07 #35). It used to
  default to version 1 on a Postgres failure, so a shard at floor 5 got a token that every
  `authorize/2` then refused as revoked — a "successful" mint (or rotate: the old token also dies at
  the end of its grace) that left the tenant locked out. Refusing is the only safe answer: the floor
  is the one fact a mint must not guess. A shard with NO directory row legitimately sits at the
  default version 1 and mints at it.
  """
  @spec token_for(term(), keyword()) ::
          {:ok, String.t()} | {:error, :invalid_shard_id | :version_unavailable}
  def token_for(shard_id, opts \\ []) do
    # `:scope` (`:rw` default | `:ro`, #24) is consumed here; the rest pass to Phoenix.Token.sign.
    {scope, opts} = Keyword.pop(opts, :scope, :rw)

    # Provenance for the ledger (#37) — who asked for this credential. Never authenticated and never
    # consulted for authorization; a breadcrumb for whoever reads the audit later.
    {actor, sign_opts} = Keyword.pop(opts, :actor)
    {pinned_version, sign_opts} = Keyword.pop(sign_opts, :version)

    # A PER-TOKEN LIFETIME, for callers that mint a credential to use immediately (expert review
    # 2026-08-20 #32 — the admin query console). `Phoenix.Token` has no per-token expiry: `max_age`
    # is a VERIFY-side option and this module applies one global value, so the only way to make a
    # single token shorter-lived is to back-date its `signed_at` so it starts life partly spent.
    #
    # A no-op when `:hrana_token_max_age` is `:infinity` (nothing expires, so nothing can be made
    # to expire sooner) or already shorter than the requested ttl. Prod under `:required` REFUSES
    # TO BOOT without a finite max_age (#37), which is exactly where this matters.
    {ttl, sign_opts} = Keyword.pop(sign_opts, :ttl)
    sign_opts = backdate(sign_opts, ttl)

    with {:ok, canonical} <- cast_shard_id(shard_id),
         # Embed the shard's current revocation version (expert review #31); a later
         # revoke/1 bumps the floor above this, so this token stops verifying.
         {:ok, version} <- mint_version(canonical, pinned_version) do
      payload =
        %{"s" => canonical, "v" => version}
        |> put_scope(scope)
        |> put_expiry(sign_opts)

      # Issuance ledger (#37). Best-effort and AFTER the claims are settled: the mint is the
      # authoritative act and a ledger outage must never fail it. An incomplete ledger
      # under-reports what is outstanding, which is the safe direction for
      # `revoke_issued_before/2` — it revokes less than it might, never more.
      #
      # `expires_at` is the token's OWN `"e"` claim (`put_expiry/2`: `signed_at + max_age`, console
      # ttl back-dating included), so the ledger can answer "does a token from this mint still
      # verify?" without re-deriving it from a config that may have changed since (expert review
      # 2026-11-07 #33). nil when nothing expires.
      Ledger.record(
        shard_id: canonical,
        token_version: version,
        scope: scope,
        actor: actor,
        expires_at: expires_at(payload)
      )

      {:ok, Phoenix.Token.sign(secret!(), @salt, payload, sign_opts)}
    end
  end

  defp cast_shard_id(shard_id) do
    case ShardId.cast(shard_id) do
      {:ok, canonical} -> {:ok, canonical}
      :error -> {:error, :invalid_shard_id}
    end
  end

  # EXPIRY IS ENFORCED FOR THE WHOLE SESSION, NOT JUST AT ITS START (expert review 2026-09-29 #23).
  #
  # `Phoenix.Token.verify/4` checks `max_age` once, at `authorize/2` — i.e. at a WebSocket's `hello`
  # or the first request of a baton chain — and neither is ever re-authorized, so a stolen token used
  # once before its expiry kept a django-libsql socket (no idle or lifetime limit) or a continuously
  # used baton chain alive indefinitely. The 2026-08-20 #22 fix threaded the token's VERSION to the
  # executor so revocation is re-checked per statement; this threads its EXPIRY the same way.
  #
  # The deadline is minted into the token as `"e"` (signed, so unforgeable), because `verify/4`
  # returns only the payload, not `signed_at`. A token minted before this has no `"e"`, and gets
  # `now + max_age` at authorize — an UPPER bound on its real expiry (it was already some age when
  # presented), which still bounds the session; it just may run a little past the true deadline.
  defp with_expiry(version, payload) do
    case max_age() do
      age when is_integer(age) ->
        {version, Map.get(payload, "e", System.system_time(:second) + age)}

      _ ->
        version
    end
  end

  @doc """
  Whether the token behind a stream's context has passed its expiry (expert review 2026-09-29 #23).
  False when there is no expiry to check (auth disabled, or `:hrana_token_max_age` is `:infinity`).
  """
  @spec expired?(token_ref()) :: boolean()
  def expired?({_version, expires_at}) when is_integer(expires_at),
    do: System.system_time(:second) >= expires_at

  def expired?(_token_ref), do: false

  defp put_expiry(payload, sign_opts) do
    case max_age() do
      age when is_integer(age) ->
        signed_at = Keyword.get(sign_opts, :signed_at, System.system_time(:second))
        Map.put(payload, "e", signed_at + age)

      _ ->
        payload
    end
  end

  # The `"e"` claim as a `DateTime`, for the issuance ledger; nil when the token does not expire.
  defp expires_at(%{"e" => e}) when is_integer(e), do: DateTime.from_unix!(e, :second)
  defp expires_at(_payload), do: nil

  defp backdate(sign_opts, nil), do: sign_opts

  defp backdate(sign_opts, ttl) when is_integer(ttl) and ttl >= 0 do
    case max_age() do
      age when is_integer(age) and age > ttl ->
        Keyword.put_new(sign_opts, :signed_at, System.system_time(:second) - (age - ttl))

      _ ->
        sign_opts
    end
  end

  # A `ro` token carries an `"sc"` claim; a full (`rw`) token carries none — absence reads as `rw`,
  # so every already-outstanding token stays full-access (backward-compatible).
  defp put_scope(payload, :ro), do: Map.put(payload, "sc", "ro")
  defp put_scope(payload, _rw), do: payload

  @doc """
  Revokes every outstanding token for `shard_id` (expert review #31): bumps the
  directory revocation version, refreshes this node's cache so the floor takes
  effect immediately here, and pushes the new floor fleet-wide over Postgres
  LISTEN/NOTIFY (round-2 #24 — no BEAM cluster, so PubSub can't cross nodes; a
  lost notify still converges within the cache TTL). Returns the new version, or
  `{:error, :invalid_shard_id}`.

  Reaches connections that are ALREADY OPEN (expert review 2026-08-20 #22). The floor rises here,
  and `Fathom.ShardExecutor` re-checks each statement's token version against it — `authorize/2`
  runs once per WebSocket, at `hello`, so before this a revoke stopped only NEW connections while
  an attacker holding the socket kept working indefinitely.
  """
  @spec revoke(term()) :: {:ok, pos_integer()} | {:error, :invalid_shard_id}
  def revoke(shard_id) do
    case ShardId.cast(shard_id) do
      {:ok, canonical} ->
        # canonical passed ShardId.cast, so a changeset refusal here means the
        # directory's own validation disagrees — surface it as the same error.
        case Directory.bump_token_version(canonical) do
          {:ok, version} ->
            version = lift_over_storage_floor(canonical, version)
            # No bump instant ⇒ no grace: a revoke kills the previous version immediately.
            Revocations.raise_floor(canonical, version, nil)
            _ = back_token_floor(canonical, version)
            notify_revocation(canonical, version, nil)
            {:ok, version}

          {:error, _changeset} ->
            {:error, :invalid_shard_id}
        end

      :error ->
        {:error, :invalid_shard_id}
    end
  end

  @doc """
  Revoke every token minted before `cutoff`, fleet-wide (expert review 2026-08-01 #37).

  The gap this closes: revocation was per-shard, and the only fleet-wide lever was rotating
  `secret_key_base` — which invalidates every tenant's token simultaneously. That is an outage, not
  a revocation, so in the ordinary shape of a month-one incident ("a laptop with tokens on it was
  lost last Tuesday") the available responses were "revoke one shard at a time from a list nobody
  kept" or "take the fleet down".

  Bumps the `token_version` floor on every shard the ledger shows with a token issued before
  `cutoff` that STILL VERIFIES — not yet expired (the ledger records each mint's `expires_at`; a
  mint with no recorded expiry is kept, the safe direction for an incident tool) and not already
  below the shard's floor. A token whose max age passed, or one of the console's 60 s mints, is no
  longer a reason to revoke its shard: the floor bump kills EVERY token of the shard, so selecting
  by "ever minted" turned the scalpel into a fleet-wide revoke (expert review 2026-11-07 #33).
  **Idempotent**: a shard whose floor has already moved past the issuance is not selected again, so
  re-running the same cutoff is a no-op rather than a second round of disconnects.

  Options:

    * `:async` (default `true`) — enqueue `Fathom.HranaAuth.RevokeJob` per shard so a large fleet is
      paced through Oban's `tokens` queue instead of hammering Postgres and the notify channel in
      one synchronous burst. `false` revokes inline, which is what a test or a small fleet wants.
    * `:limit` — cap how many shards this call touches. A blast-radius brake for an operator who
      wants to confirm the selection before committing to the rest.

  Returns `{:ok, count}` where count is shards revoked (or enqueued).

  **Deliberately depends on the ledger, and therefore under-revokes when the ledger is incomplete.**
  A mint that failed to record (Postgres down, `mix fathom.token` with no Repo) is invisible here.
  The alternative — revoking every shard regardless — is the `secret_key_base` outage this exists to
  avoid. An operator who needs the nuclear option still has it; this is the scalpel, and a scalpel
  that silently widened its own incision would be worse than none.
  """
  @spec revoke_issued_before(DateTime.t(), keyword()) :: {:ok, non_neg_integer()}
  def revoke_issued_before(%DateTime{} = cutoff, opts \\ []) do
    async? = Keyword.get(opts, :async, true)
    limit = Keyword.get(opts, :limit)

    # PAGED, and the limit is a real one (expert review 2026-08-26 #31). This used to load the
    # WHOLE affected set as one unbounded `distinct` join and then apply `:limit` with `Enum.take`
    # — so `limit: 100` still materialized every affected shard in the fleet — and then
    # `Enum.each`ed one `Oban.insert/1` per shard: N serialized round trips, each its own
    # transaction, onto a `tokens` queue with concurrency 3. That is the identical shape
    # `BulkEnqueue.unique/1` (formerly `Migrator.enqueue_unique/1`) was written to replace, and this runs during a
    # credential-compromise response, i.e. when it matters most.
    #
    # `Stream.take/2` on a keyset stream stops FETCHING, not just counting, so a bounded call now
    # reads a bounded number of rows.
    # THE PAGE SIZE HAS TO HONOUR THE LIMIT, or the limit is not a real one. `Stream.take/2` alone
    # only stops CONSUMING: with a 1 000-row page, `limit: 2` still fetched a full page. Caught by
    # the regression test, which read 6 of 6 rows on a 6-shard fixture — the same defect this
    # finding is about, one layer down.
    page = if limit, do: min(limit, @revoke_page_size), else: @revoke_page_size

    stream =
      cutoff
      |> Ledger.stream_issued_before(page)
      |> then(fn s -> if limit, do: Stream.take(s, limit), else: s end)

    if async? do
      # Bulk, deduplicated against in-flight RevokeJobs. `Oban.insert_all/1` does NOT honour a
      # worker's `unique:` config, so `Fathom.BulkEnqueue.unique/1`'s explicit in-flight query is
      # what keeps this from double-revoking — and a double revoke costs a second round of live
      # client disconnects, which is exactly what `RevokeJob` says it exists to avoid.
      stream
      |> Stream.chunk_every(@revoke_enqueue_chunk)
      |> Enum.reduce(0, fn ids, acc ->
        acc + BulkEnqueue.unique(Enum.map(ids, &{&1, RevokeJob.new(%{shard_id: &1})}))
      end)
      |> then(&{:ok, &1})
    else
      # Synchronous mode revokes in-process; there is no job to batch, so it stays per-id. It is
      # the operator/console path, not the fleet one.
      {:ok,
       Enum.reduce(stream, 0, fn id, acc ->
         # Counted regardless of the individual result, matching the pre-#31 `Enum.each` +
         # `length/1`: the return has always been "how many shards this call covered", not "how
         # many succeeded".
         _ = sweep_revoke(id)
         acc + 1
       end)}
    end
  end

  @doc """
  `revoke/1` as the bulk sweep runs it (`RevokeJob`, and `revoke_issued_before(async: false)`): an id
  with NO directory row and a storage floor is a freed id, skipped (2026-12-04 review #6). The sweep's
  LEFT JOIN reads a missing row as floor 1, so it selects every old ledger row of a deleted id the reuse
  recipe freed; its real floor is the storage floor, which already kills those tokens, and `revoke/1`
  would INSERT an `active` v0 row that makes the re-provision fail `:already_exists`. An unreadable
  store is an error to retry, not a guess. An id with no row and no floor is still revoked (a token
  minted for a floor-less shard verifies at 1; 2026-12-01 #12).
  """
  @spec sweep_revoke(term()) ::
          {:ok, pos_integer()} | {:skip, :freed_id} | {:error, :invalid_shard_id | term()}
  def sweep_revoke(shard_id) do
    with {:ok, canonical} <- ShardId.cast(shard_id) do
      case Directory.get(canonical) do
        {:ok, _} ->
          revoke(canonical)

        :error ->
          case Fathom.Shard.Storage.read_token_floor(canonical) do
            {:ok, floor} when is_integer(floor) and floor > 0 -> {:skip, :freed_id}
            {:ok, _} -> revoke(canonical)
            {:error, reason} -> {:error, {:token_floor_unreadable, reason}}
          end
      end
    else
      _ -> {:error, :invalid_shard_id}
    end
  end

  @doc """
  Zero-downtime rotation for `shard_id` (#24): raises the shard's token version — stamping the
  rotate instant so the PREVIOUS version keeps verifying for the grace window
  (`:hrana_rotation_grace_ms`, default 1h) — refreshes this node's cache, pushes the change
  fleet-wide, and mints + returns a NEW token at the new version. Deploy the returned token within
  the grace window and the old auto-hardens out with no per-tenant outage — unlike `revoke/1`,
  which is immediate. `opts` pass through to the mint. Returns `{:ok, token}` or
  `{:error, :invalid_shard_id}`.

  The token is minted at the version the bump itself returned (`:version`), not at a second
  directory read: a read failing between the bump and the mint used to embed version 1 — a token dead
  on arrival, with the old one dying too at the end of its grace (expert review 2026-11-07 #35).
  """
  @spec rotate(term(), keyword()) :: {:ok, String.t()} | {:error, :invalid_shard_id}
  def rotate(shard_id, opts \\ []) do
    case ShardId.cast(shard_id) do
      {:ok, canonical} ->
        case Directory.rotate_token(canonical) do
          {:ok, version} ->
            version = lift_over_storage_floor(canonical, version)
            bumped_at = DateTime.utc_now()
            Revocations.raise_floor(canonical, version, bumped_at)
            _ = back_token_floor(canonical, version)
            notify_revocation(canonical, version, bumped_at)
            token_for(canonical, Keyword.put(opts, :version, version))

          {:error, _changeset} ->
            {:error, :invalid_shard_id}
        end

      :error ->
        {:error, :invalid_shard_id}
    end
  end

  # Mirror the revocation floor to durable storage (the DR backstop, #6) so a Postgres directory
  # point-in-time restore can't un-revoke tokens. The write is monotonic (`Storage.put_token_floor/2`
  # stores max(stored, version)). Best-effort FOR revoke/rotate: the directory bump is the primary,
  # already-committed truth, so a storage blip must not fail them. It is NOT left to chance, though
  # (expert review 2026-11-07 #30): a stale mirror is what a later PITR faithfully restores the
  # directory to, and the comment that used to sit here ("the reconcile sweep backfills it") was false —
  # reconcile only ever read storage → directory. It now also writes directory → storage
  # (`Directory.Reconcile`, `:token_backfill`), and `Tenants.purge/1` re-drives `mirror_floor/1` under
  # the DeleteJob's retries, because a deleted id's mirror is the only thing left once its row is
  # hard-deleted for reuse. Returns the write's outcome for those callers; revoke/rotate ignore it.
  # A bump that lands at or below the durable storage floor F revokes nothing: tokens at F still
  # verify (the floor is the lowest LIVE version). That is the directory sitting below F after a
  # Postgres PITR, or a reused id's row re-created low (2026-12-04 review #1). Lift the directory to
  # `F + 1` and answer that version, so the revoke kills what it was run to kill, a rotate's minted
  # token is not dead on arrival, and `Revocations.raise_floor/3` never has a lower number to
  # cache. An unreadable store leaves the bump as it is: a revoke must not fail on an S3 outage, and
  # `back_token_floor/2` already tolerates the same failure.
  defp lift_over_storage_floor(shard_id, version) do
    case Fathom.Shard.Storage.read_token_floor(shard_id) do
      {:ok, floor} when is_integer(floor) and floor >= version ->
        _ = Directory.raise_token_version(shard_id, floor + 1)
        floor + 1

      _ ->
        version
    end
  rescue
    _ -> version
  catch
    :exit, _ -> version
  end

  defp back_token_floor(shard_id, version) do
    case Fathom.Shard.Storage.put_token_floor(shard_id, version) do
      :ok ->
        :ok

      {:error, reason} = error ->
        Logger.warning("token floor backstop write failed for #{shard_id}: #{inspect(reason)}")
        error
    end
  rescue
    e ->
      Logger.warning("token floor backstop write failed for #{shard_id}: #{Exception.message(e)}")
      {:error, e}
  catch
    :exit, reason ->
      Logger.warning("token floor backstop write failed for #{shard_id}: #{inspect(reason)}")
      {:error, {:exit, reason}}
  end

  @doc """
  Writes `shard_id`'s CURRENT directory revocation version to the durable storage floor (monotonic),
  returning the storage outcome — the retryable form of the best-effort mirror `revoke/1` writes
  (expert review 2026-11-07 #30). `:ok` when there is nothing to mirror (no directory row, or never
  raised past the default 1). Raises on a directory read failure, so an Oban job retries it.
  """
  @spec mirror_floor(String.t()) :: :ok | {:error, term()}
  def mirror_floor(shard_id) do
    case Directory.token_version(shard_id) do
      version when is_integer(version) and version > 1 -> back_token_floor(shard_id, version)
      _ -> :ok
    end
  end

  # Best-effort fleet push (round-2 #24): a notify failure must never fail the revoke/rotate — the
  # directory bump is the durable truth and the TTL converges. `bumped_at` (ISO or nil) carries the
  # rotation grace instant so other nodes honor it too.
  defp notify_revocation(shard_id, version, bumped_at) do
    Oban.Notifier.notify(Oban, :fathom_revocations, %{
      shard_id: shard_id,
      version: version,
      bumped_at: encode_bumped_at(bumped_at)
    })

    :ok
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  defp encode_bumped_at(nil), do: nil
  defp encode_bumped_at(%DateTime{} = dt), do: DateTime.to_iso8601(dt)

  @doc """
  Boot guard (called from `Fathom.BootChecks.run!/0`, which `Fathom.Application.start/2` runs): refuse to start with a
  nonsense `:hrana_auth` value, or with auth required but no usable signing
  secret — better a loud boot failure than a node that 401s all traffic (or,
  worse, one that a typo silently left open).
  """
  @spec check_config!() :: :ok
  def check_config! do
    configured = Application.get_env(:fathom, :hrana_auth, :disabled)

    if configured not in [:required, :disabled] do
      raise "config error: :hrana_auth must be :required or :disabled, got #{inspect(configured)}"
    end

    if configured == :required and byte_size(secret!()) < 32 do
      raise "config error: :hrana_auth is :required but secret_key_base is too short " <>
              "(need >= 32 bytes) — generate one with: mix phx.gen.secret"
    end

    # The boot warning the moduledoc has promised all along (round-2 #36): running
    # :required on the secret_key_base FALLBACK silently couples the data-path
    # credential to web session/CSRF signing — a routine web SECRET_KEY_BASE
    # rotation then invalidates every outstanding Hrana token, fleet-wide.
    if configured == :required and is_nil(Application.get_env(:fathom, :hrana_token_secret)) do
      Logger.warning(
        "hrana_auth is :required with no :hrana_token_secret — tokens are signing with " <>
          "the web secret_key_base, so rotating it will invalidate EVERY Hrana token. " <>
          "Set HRANA_TOKEN_SECRET to decouple the data path from web sessions."
      )
    end

    # No default expiry (#24 warned; #37 REFUSES in prod): a bearer token minted with no max_age
    # lives forever, so a leaked credential's exposure grows unbounded and no amount of after-the-
    # fact tooling recovers a token you did not know existed. A warning was the right first step
    # while rotation still meant an outage; it no longer does (`rotate/1` is zero-downtime with a
    # grace window), so there is no longer a good reason to run `:required` with immortal tokens.
    #
    # Refuse in PROD only, matching `Fathom.BootChecks.check_template_default!`. Dev and test mint
    # freely, and a deployment that genuinely wants immortal tokens sets HRANA_TOKEN_MAX_AGE to a
    # very large number — an explicit choice recorded in config rather than an unnoticed default.
    if configured == :required and max_age() == :infinity do
      if Application.get_env(:fathom, :env) == :prod do
        raise """
        hrana_auth is :required but :hrana_token_max_age is unset, so tokens NEVER expire.

        A leaked Hrana token would be valid forever, and until expert review #37 there was no
        record of which tokens had been issued at all — so "revoke what leaked" had no input.

        Set HRANA_TOKEN_MAX_AGE (seconds). Rotation is zero-downtime (HranaAuth.rotate/1 keeps the
        previous version valid for :hrana_rotation_grace_ms), so a finite expiry does not mean a
        rotation outage. To deliberately keep long-lived tokens, set a large value explicitly —
        that is a choice in your config rather than an unnoticed default.
        """
      else
        Logger.warning(
          "hrana_auth is :required but :hrana_token_max_age is unset (tokens NEVER expire). " <>
            "Set HRANA_TOKEN_MAX_AGE (seconds) to bound credential-leak exposure — rotation is " <>
            "zero-downtime (HranaAuth.rotate/1), so a finite expiry is safe. This is a REFUSAL " <>
            "in prod (expert review #37)."
        )
      end
    end

    :ok
  end

  # Anything that isn't exactly :disabled requires a token — a typo in the mode must
  # deny traffic (loud, recoverable), never silently open the fleet.
  defp mode do
    case Application.get_env(:fathom, :hrana_auth, :disabled) do
      :disabled -> :disabled
      _ -> :required
    end
  end

  # The token-signing secret: a DEDICATED :hrana_token_secret when set (expert
  # review #31 — decouples the data-path credential from web session/CSRF signing),
  # falling back to the endpoint's secret_key_base for backward compatibility. No
  # dependency on the endpoint process, so this works in mix tasks and before Edge
  # starts.
  defp secret! do
    Application.get_env(:fathom, :hrana_token_secret) ||
      Application.get_env(:fathom, FathomWeb.Endpoint, [])[:secret_key_base] ||
      raise "config error: :hrana_auth needs :hrana_token_secret (or a " <>
              "secret_key_base under config :fathom, FathomWeb.Endpoint)"
  end

  defp max_age, do: Application.get_env(:fathom, :hrana_token_max_age, :infinity)

  # The version a mint embeds: the caller's pinned one, else the directory's current one. A shard with
  # no directory row sits at the default 1. A read FAILURE is `{:error, :version_unavailable}`, never
  # 1 (expert review 2026-11-07 #35): 1 is below every raised floor, so a guessed mint is a token that
  # verifies as revoked — and the `mix fathom.token` task, the one caller that used to run without a
  # Repo, now starts it and probes this exact read before minting.
  defp mint_version(_canonical, version) when is_integer(version) and version > 0,
    do: {:ok, version}

  defp mint_version(canonical, nil) do
    case Directory.token_version(canonical) do
      nil -> {:ok, 1}
      version -> {:ok, version}
    end
  rescue
    e ->
      Logger.warning(
        "token mint for #{canonical}: directory read failed: #{Exception.message(e)}"
      )

      {:error, :version_unavailable}
  catch
    :exit, reason ->
      Logger.warning("token mint for #{canonical}: directory read failed: #{inspect(reason)}")
      {:error, :version_unavailable}
  end
end
