defmodule Fathom.Test.FaultyStorage do
  @moduledoc """
  Test storage backend: delegates to `Fathom.Shard.Storage.Local`, but fails the operation named
  in `config :fathom, :storage_fault` (one of `:acquire | :acquire_lands_then_errors | :renew |
  :pull | :read_heartbeat | :flush`, and the flush/object variants below) so a test can simulate a
  node being partitioned from the lease store / object store (S3). Used by the S6 chaos tests to
  prove the node FAILS CLOSED — it must never serve without a confirmed lease, and must never steal
  a shard when it can't read the current owner's heartbeat.

  `:acquire` fails BEFORE anything is written. `:acquire_lands_then_errors` is its opposite, the
  lost reply on the lock create (`:flush_lands_then_errors`'s twin): the lock is written and the
  caller is told the acquire failed. `FaultyStorageLockFaultsTest` pins both.
  """
  @behaviour Fathom.Shard.Storage

  alias Fathom.Shard.Storage.Local

  defp fault, do: Application.get_env(:fathom, :storage_fault)

  # Generic "run this 0-arity fun right before op X, inside the backend call" hook, set via
  # `config :fathom, :faulty_before, {op, fun}`. Lets a test inject an event mid-operation —
  # e.g. force a heartbeat lapse during acquire_lease to exercise the fence-baseline ordering
  # (finding #5) — without coupling this module to what the event is.
  defp run_before(op) do
    case Application.get_env(:fathom, :faulty_before) do
      {^op, fun} when is_function(fun, 0) -> fun.()
      _ -> :ok
    end
  end

  # Same hook, but handed the shard id. `:faulty_before` is GLOBAL Application env while shard
  # coordinators from earlier tests are still alive and still flushing, so a 0-arity hook used to
  # OBSERVE a call (rather than to inject a fault) fires for other people's shards and the observing
  # test flakes on whatever else the suite happens to be doing. Filtering belongs here, not in a
  # `Process.sleep`. A 0-arity fun still works, so existing callers are untouched.
  defp run_before(op, arg) do
    case Application.get_env(:fathom, :faulty_before) do
      {^op, fun} when is_function(fun, 1) -> fun.(arg)
      {^op, fun} when is_function(fun, 0) -> fun.()
      _ -> :ok
    end
  end

  # `:faulty_after_flush` — a 1-arity fun handed the shard id once a (6-arity) flush has COMPLETED,
  # still inside the caller's process and before its result is returned (the sibling of
  # `:faulty_after_pull`). It models an event landing DURING the real request, e.g. a heartbeat lapse
  # while a PUT is on the wire, which `:faulty_before {:flush, _}` cannot: the coordinator's own
  # pre-PUT `recheck_before_put/1` runs inside the backend call, so a lapse injected BEFORE the call
  # is caught by it and aborts the flush instead of being merged (expert review 2026-11-07 #12 — the
  # mid-flush lapse that survives is the one that lands after that recheck).
  defp run_after_flush(shard_id) do
    case Application.get_env(:fathom, :faulty_after_flush) do
      fun when is_function(fun, 1) -> fun.(shard_id)
      _ -> :ok
    end
  end

  # --- lock-etag semantics (expert review 2026-08-01 #9) -------------------------------------
  #
  # `Local` identifies a lock by `{owner, epoch}` only. The S3 backend also carries
  # `:lock_etag` — the etag of the lock object WE last wrote — and its release fast path is a
  # conditional `DELETE … If-Match: <that etag>`, where a 412 is a no-op ("the lock is not the
  # one I wrote").
  #
  # That difference makes a whole bug class INVISIBLE to `mix test`: any path that releases with
  # a lease whose `lock_etag` is stale succeeds against `Local` and silently leaks the lock
  # object against S3. Finding #9 was exactly that, on the drain path. So model the contract
  # here: stamp a fresh etag on every acquire/renew, and make release conditional on it.
  #
  # `:lock_etag_strict` gates it (default ON for this backend) so a test that predates the
  # contract can opt out rather than be rewritten.
  # :persistent_term, not ETS — an ETS table is owned by the process that created it, and the
  # first creator here is a shard coordinator, so the table died with it mid-test.
  defp bump_lock_etag(shard_id) do
    etag = "lock-#{System.unique_integer([:positive])}"
    :persistent_term.put({__MODULE__, :lock_etag, shard_id}, etag)
    etag
  end

  defp current_lock_etag(shard_id),
    do: :persistent_term.get({__MODULE__, :lock_etag, shard_id}, nil)

  @doc """
  Rotate the lock's etag WITHOUT changing its owner or epoch — what `S3.acquire_existing/4` does
  to the lock object on a same-owner reclaim, and what `renew_lease/3` does in legacy mode. The
  holder's cached `lock_etag` is now stale, so its conditional release 412s.
  """
  def rotate_lock_etag(shard_id), do: bump_lock_etag(shard_id)

  @doc """
  Hand the lock to a different owner, so a holder's release must be a genuine no-op rather than
  deleting a live owner's lock (finding #22). Rotates the etag too, since the new owner wrote it.
  """
  def replace_lock_owner(shard_id, new_owner) do
    # Written RAW, not via acquire_lease/3 — the lock is held by a live owner, so a legitimate
    # acquire correctly refuses. A takeover by another node is exactly a lock object that says
    # someone else, which is what we stage here.
    File.mkdir_p!(Local.dir())

    File.write!(
      Path.join(Local.dir(), "#{shard_id}.lock"),
      Jason.encode!(%{"owner" => new_owner, "epoch" => 99, "expires_at_ms" => now_ms() + 60_000})
    )

    bump_lock_etag(shard_id)
    :ok
  end

  defp now_ms, do: System.system_time(:millisecond)

  defp strict_lock_etag?, do: Application.get_env(:fathom, :lock_etag_strict, true)

  @impl true
  def acquire_lease(shard_id, owner, ttl_ms) do
    run_before(:acquire, shard_id)

    cond do
      fault() == :acquire ->
        {:error, {:transient_lookup, :s3_unreachable}}

      # THE LOST LOCK REPLY (expert review 2026-11-07 #26/#6). S3's lock create/steal PUT is never
      # retried by Req, and a reset connection or a 5xx from a store that applied it reports an
      # error for a lock that EXISTS. `:acquire` above fails before anything is written, which is
      # the opposite case and the only one this double could express: it returned before
      # `Local.acquire_lease` ran, so no test could stage a lock that names a node whose acquire
      # reported failure. The error is deliberately NOT `{:transient_lookup, _}` — that is what S3's
      # `acquire_existing/4` returns for a read blip, where nothing was written; a raw error is what
      # an ambiguous PUT surfaces.
      fault() == :acquire_lands_then_errors ->
        case Local.acquire_lease(shard_id, owner, ttl_ms) do
          {:ok, _lease} ->
            _ = bump_lock_etag(shard_id)
            {:error, :s3_unreachable}

          other ->
            other
        end

      true ->
        case Local.acquire_lease(shard_id, owner, ttl_ms) do
          {:ok, lease} ->
            {:ok, lease |> Map.put(:lock_etag, bump_lock_etag(shard_id)) |> maybe_recreated()}

          other ->
            other
        end
    end
  end

  # `:faulty_acquire_recreated` models S3's `acquire_existing/4` `:not_found` branch (expert review
  # 2026-10-17 #1): the first create 412'd on a live holder's lock, the holder released, and the lock
  # was re-created. `Local` acquires atomically and has no such branch, so the double stamps the flag
  # the S3 backend would; `S3RecreateFlagTest` pins that S3 really sets it. Only a fresh (non-takeover)
  # lease, which is the only kind that branch produces.
  defp maybe_recreated(lease) do
    if Application.get_env(:fathom, :faulty_acquire_recreated) == true and
         lease[:took_over] != true,
       do: Map.put(lease, :recreated, true),
       else: lease
  end

  @impl true
  def renew_lease(shard_id, lease, ttl_ms) do
    renew_delay()

    # The heartbeat-mode lapse revalidation renews the lock (Jepsen 2026-10-24, `RevalidateCasTest`)
    # where it used to call `check_lease`, so the two hooks tests used to hold or fail that re-check
    # live here too: `:faulty_renew_lease` (a 0-arity fun run first, e.g. to block) and
    # `:faulty_renew_lease_result` (a forced result).
    case Application.get_env(:fathom, :faulty_renew_lease) do
      fun when is_function(fun, 0) -> fun.()
      _ -> :ok
    end

    case Application.get_env(:fathom, :faulty_renew_lease_result) do
      nil -> modelled_renew(shard_id, lease, ttl_ms)
      forced -> forced
    end
  end

  defp modelled_renew(shard_id, lease, ttl_ms) do
    cond do
      fault() == :renew ->
        {:error, {:transient, :s3_unreachable}}

      # RENEW IS IF-MATCH FENCED, and this double did not model that (expert review 2026-08-24
      # #8). It rotated the etag on every renew but never CHECKED the incoming one — it enforced
      # If-Match on RELEASE only. `Storage.Local` is worse: it matches on `{owner, epoch}` alone,
      # so two concurrent same-lease renews both succeed. That gap made an entire class of bugs
      # structurally invisible to `mix test`, including #8 itself: a coordinator whose renew timer
      # raced its own flush fence 412s against real S3, and no test could express it.
      #
      # The real contract has TWO halves and modelling only the first is what broke
      # `shard_lease_release_test.exs`'s legacy case here. S3's `renew_lease/3` 412s on a stale
      # etag, and then disambiguates: a lock still naming our own `{owner, epoch}` is our own
      # concurrent write, so it re-reads and re-issues fenced on the fresh etag. Only a lock that
      # moved to someone else is `:superseded`. Model both.
      stale_lock_etag?(shard_id, lease) ->
        renew_after_own_write(shard_id, lease, ttl_ms)

      true ->
        do_renew(shard_id, lease, ttl_ms)
    end
  end

  # True when the caller's cached `lock_etag` is not the lock's current one. A lease with no
  # cached etag takes S3's own legacy read-then-fence path, which cannot be stale by
  # construction, so it is never refused here. Gated by `:lock_etag_strict` like the release
  # fence, so a test that predates the contract can opt out rather than be rewritten.
  defp stale_lock_etag?(shard_id, lease) do
    case {strict_lock_etag?(), lease} do
      {true, %{lock_etag: etag}} when is_binary(etag) -> etag != current_lock_etag(shard_id)
      _ -> false
    end
  end

  # The 412 recovery: still ours ⇒ our own writer rotated it, adopt and renew; anyone else ⇒
  # genuinely superseded. Mirrors `S3.renew_after_own_write/4`.
  defp renew_after_own_write(shard_id, lease, ttl_ms) do
    case Local.check_lease(shard_id, lease) do
      :ok -> do_renew(shard_id, lease, ttl_ms)
      # A failed READ of the lock is unknown, not superseded (expert review 2026-12-01 #4): the real
      # store passes it through as the caller's transient. `check_lease` already answers
      # `{:error, :superseded}` for a lock that moved or is gone.
      {:error, _} = verdict_or_unknown -> verdict_or_unknown
    end
  end

  defp do_renew(shard_id, lease, ttl_ms) do
    case Local.renew_lease(shard_id, lease, ttl_ms) do
      # A renew REWRITES the lock object, so its etag rotates — the detail that made #9's
      # stale-lease release a silent no-op against real S3.
      {:ok, renewed} -> {:ok, Map.put(renewed, :lock_etag, bump_lock_etag(shard_id))}
      other -> other
    end
  end

  # Optional artificial lease-renew latency (ms) so a test can make the legacy-mode flush fence's
  # renew PUT slow — proving it runs OFF the coordinator process and doesn't block the mailbox
  # (expert review 2026-07-18 #18).
  defp renew_delay do
    case Application.get_env(:fathom, :storage_renew_delay_ms) do
      ms when is_integer(ms) and ms > 0 -> Process.sleep(ms)
      _ -> :ok
    end
  end

  @impl true
  def pull(shard_id, local_path) do
    delay()
    run_before(:pull, shard_id)

    if fault() == :pull do
      {:error, :s3_unreachable}
    else
      result = Local.pull(shard_id, local_path)
      run_after_pull(shard_id, result)
      result
    end
  end

  # `:faulty_after_pull` — a 2-arity fun handed `(shard_id, result)` once the GET has RETURNED, in
  # the pulling process. `run_before(:pull)` fires before the read, so it cannot stage "the GET was
  # served, THEN the object moved": the speculative cold pull racing a peer's final flush + release
  # (expert review 2026-10-17 #1).
  defp run_after_pull(shard_id, result) do
    case Application.get_env(:fathom, :faulty_after_pull) do
      fun when is_function(fun, 2) -> fun.(shard_id, result)
      _ -> :ok
    end
  end

  # Optional artificial pull latency (ms) so a test can make a cold open slow enough to
  # exercise the checkout call timeout without a real slow backend.
  defp delay do
    case Application.get_env(:fathom, :storage_pull_delay_ms) do
      ms when is_integer(ms) and ms > 0 -> Process.sleep(ms)
      _ -> :ok
    end
  end

  # Optional artificial flush latency (ms) so a test can make a coordinator's terminate
  # flush-to-storage slow — the "slow/hung S3" the admission-path eviction budget guards
  # against (expert review 2026-07-14 #7).
  defp flush_delay do
    case Application.get_env(:fathom, :storage_flush_delay_ms) do
      ms when is_integer(ms) and ms > 0 -> Process.sleep(ms)
      _ -> :ok
    end
  end

  @impl true
  def read_heartbeat(owner) do
    # `:faulty_before {:read_heartbeat, fun}` fires here handed the owner, so a test can block or
    # observe the read IN THE PROCESS THAT PERFORMS IT — which is how the previous-incarnation
    # recheck's off-process move is pinned (expert review 2026-09-05 #25): the hook runs in the
    # Task, not the liveness GenServer.
    run_before(:read_heartbeat, owner)

    if fault() == :read_heartbeat,
      do: {:error, :s3_unreachable},
      else: Local.read_heartbeat(owner)
  end

  @impl true
  def flush(shard_id, local_path) do
    flush_delay()

    cond do
      fault() == :flush -> {:error, :s3_unreachable}
      fault() == :flush_too_large -> {:error, {:object_too_large, 6_000_000_000}}
      true -> Local.flush(shard_id, local_path)
    end
  end

  @impl true
  def flush(shard_id, local_path, expected_etag, position \\ nil, lineage \\ nil, opts \\ []) do
    # run_before(:flush, shard_id) lets a test steal the shard (overwrite the object) in the window
    # between the coordinator's fence check and this write, exercising the fenced flush (#15). The
    # shard-id form (not the bare 0-arity one) so a test that only wants to OBSERVE its own shard's
    # flush can filter out other coordinators still draining — see run_before/2's note.
    run_before(:flush, shard_id)
    flush_delay()

    cond do
      fault() == :flush ->
        {:error, :s3_unreachable}

      # The PERMANENT flush failure (#37): past the S3 single-PUT ceiling, every retry fails
      # identically forever while the shard keeps acking writes. Staging a real 5 GiB object is
      # not an option, so the backend reports the same error shape the S3 backend does.
      fault() == :flush_too_large ->
        {:error, {:object_too_large, 6_000_000_000}}

      # THE LOST RESPONSE (expert review 2026-08-01 #4). The PUT lands server-side and the
      # response never gets back — a documented real case on the S3 path
      # (Mint.TransportError{reason: :closed}). The object advances; the coordinator believes
      # the flush failed and keeps its old fence etag. The NEXT flush then 412s against our
      # own earlier write, and the "lock still ours" reconcile used to conclude the object was
      # current and mark the shard clean, discarding everything written in between.
      fault() == :flush_lands_then_errors ->
        _ = Local.flush(shard_id, local_path, expected_etag, position, lineage, opts)
        {:error, :s3_unreachable}

      # THE FAILED ATTEMPT THAT STILL RECORDED AN INTENT (expert review 2026-11-07 #23). The real S3
      # backend calls `:pre_put` (which durably records the flush intent in the provenance sidecar)
      # after compress+hash and immediately BEFORE the PUT, so an attempt that then fails before
      # reaching the store (connect refused, a 5xx from a proxy) has already recorded its md5 and
      # pushed an older unresolved intent toward the sidecar's two-slot limit. The plain `:flush`
      # fault above returns before ever calling `:pre_put`, so no test could express it.
      fault() == :flush_fails_after_pre_put ->
        with pre_put when is_function(pre_put, 1) <- Keyword.get(opts, :pre_put) do
          _ = pre_put.(local_md5_hex(local_path))
        end

        {:error, :s3_unreachable}

      # THE STALLED PUT (expert review 2026-11-04 #3): the body never finishes, so the call never
      # returns. `:flush_lands_then_hangs` is the worse variant: the object advances server-side,
      # then the caller waits forever for a response that never comes.
      fault() == :flush_hangs ->
        Process.sleep(:infinity)

      fault() == :flush_lands_then_hangs ->
        _ = Local.flush(shard_id, local_path, expected_etag, position, lineage, opts)
        Process.sleep(:infinity)

      true ->
        result = Local.flush(shard_id, local_path, expected_etag, position, lineage, opts)
        run_after_flush(shard_id)
        result
    end
  end

  defp local_md5_hex(path),
    do: :md5 |> :crypto.hash(File.read!(path)) |> Base.encode16(case: :lower)

  # The position stamp must exist on the DOUBLE, not just the real backends. This suite's default
  # backend is this module, so a contract implemented only in `Local`/`S3` would be a contract no
  # test ever exercises — the same gap that once made an entire class of stale-lease bugs
  # structurally invisible to `mix test` (AGENTS.md).
  @impl true
  def object_position(shard_id) do
    if fault() == :object_position,
      do: {:error, :s3_unreachable},
      else: Local.object_position(shard_id)
  end

  # Same reasoning as `object_position/1` above, plus one fault mode this double exists for:
  # `:object_head_moves` makes the SECOND and later reads report a different etag, which is the
  # only way to stage "another node flushed while we were pulling a replica" without a second live
  # node and a real race. A2's recovery re-reads this head after the transfer precisely to catch
  # that, and a check that no test can drive is a check nobody knows is wired up.
  @impl true
  def object_head(shard_id) do
    # `run_before(:object_head)` exists for the opposite of the usual reason: not to inject a fault,
    # but to make a call OBSERVABLE so a test can assert it never happened. The A2 cost gate
    # (`Fathom.Shard.nothing_to_promote?/1`) is invisible to outcome assertions — an open that skips
    # the fleet path and an open that takes it and finds nothing both serve the stored object — so
    # counting this call is the only way to tell them apart. Shard-scoped, because the suite has
    # other coordinators flushing while an observing test holds this global hook.
    run_before(:object_head, shard_id)

    # `:object_head` fails the read outright: the store-unreadable case behind a `:unknown` lineage
    # and an uncomputable takeover claim (expert review 2026-10-12 #21).
    head =
      case object_etag_fault(shard_id) do
        :pass ->
          if(fault() == :object_head,
            do: {:error, :s3_unreachable},
            else: Local.object_head(shard_id)
          )

        {:error, _} = error ->
          error

        _ ->
          Local.object_head(shard_id)
      end

    case head do
      {:ok, head} when is_map(head) ->
        cond do
          fault() == :object_head_moves and bump_head_reads() > 1 ->
            {:ok, %{head | etag: head.etag <> "-moved"}}

          # The RE-read errors while the first read succeeded (expert review 2026-10-13 N3).
          fault() == :object_head_reread_fails and bump_head_reads() > 1 ->
            {:error, :s3_unreachable}

          true ->
            {:ok, head}
        end

      other ->
        other
    end
  end

  @impl true
  def object_user_version(shard_id), do: Local.object_user_version(shard_id)

  # Counts calls so the fault can fire on the RE-read rather than the first one — the first read
  # is what the promote decision is made against, so moving it would test nothing.
  defp bump_head_reads do
    n = (Process.get(:faulty_storage_head_reads) || 0) + 1
    Process.put(:faulty_storage_head_reads, n)
    n
  end

  # `run_before(:object_etag)` is what lets a test RAISE from a storage call that the coordinator
  # makes DIRECTLY (not inside a rescued Task) while it already holds the lease — the warm open's
  # `post_lease_warm_check/3`. Every other fault mode here returns an `{:error, _}` tuple, and a
  # tuple takes the open's ordinary failure path, which already released. The un-covered class was
  # an EXCEPTION (a `Req.TransportError` raised out of a HEAD under load), which skipped the
  # release entirely and stranded the lock. See the guard in `Fathom.Shard.handle_continue/2`.
  #
  # `:faulty_object_etag` is the RETURN-VALUE fault mode (integration review of expert review
  # 2026-10-20-2027 #22): `{shard_id, result}` makes `object_etag/1` (and `object_head/1`) for THAT
  # shard answer `result` (e.g. `{:error, :timeout}`) instead of reading the store; `{shard_id, fun}`
  # calls the 0-arity `fun` per read, and `:pass` from it delegates to the store. The raising hook
  # above cannot express "the HEAD came back as an error tuple", which is what the open's fail-safe
  # branches see from a real S3 timeout.
  @impl true
  def object_etag(shard_id) do
    # Handed the shard id (a 1-arity hook) so a test can act on ITS shard only; 0-arity still works.
    run_before(:object_etag, shard_id)

    case object_etag_fault(shard_id) do
      :pass -> Local.object_etag(shard_id)
      result -> result
    end
  end

  defp object_etag_fault(shard_id) do
    case Application.get_env(:fathom, :faulty_object_etag) do
      {^shard_id, fun} when is_function(fun, 0) -> fun.()
      {^shard_id, result} -> result
      _ -> :pass
    end
  end

  # Mirrors S3's conditional release: If-Match the etag WE last wrote. A mismatch is a 412,
  # which the STORE treats as a no-op — the lock stays. Releasing with a lease whose lock_etag has
  # since rotated (a legacy-mode renew, or a same-owner reclaim rewriting the lock) therefore
  # leaks the lock unless the backend resolves the 412, which is finding #9's mechanism.
  #
  # This models the S3 BACKEND MODULE, not just the store, so it mirrors
  # `S3.resolve_412_release/2` too: on a mismatch, re-read the holder and tell the two cases
  # apart. Still ours at a different etag ⇒ finish the release (the leak the retry closes).
  # Someone else's ⇒ genuine no-op, never delete a live owner's lock (finding #22).
  #
  # Without this the double would report the FIXED backend's behaviour as a leak and the fix
  # would be untestable — the same reason the lock-etag contract was modelled here at all.
  @impl true
  def release_lease(shard_id, %{lock_etag: etag} = lease) when is_binary(etag) do
    run_before(:release, shard_id)

    if strict_lock_etag?() and current_lock_etag(shard_id) != etag do
      resolve_412_release(shard_id, lease)
    else
      Local.release_lease(shard_id, lease)
    end
  end

  def release_lease(shard_id, lease) do
    run_before(:release, shard_id)
    Local.release_lease(shard_id, lease)
  end

  # The claim-keeping release (expert review 2026-10-12 #3) under the SAME lock-etag contract as
  # `release_lease/2` above — the S3 backend If-Matches the marker PUT exactly as it does the DELETE,
  # with the same 412 resolution. The marker is a lock WRITE, so it rotates the etag like any other.
  @impl true
  def release_lease_keeping_claim(shard_id, lease, claim) do
    # Observable like `release_lease/2`: the hook runs in the RELEASING process (the coordinator).
    run_before(:release, shard_id)

    cond do
      strict_lock_etag?() and is_binary(lease[:lock_etag]) and
          current_lock_etag(shard_id) != lease[:lock_etag] ->
        Fathom.Shard.Storage.resolve_stale_release(
          shard_id,
          lease,
          fn ->
            case Local.check_lease(shard_id, lease) do
              :ok -> {:ours, current_lock_etag(shard_id)}
              _ -> :not_ours
            end
          end,
          fn _fresh -> marker_written(shard_id, lease, claim) end
        )

      true ->
        marker_written(shard_id, lease, claim)
    end
  end

  defp marker_written(shard_id, lease, claim) do
    with :ok <- Local.release_lease_keeping_claim(shard_id, lease, claim) do
      bump_lock_etag(shard_id)
      :ok
    end
  end

  # Reports the FACT and performs the retry; the DECISION is
  # `Fathom.Shard.Storage.resolve_stale_release/4`, exactly as the S3 backend does it. Keeping the
  # policy in lib/ is what makes the fix testable at all: the default suite runs THIS module as its
  # backend, so a policy implemented privately in each backend would only ever be tested against
  # the double.
  #
  # `check_lease/2` (owner + epoch, liveness-independent) rather than `lease_holder/1`, which is
  # gated on the owner being live — the leak case is precisely a LIVE owner, but the question here
  # is "is this lock still mine", not "is its owner alive". A same-owner reclaim rewrites the lock
  # at the SAME epoch, so owner+epoch still match and the retry fires.
  defp resolve_412_release(shard_id, lease) do
    Fathom.Shard.Storage.resolve_stale_release(
      shard_id,
      lease,
      fn ->
        case Local.check_lease(shard_id, lease) do
          :ok -> {:ours, current_lock_etag(shard_id)}
          _ -> :not_ours
        end
      end,
      fn _fresh -> Local.release_lease(shard_id, lease) end
    )
  end

  # The lock a failed acquire may have left naming `owner` (expert review 2026-11-07 #26). A
  # release WRITES the lock (a delete or a marker), so the etag rotates like any other lock write.
  @impl true
  def release_if_owned(shard_id, owner) do
    run_before(:release, shard_id)

    with :ok <- Local.release_if_owned(shard_id, owner) do
      _ = bump_lock_etag(shard_id)
      :ok
    end
  end

  @impl true
  def check_lease(shard_id, lease) do
    # A dedicated hook (separate from run_before/:faulty_before, whose single slot a test
    # may already be using to force the data-PUT 412) to hold the periodic flush's
    # 412-reconcile lock re-check WHILE the 412 is in flight — proving that re-check runs
    # off the coordinator process (expert review 2026-07-14 #8). The two hooks fire on
    # different ops: :faulty_before {:flush, ...} on the PUT, :faulty_check_lease here.
    case Application.get_env(:fathom, :faulty_check_lease) do
      fun when is_function(fun, 0) -> fun.()
      _ -> :ok
    end

    # A forced result, so a test can make the re-check answer TRANSIENTLY rather than
    # "someone else holds it" (expert review 2026-08-24 #10). The drop path's 412 handler used a
    # bare `_` for everything that was not `:ok`, conflating those two — and the transient case is
    # the one where we still hold the lock and returning strands it. `Local.check_lease/2` can
    # only ever say ours / not-ours, so the distinction was inexpressible without this.
    case Application.get_env(:fathom, :faulty_check_lease_result) do
      nil -> Local.check_lease(shard_id, lease)
      forced -> forced
    end
  end

  @impl true
  def lease_holder(shard_id), do: Local.lease_holder(shard_id)

  @impl true
  # `:faulty_released_dirty` forces the answer (e.g. `{:error, :timeout}`: the lock could not be READ),
  # the unreadable-marker case of expert review 2026-12-01 #7.
  def released_dirty?(shard_id) do
    case Application.get_env(:fathom, :faulty_released_dirty) do
      nil -> Local.released_dirty?(shard_id)
      forced -> forced
    end
  end

  @impl true
  # COUNTED, so a test can prove the round trip is not made (expert review 2026-08-26 #23). The
  # acquire error now carries the steal instant, and `Shards.holder_stealable_at/4` uses it instead
  # of asking again — a claim that is only checkable if the ask is observable. Counted in the
  # CALLER's process dictionary, which is where `held_retry/4` runs, matching the
  # `:faulty_storage_head_reads` counter above.
  def lease_stealable_at(shard_id) do
    Process.put(:faulty_stealable_at_reads, (Process.get(:faulty_stealable_at_reads) || 0) + 1)
    Local.lease_stealable_at(shard_id)
  end

  @impl true
  def renew_heartbeat(owner, ttl_ms), do: Local.renew_heartbeat(owner, ttl_ms)
  @impl true
  def renew_heartbeat(owner, ttl_ms, opts) do
    # `:faulty_renew_heartbeat` is a 1-arity fun handed the OPTS of this attempt. It returns
    # `:pass` to delegate, or a `{:ok, _} | {:error, _}` to force that result. Added for expert
    # review 2026-08-26 #14, whose own text notes that nothing in heartbeat_test.exs exercised a
    # slow or failing renew — which is why four compounding defects lived on this path.
    case Application.get_env(:fathom, :faulty_renew_heartbeat) do
      fun when is_function(fun, 1) ->
        case fun.(opts) do
          :pass -> with_skew(Local.renew_heartbeat(owner, ttl_ms, opts))
          forced -> forced
        end

      _ ->
        with_skew(Local.renew_heartbeat(owner, ttl_ms, opts))
    end
  end

  # `:heartbeat_skew_ms` models an owner whose WALL CLOCK lags the store by N ms (expert review
  # 2026-09-05 #16): the store's Date reads N ms ahead of the owner's local now. Storage.Local uses
  # ONE clock (owner and store both `now_ms`), so owner-vs-store skew is unrepresentable in mix test
  # — this fault overrides the store-clock third element the /3 contract carries. Absent ⇒ zero
  # skew (the delegated value is left untouched).
  defp with_skew({:ok, hb, _store_now} = ok) do
    case Application.get_env(:fathom, :heartbeat_skew_ms) do
      n when is_integer(n) -> {:ok, hb, Fathom.Shard.Storage.now_ms() + n}
      _ -> ok
    end
  end

  defp with_skew(other), do: other

  @impl true
  def clear_heartbeat(owner), do: Local.clear_heartbeat(owner)
  @impl true
  def retain(shard_id, version) do
    # run_before(:retain) lets a test steal the shard mid-migration (the migrator retains the
    # prev version just before the copy + its pre-flush fence), exercising the self-fence (#7).
    run_before(:retain)
    Local.retain(shard_id, version)
  end

  @impl true
  def restore(shard_id, version) do
    # run_before(:restore) lets a test steal the shard (change the live object) in the window
    # between the migrator's read-only fence and this copy-back — the revert counterpart of the
    # {:flush, ...} hook (expert review 2026-07-14 #4). Also on the arity-2 (unconditional) clause
    # so the pre-fix reproduction, which calls restore/2, injects the steal at the same point.
    run_before(:restore)
    Local.restore(shard_id, version)
  end

  @impl true
  def restore(shard_id, version, expected_etag) do
    run_before(:restore)
    Local.restore(shard_id, version, expected_etag)
  end

  # `:faulty_drop_version` is a 2-arity function (shard id, version) returning `:pass` or the result to
  # answer instead, so a test can fail a retirement's drop.
  @impl true
  def drop_version(shard_id, version) do
    case Application.get_env(:fathom, :faulty_drop_version) do
      fun when is_function(fun, 2) ->
        case fun.(shard_id, version) do
          :pass -> Local.drop_version(shard_id, version)
          result -> result
        end

      _ ->
        Local.drop_version(shard_id, version)
    end
  end

  @impl true
  def version_present?(shard_id, version), do: Local.version_present?(shard_id, version)

  @impl true
  def version_state(shard_id, version), do: Local.version_state(shard_id, version)

  @impl true
  def put_tombstone(shard_id) do
    # run_before(:put_tombstone, shard_id) fires between purge's first sweep and its marker, which
    # is where a racing migration's retain copy lands (expert review 2026-09-29 #20).
    run_before(:put_tombstone, shard_id)
    Local.put_tombstone(shard_id)
  end

  @impl true
  def tombstoned_ids, do: Local.tombstoned_ids()
  # `storage_fault: {:tombstone_read, shard_id}` fails the marker read of THAT id only (the open
  # path's cold-absent gate, expert review 2026-11-07 #14), so a test can express an unreadable
  # marker without touching any other shard's reads. `:faulty_before {:tombstone_present, fun}` is
  # handed the id, so a test can count the reads.
  @impl true
  def tombstone_present?(shard_id) do
    run_before(:tombstone_present, shard_id)

    case fault() do
      {:tombstone_read, ^shard_id} -> {:error, :s3_unreachable}
      _ -> Local.tombstone_present?(shard_id)
    end
  end

  @impl true
  def put_token_floor(shard_id, version), do: Local.put_token_floor(shard_id, version)
  @impl true
  def read_token_floor(shard_id), do: read_token_floor(shard_id, [])

  # `:faulty_before` `{:read_token_floor, fun}` runs inside the backend call (so a test can stall or
  # count it); `fun` is handed the shard id. The budgeted /2 is what `Revocations` calls on the
  # hello path, so the hook sees every cold-miss storage read.
  @impl true
  def read_token_floor(shard_id, opts) do
    run_before(:read_token_floor, shard_id)
    Local.read_token_floor(shard_id, opts)
  end

  @impl true
  def pull_snapshot(shard_id, snapshot_id, local_path),
    do: Local.pull_snapshot(shard_id, snapshot_id, local_path)

  @impl true
  def fork_from(template_id, version, dst_shard_id) do
    # run_before(:fork_from) lets a test inject an event just before the fork's snapshot
    # copy lands at the dst live object (fork-from-template, finding #10).
    run_before(:fork_from)

    if fault() == :fork_from,
      do: {:error, :s3_unreachable},
      else: Local.fork_from(template_id, version, dst_shard_id)
  end

  @impl true
  def drop_live(shard_id), do: Local.drop_live(shard_id)

  @impl true
  def snapshot(shard_id, snapshot_id) do
    # `run_before(:snapshot, shard_id)` lets a test give each snapshot copy a real duration, the
    # only way to tell a serial snapshot loop from a concurrent one (expert review 2026-10-01 #27).
    run_before(:snapshot, shard_id)
    Local.snapshot(shard_id, snapshot_id)
  end

  # Injectable LIST failure (expert review 2026-08-26 #37). The drill used to match a bare `_` on
  # this call and return :ok, so a 403 from a bucket-policy change could kill snapshot verification
  # fleet-wide while every run reported the shard healthy. There was no seam to reproduce that,
  # which is why the branch had no test.
  @impl true
  def list_snapshots(shard_id) do
    # `run_before(:list_snapshots, shard_id)` gives each retention LIST a real duration, the only way
    # to tell a serial retention sweep from a concurrent one (expert review 2026-10-01 perf #27).
    run_before(:list_snapshots, shard_id)

    case Application.get_env(:fathom, :storage_list_snapshots_error) do
      nil -> Local.list_snapshots(shard_id)
      reason -> {:error, reason}
    end
  end

  @impl true
  def restore_snapshot_from_file(shard_id, local_path, expected_etag) do
    # `:restore_snapshot` fires at the moment the PROMOTION begins — after `Fathom.Snapshots` has
    # already read the snapshot's `PRAGMA user_version` to gate the restore — so a test can mutate
    # the stored snapshot in exactly the window expert review 2026-08-26 #25 is about.
    run_before(:restore_snapshot, shard_id)
    Local.restore_snapshot_from_file(shard_id, local_path, expected_etag)
  end

  @impl true
  def drop_snapshot(shard_id, snapshot_id), do: Local.drop_snapshot(shard_id, snapshot_id)

  # `:faulty_purge_shard` is a 1-arity function handed the shard id, returning `:pass` (delegate) or the
  # result to answer instead (e.g. `{:error, :boom}`), so a test can fail the purge of ONE shard.
  @impl true
  def purge_shard(shard_id) do
    case Application.get_env(:fathom, :faulty_purge_shard) do
      fun when is_function(fun, 1) ->
        case fun.(shard_id) do
          :pass -> Local.purge_shard(shard_id)
          result -> result
        end

      _ ->
        Local.purge_shard(shard_id)
    end
  end

  @impl true
  def any_shard_object?(shard_id) do
    run_before(:any_shard_object, shard_id)
    Local.any_shard_object?(shard_id)
  end

  @impl true
  def fork_shard(src_id, dst_id) do
    # `run_before(:fork_shard, dst_id)` gives a tenant fork a real duration (expert review 2026-10-15
    # #29: the dst lease must be renewed for the whole copy).
    run_before(:fork_shard, dst_id)
    Local.fork_shard(src_id, dst_id)
  end
end
