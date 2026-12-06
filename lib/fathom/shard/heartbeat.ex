defmodule Fathom.Shard.Heartbeat do
  @moduledoc """
  The node's single liveness heartbeat — the F1 fix that replaces per-shard lease
  renewal (the ~100k PUT/s/node storm at a million shards) with **one** PUT per node.

  A node is "alive" iff its `heartbeat/<owner>` object is fresh (see
  `Fathom.Shard.Storage`). This GenServer renews that one object every `ttl/3` for
  the life of the node; `Fathom.Shard` coordinators no longer renew their shards.

  ## Fence for flushes

  A coordinator may only write a shard's data back to storage while it still owns
  the shard. A steal requires the owner's heartbeat to be *stale*, so a node whose
  heartbeat is continuously valid is never superseded. The coordinator records
  `generation/0` when it acquires a shard and calls `valid_for_write?/1` before each
  flush:

    * `:ok` — heartbeat valid with margin AND no lapse since acquire ⇒ we still own
      it ⇒ the write is safe to START, with no per-shard I/O.
    * `:revalidate` — valid, but the heartbeat lapsed since acquire ⇒ a steal *may*
      have happened during the gap ⇒ re-check the shard lock (`Storage.check_lease/2`)
      before writing, and self-fence if it was stolen.
    * `:not_valid` — heartbeat not comfortably valid ⇒ do NOT write (retry later);
      writing without confirmed liveness could race a steal.

  ## What the margin does and does not promise (expert review 2026-08-01 #28)

  This documentation used to say `:ok` meant the lease "won't expire mid-write". **It cannot
  promise that**, and the wording mattered because it is what stopped anyone asking how long a
  write takes. The margin is `max(div(ttl, 3), 1)` — 10 s at the default 30 s TTL — and is not
  derived from the write it is supposed to cover. That write is a full `quick_check` page scan
  plus `VACUUM INTO` plus a whole-object PUT. Measured against `Storage.Local`, no network:

      1.4 MB   8.9 ms        71 MB    265 ms
      13.8 MB  55.4 ms      284 MB  1,070 ms

  Dead linear at ~3.8 ms/MB, so the LOCAL half alone reaches the margin around 2.6 GB — under the
  4 GiB per-shard cap `Fathom.Shard.Connection` enforces, and before anything goes over the wire.

  What `:ok` does mean: the lease was valid with margin at the instant the write STARTED. The
  fence that actually prevents a clobber is the conditional PUT's etag (`If-Match`), not this —
  so an over-long write is not a correctness hole, it is a LOSS bias: shards whose flush outruns
  the margin take the `:superseded` self-fence path and quarantine an interval of acked writes,
  and small shards never do. That bias correlates with load, which is when failovers happen.

  `Fathom.Shard.snapshot_and_upload/1` re-checks this immediately before the PUT so the margin
  only has to cover the upload rather than scan + VACUUM + upload. It is cheap to do (this
  function is a lock-free ETS read in heartbeat mode) and it removes the purely-local part of the
  exposure, but it does not make the original promise true at every shard size. Sizing the TTL
  against the real flush distribution is the open question; `flush_p50_us` in the bench gate is
  the measurement that makes it answerable.

  A "lapse" is detected when a renewal tick finds the heartbeat already expired (a
  GC pause / partition let it lapse, during which another node could have stolen our
  shards). It bumps `generation` once per episode and broadcasts so coordinators can
  revalidate proactively instead of waiting for their next flush.
  """
  use GenServer

  require Logger

  alias Fathom.Shard.Storage

  # How many renewal attempts one cycle affords, and the pause between them (expert review
  # 2026-08-26 #14). Three, because each attempt is budgeted at `renew_ms / 3`; the pause exists
  # so a fast failure (connection refused, which returns in microseconds) cannot spin the
  # remaining budget.
  @renew_attempts 3
  @renew_retry_pause_ms 50
  @topic "fathom:heartbeat"

  @doc false
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc """
  This node's heartbeat owner string (matches the shard lease `owner`):
  `<node_key>#<boot nonce>` (expert review #6; the key — `Fathom.Rebalancer.node_key/0`, NODE_KEY
  or `node()` — rather than `node()` itself, expert review 2026-10-15 #17: the LB, rebalancer and
  command channel address nodes by it, and a consumer that RPCs needs `node()` separately). The incarnation nonce makes lease
  ownership boot-scoped — a lock held by a PREVIOUS incarnation of this node name
  is a foreign owner, so it goes through the liveness check and the epoch-bumping
  steal path instead of the silent same-owner/same-epoch reclaim, and a lingering
  same-name zombie (a replaced pod still S3-reachable) renews its OWN per-
  incarnation heartbeat object rather than sharing ours.
  """
  def owner, do: owner_for(incarnation())

  @doc """
  The owner string for boot nonce `nonce`: `<node_key>#<nonce>`. The ONE builder (expert review
  2026-11-07 #31): `owner/0` and the previous-incarnation lookup in `clear_previous_incarnation/0`
  each built it by hand, and when 2026-10-15 #17 moved `owner/0` from `node()` to the node key the
  lookup was left behind, so with `NODE_KEY` set the node never found its own predecessor's
  heartbeat (the same-machine fast restart and the leaked-object cleanup silently did nothing).
  Anything that must name an incarnation of THIS node calls this.
  """
  @spec owner_for(String.t()) :: String.t()
  def owner_for(nonce), do: "#{Fathom.Rebalancer.node_key()}##{nonce}"

  @doc false
  # The boot nonce, set by Fathom.Application.start before the tree (race-free).
  # Lazy fallback for standalone use (iex without the app); the put is last-wins,
  # acceptable outside the supervised boot path.
  def incarnation do
    case :persistent_term.get({Fathom, :incarnation}, nil) do
      nil ->
        nonce = Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)
        :persistent_term.put({Fathom, :incarnation}, nonce)
        nonce

      nonce ->
        nonce
    end
  end

  @doc "PubSub topic broadcast on a heartbeat lapse (`{:heartbeat_lapsed, generation}`)."
  def topic, do: @topic

  @doc """
  Whether the heartbeat process is running. Not the same question as `configured?/0`: a configured
  node's Heartbeat is unregistered between a crash and its restart, and registered (but not yet
  answering) while its `init/1` does storage I/O.
  """
  def running?, do: Process.whereis(__MODULE__) != nil

  @doc """
  Whether this node is CONFIGURED to run the heartbeat (`:heartbeat_server`, default `true`; the test
  config turns it off). The ONE reader: the supervision tree starts the process from it, and a
  coordinator's open refuses (rather than silently latching legacy liveness for life) when it is `true`
  and the heartbeat cannot answer (expert review 2026-11-07 #59).
  """
  @spec configured?() :: boolean()
  def configured?, do: Application.get_env(:fathom, :heartbeat_server, true)

  # The status ETS row: {:status, generation, mono_deadline_ms, margin_ms, wall_deadline_ms,
  # skew_ms}, written
  # by the heartbeat process on every renew/lapse (round-2 #26). Reading it is
  # lock-free from any process — no GenServer call, so a lapse-broadcast fan-out of
  # fence checks can neither flood the heartbeat's mailbox nor time out into the
  # per-shard renew_lease PUT storm (the F1 regression) while the process is merely
  # busy. The named table dies with the process, so "table absent" still means
  # "heartbeat down" and the callers' legacy fallback semantics are unchanged.
  @status_table __MODULE__.Status
  @last_deadline_key {__MODULE__, :last_deadline_ref}
  @no_deadline -9_223_372_036_854_775_808
  # A CLEAN stop is not "never published" (expert review 2026-10-13 #18): `terminate/2` has already
  # cleared this node's heartbeat object, so its keyspace is stealable at once and a reader that
  # finds the process down must refuse, not ack.
  @stopped -9_223_372_036_854_775_807

  @doc """
  The lapse generation this node's heartbeat last reached, kept beside the last deadline so it
  outlives a crashed Heartbeat process (`init` and every lapse write it). Nil before any heartbeat
  has ever started. Read-only; for the readers that must still answer when the process is down
  (audit 2026-11-28 #8).
  """
  @spec persisted_generation() :: non_neg_integer() | nil
  def persisted_generation do
    case :persistent_term.get(@last_deadline_key, nil) do
      nil ->
        nil

      ref ->
        case :atomics.get(ref, 2) do
          gen when gen >= 0 -> gen
          _ -> nil
        end
    end
  end

  @doc """
  The last renewal deadline (monotonic ms) this node's heartbeat ever published, `:stopped` after a
  clean stop (the heartbeat object is cleared, so the keyspace is stealable), or `nil` if it never
  published. Read-only; outlives a crashed Heartbeat process.
  """
  @spec last_deadline_ms() :: integer() | :stopped | nil
  def last_deadline_ms do
    case :persistent_term.get(@last_deadline_key, nil) do
      nil ->
        nil

      ref ->
        case :atomics.get(ref, 1) do
          @no_deadline -> nil
          @stopped -> :stopped
          ms -> ms
        end
    end
  end

  # One signed atomic, created once and never replaced: `persistent_term.put` of a CHANGED value
  # triggers a global scan, so the ref is stored once and the deadline moves with `:atomics.put`.
  defp deadline_ref do
    case :persistent_term.get(@last_deadline_key, nil) do
      nil ->
        # Slot 1: the last confirmed deadline. Slot 2: the lapse generation (-1 = never started).
        ref = :atomics.new(2, signed: true)
        :atomics.put(ref, 1, @no_deadline)
        :atomics.put(ref, 2, -1)
        :persistent_term.put(@last_deadline_key, ref)
        ref

      ref ->
        ref
    end
  end

  @doc "Current lapse generation; a coordinator records this when it acquires a shard."
  @spec generation() :: non_neg_integer()
  def generation do
    case status() do
      {gen, _deadline, _margin, _wall, _skew} -> gen
      # Down (or booting): the call preserves the old exit-when-down semantics.
      :down -> GenServer.call(__MODULE__, :generation)
    end
  end

  @doc "Fence check for a flush given the generation recorded at acquire. See the moduledoc."
  @spec valid_for_write?(non_neg_integer()) :: :ok | :revalidate | :not_valid
  def valid_for_write?(acquire_gen) do
    case status() do
      {gen, deadline, margin, wall_deadline, _skew} ->
        now = System.monotonic_time(:millisecond)

        cond do
          # Not comfortably valid (no confirmed renewal yet, expired, or about
          # to) — never write without confirmed liveness. Monotonic, so a
          # wall-clock step can't inflate perceived validity (expert review #21).
          is_nil(deadline) or now + margin >= deadline -> :not_valid
          # WALL-CLOCK TRIP-WIRE for lock-free readers (expert review 2026-10-15 #16). CLOCK_MONOTONIC
          # does not advance across a host suspend, so after one the monotonic deadline still reads
          # valid until the next renew tick (up to renew_ms) while peers, judging our stored
          # heartbeat on wall time, may already have stolen. The renew-tick trip-wire (do_renew)
          # cannot help the readers between ticks; this can. It ONLY TRIPS: it is checked after the
          # monotonic test and can turn :ok/:revalidate into :not_valid, never the reverse, so a wall
          # step cannot inflate validity (the #21 hazard). A forward step >= margin spuriously trips
          # (accepted, same as R1-4 / D10); a backward step trips nothing.
          wall_expired?(wall_deadline, margin) -> :not_valid
          gen != acquire_gen -> :revalidate
          true -> :ok
        end

      :down ->
        GenServer.call(__MODULE__, {:valid_for_write, acquire_gen})
    end
  end

  # Pure, public for the boundary test. `nil` (no wall deadline published yet) never trips; the
  # monotonic `is_nil(deadline)` test above already covers "no confirmed renewal".
  @doc false
  @spec wall_expired?(integer() | nil, integer()) :: boolean()
  def wall_expired?(nil, _margin), do: false

  def wall_expired?(wall_deadline, margin),
    do: System.system_time(:millisecond) + margin >= wall_deadline

  @doc """
  The last measured owner-behind-store clock skew in ms, clamped to >= 0; `0` when unknown (no
  renewal yet, the store sent no Date, the owner is AHEAD of the store, or the heartbeat is down).
  Published in the status row for the write breaker (expert review 2026-10-15 #22), which must
  subtract it from the steal instant a peer will compute against the store's clock.
  """
  @spec measured_skew_ms() :: non_neg_integer()
  def measured_skew_ms do
    case status() do
      {_gen, _deadline, _margin, _wall, skew} -> skew
      :down -> 0
    end
  end

  @doc """
  The safety margin `valid_for_write?/1` applies, in ms.

  This is how early a renewal deadline is treated as already unsafe, so it is also how long
  BEFORE a shard becomes stealable that a coordinator first sees `:not_valid`. The write
  circuit-breaker needs that offset to arm at the right moment rather than a whole TTL late
  (expert review 2026-08-01 #13). Falls back to the configured value when the heartbeat is
  down, which is the same `max(div(ttl, 3), 1)` the process itself computes.
  """
  @spec margin_ms() :: pos_integer()
  def margin_ms do
    case status() do
      {_gen, _deadline, margin, _wall, _skew} ->
        margin

      :down ->
        max(div(Storage.lease_ttl_ms(), 3), 1)
    end
  end

  @doc """
  The monotonic instant the published status first read `:not_valid`: `deadline - margin`. Nil when
  there is no integer deadline to derive it from (the heartbeat is down, it was cleanly stopped, or
  nothing ever renewed) or the heartbeat is not running.

  The write breaker anchors its episode here, never later than "now" (audit 2026-11-22 #6), so it
  counts `margin + steal_margin` from when the shard BECAME `:not_valid` and not from when a
  coordinator first looked. The deadline is the published one, or, for a restarted heartbeat whose
  initial row carries none, the LAST deadline a renewal confirmed (`last_deadline_ms/0`, which
  outlives the process; audit 2026-11-28 #6). A peer's steal clock runs from that last renewal, not
  from the restart, so anchoring at "now" left a node whose heartbeat crashed inside the margin
  window fencing writes up to `margin` after it became stealable. When that last deadline is still
  comfortably ahead (the ordinary restart), `deadline - margin` is in the future and the caller's
  `min(now, _)` keeps "now", so a healthy node with a slow first renew is not fenced early. Only the
  suspend trip-wire (deadline still ahead) and a clean stop or never-renewed node start at "now".
  """
  # `number()`: dialyzer cannot rule out a float margin from the status row's untyped slot.
  @spec not_valid_since_ms() :: number() | nil
  def not_valid_since_ms do
    case status() do
      {_gen, deadline, margin, _wall, _skew} when is_integer(deadline) ->
        deadline - margin

      {_gen, nil, margin, _wall, _skew} ->
        case last_deadline_ms() do
          last when is_integer(last) -> last - margin
          _ -> nil
        end

      _ ->
        nil
    end
  end

  @doc """
  A lock-free read of this node's lease health for the admin Cluster page (expert review
  2026-10-15 #9): the status row only, never a call into the heartbeat process.

    * `mode` - `:heartbeat` when the process (and so its status table) is up, else `:legacy`
      (coordinators fall back to per-shard renew PUTs).
    * `ms_until_deadline` - monotonic ms to the confirmed renewal deadline (negative once past);
      `nil` before the first confirmed renewal or when down.
    * `lapsed` - `true` when the node would currently be `:not_valid` (no confirmed renewal, or
      inside the margin of the deadline). Derived from the same row `valid_for_write?/1` reads, so
      it is also true for a skew self-lapse, whose deadline is pinned in the past.
  """
  @spec status_snapshot() :: %{
          mode: :heartbeat | :legacy,
          generation: non_neg_integer() | nil,
          ms_until_deadline: integer() | nil,
          margin_ms: pos_integer(),
          skew_ms: non_neg_integer(),
          lapsed: boolean() | nil
        }
  def status_snapshot do
    case status() do
      {gen, deadline, margin, _wall, skew} ->
        now = System.monotonic_time(:millisecond)

        %{
          mode: :heartbeat,
          generation: gen,
          ms_until_deadline: deadline && deadline - now,
          margin_ms: margin,
          skew_ms: skew,
          lapsed: is_nil(deadline) or now + margin >= deadline
        }

      :down ->
        %{
          mode: :legacy,
          generation: nil,
          ms_until_deadline: nil,
          margin_ms: margin_ms(),
          skew_ms: 0,
          lapsed: nil
        }
    end
  end

  defp status do
    case :ets.lookup(@status_table, :status) do
      [{:status, gen, deadline, margin, wall, skew}] -> {gen, deadline, margin, wall, skew}
      [] -> :down
    end
  rescue
    ArgumentError -> :down
  end

  # Publish the fence-relevant slice of `state` to the status table. Public (and
  # the table is public) so tests that drive lapse/expiry via :sys.replace_state
  # can keep the published view in sync with the state they forged.
  @doc false
  def publish_status(state) do
    # Survives this process (the ETS table does not): the last deadline a renewal confirmed, so a
    # reader that finds the heartbeat DOWN can still tell "lease provably still ours" from "lease
    # may be stealable and nothing is renewing it" (expert review 2026-10-12 #23). Never cleared by
    # a nil publish (a restart's initial row), only by a clean stop.
    if is_integer(state.mono_deadline_ms),
      do: :atomics.put(deadline_ref(), 1, state.mono_deadline_ms)

    :ets.insert(
      @status_table,
      {:status, state.generation, state.mono_deadline_ms, state.margin_ms,
       Map.get(state, :wall_deadline_ms), Map.get(state, :skew_ms, 0)}
    )

    state
  rescue
    ArgumentError -> state
  end

  @impl true
  def init(opts) do
    # Trap exits so a supervisor :shutdown runs terminate/2 (which clears the
    # heartbeat for a fast planned failover).
    Process.flag(:trap_exit, true)

    ttl =
      Keyword.get(
        opts,
        :ttl_ms,
        Storage.lease_ttl_ms()
      )

    owner = Keyword.get(opts, :owner, owner())

    # Same-machine restart fast path (expert review #6): our previous incarnation's
    # heartbeat object would otherwise stay fresh for up to a TTL, holding this
    # node's own old locks {:held} against us. But sharing the nonce file is NOT
    # proof the predecessor is dead (expert review round-2 #16: a persisted /
    # remounted :shard_data_dir is shared with a live node), so a stale-by-margin
    # heartbeat is cleared now, while a still-fresh one is only RE-CHECKED after one
    # renew interval (see {:clear_previous_incarnation, ...} below): frozen expiry ⇒
    # dead predecessor ⇒ clear; advancing expiry ⇒ live renewer ⇒ refuse.
    rechecks =
      if owner == owner(), do: clear_previous_incarnations(), else: []

    # The lapse generation must survive this process: it is the coordinators' proof
    # that "no lapse happened since acquire ⇒ no steal was possible", and a restart
    # gap is itself a window in which the heartbeat may have lapsed and a steal
    # occurred. Resetting to 0 on restart forged that proof for every coordinator
    # acquired at generation 0 of the previous incarnation. Persist it per owner and
    # treat every re-boot of an already-seen owner as a lapse episode — all
    # pre-restart acquire_gens then mismatch and force one cheap revalidation.
    generation = :persistent_term.get(gen_key(owner), -1) + 1
    persist_generation(owner, generation)

    if generation > 0 do
      Logger.warning(
        "heartbeat restarted for #{owner} (generation #{generation}); coordinators will revalidate"
      )
    end

    state = %{
      owner: owner,
      ttl_ms: ttl,
      # Renew every third of the TTL (a couple of misses don't lapse the lease).
      renew_ms: max(div(ttl, 3), 1),
      # A flush is only safe if the heartbeat won't expire during it: require at
      # least this much validity remaining. In steady state the heartbeat always has
      # > 2*ttl/3 left, so flushes never block; the margin only trips when a renewal
      # has been missed.
      margin_ms: max(div(ttl, 3), 1),
      # Wall clock — what peers read in the stored heartbeat object.
      expires_at_ms: 0,
      # Monotonic — drives the LOCAL validity/lapse decisions (expert review #21):
      # "am I still valid?" and "did I lapse?" are pure elapsed-time questions that
      # need no clock agreement, and a backward wall-clock step (NTP correction, VM
      # live-migration) could otherwise inflate perceived validity past a real lapse —
      # never edge-detecting it, never bumping the generation, and letting flushes
      # skip revalidation against a peer that legitimately stole our shards.
      mono_deadline_ms: nil,
      # Wall-clock twin of `mono_deadline_ms` (`wall + ttl` at the renew start), published for the
      # lock-free readers' suspend trip-wire (expert review 2026-10-15 #16). Trips only.
      wall_deadline_ms: nil,
      # Last measured owner-behind-store skew, clamped >= 0 (0 = unknown); `measured_skew_ms/0`.
      skew_ms: 0,
      # The skew alarm fired for the current episode (`note_protected_skew/4`); cleared when it ends.
      skew_alarmed: false,
      # The mono/wall instants of the last SUCCESSFUL renew start — read only by the suspend
      # trip-wire (`suspend_forces_lapse?/3`), never to compute validity.
      renewed_mono_ms: nil,
      renewed_wall_ms: nil,
      generation: generation,
      lapsed: false,
      timer: nil,
      # The supervisor the off-process work (previous-incarnation recheck, lapse fan-out) is started
      # under. Production never sets it; a test passes a name nobody registered to exercise the
      # "no task supervisor" fallback without unregistering the app-global `Fathom.TaskSupervisor`
      # (cleanliness audit 2026-11-13 #40).
      task_supervisor: Keyword.get(opts, :task_supervisor, Fathom.TaskSupervisor)
    }

    # The lock-free fence-status view (round-2 #26); published on every renew/lapse.
    :ets.new(@status_table, [:set, :public, :named_table, read_concurrency: true])
    publish_status(state)

    # A restart IS a lapse episode (the generation bump above says so), but only `mark_lapse`
    # broadcast, so the proactive revalidation coordinators subscribe to (expert review #34) never
    # fired for the restart-lapse case: they sat on stale acquire_gens until their next flush
    # (unboundedly in idle-only mode) while the restart gap is a real steal window. Broadcast so they
    # revalidate NOW (expert review round-2 #15).
    #
    # AFTER the status table exists (audit 2026-11-28 #13). The name is registered before `init` runs,
    # so `running?/0` is already true, and a recipient that reads the status finds the table missing,
    # reads `:down`, and falls into a `GenServer.call` that this very `init` cannot answer until it
    # and its first renew finish: up to the 5 s call timeout, on every notified coordinator's mailbox.
    # With the nil-deadline row published first, the recipient reads `:not_valid` lock-free.
    if generation > 0, do: broadcast_lapse(generation)

    for {prev_owner, exp} <- rechecks do
      # One full renew interval (+ slack) so a live predecessor renews at least
      # once before the second read.
      Process.send_after(
        self(),
        {:clear_previous_incarnation, prev_owner, exp},
        state.renew_ms + 1_000
      )
    end

    {:ok, state, {:continue, :renew}}
  end

  @impl true
  def handle_continue(:renew, state), do: {:noreply, do_renew(state)}

  @impl true
  def handle_info(:renew, state), do: {:noreply, do_renew(state)}

  # Second read of a previous incarnation's still-fresh heartbeat (expert review #16;
  # scheduled from init). A dead predecessor's heartbeat is frozen at the expiry we
  # captured, so an unchanged value means it is safe to clear (the #6 fast restart, one
  # renew interval late). ANY advance means a live renewer shares this data dir —
  # clearing its heartbeat would declare its every long-held shard stealable while it
  # keeps serving (split-brain), so refuse loudly and leave it.
  @impl true
  def handle_info({:clear_previous_incarnation, prev_owner, prev_exp}, state) do
    # OFF-PROCESS (expert review 2026-09-05 #25). The recheck below does unbounded storage I/O
    # (read_heartbeat + clear_heartbeat at Req defaults), and running it INLINE blocks the node's
    # liveness process — the one that must service :renew on its cadence. A slow/partitioned store
    # here held it past the TTL while :renew waited in the mailbox, expiring the heartbeat:
    # coordinators read :not_valid, flushes stopped, the write fence armed, and peers legitimately
    # stole every shard the node opened at boot — the failover scenario itself. A supervised child
    # (like fan_out_lapse/2) keeps the work off the mailbox, and a crash in it no longer crash-loops
    # the liveness process. The recheck touches no Heartbeat state, so nothing comes back.
    heartbeat = self()

    _ =
      Task.Supervisor.start_child(state.task_supervisor, fn ->
        recheck_previous_incarnation(heartbeat, prev_owner, prev_exp)
      end)

    {:noreply, state}
  end

  @impl true
  def handle_call(:generation, _from, state), do: {:reply, state.generation, state}

  # A recheck reached a verdict on a previous incarnation: its nonce leaves the file. Done HERE, in the
  # one process, because several rechecks of one boot run in separate tasks and a read-modify-write of
  # the file from each would lose an update.
  def handle_call({:nonce_settled, nonce}, _from, state) do
    path = incarnation_file()
    write_nonces(path, read_nonces(path) -- [nonce])
    {:reply, :ok, state}
  end

  def handle_call({:valid_for_write, acquire_gen}, _from, state) do
    now = System.monotonic_time(:millisecond)

    reply =
      cond do
        # Not comfortably valid (no confirmed renewal yet, expired, or about to) —
        # never write without confirmed liveness. Monotonic, so a wall-clock step
        # can't inflate perceived validity (expert review #21).
        is_nil(state.mono_deadline_ms) or now + state.margin_ms >= state.mono_deadline_ms ->
          :not_valid

        wall_expired?(Map.get(state, :wall_deadline_ms), state.margin_ms) ->
          :not_valid

        # A lapse happened since this shard was acquired — re-check ownership first.
        state.generation != acquire_gen ->
          :revalidate

        true ->
          :ok
      end

    {:reply, reply, state}
  end

  @impl true
  def terminate(reason, state) when reason in [:normal, :shutdown] do
    # Clean shutdown: drop our heartbeat so this node's shards are immediately
    # stealable (fast planned-failover) rather than waiting out the TTL.
    Storage.clear_heartbeat(state.owner)
    :atomics.put(deadline_ref(), 1, @stopped)
    :ok
  end

  def terminate({:shutdown, _}, state) do
    Storage.clear_heartbeat(state.owner)
    :atomics.put(deadline_ref(), 1, @stopped)
    :ok
  end

  # A crash the supervisor is about to reverse must NOT delete the liveness object:
  # with per-shard locks never renewed in heartbeat mode, an absent heartbeat makes
  # every long-lived shard on this (perfectly healthy, still-serving) node look dead
  # to owner_live?'s :not_found fallback and instantly stealable during the restart
  # gap. Leave the object in place — the restarted process re-renews it within
  # renew_ms, and until then the stale-but-present object still fences stealers.
  def terminate(_reason, _state), do: :ok

  defp do_renew(state) do
    # Captured BEFORE the storage PUT: the local deadline must not outlive the stored
    # object's expiry, and the PUT takes time — measuring after it would skew the
    # deadline later (the unsafe direction).
    now = System.monotonic_time(:millisecond)
    wall = System.system_time(:millisecond)

    # Edge-detect a lapse: we had a valid heartbeat and it expired before we renewed.
    # Monotonic elapsed time, immune to wall-clock steps (expert review #21).
    #
    # PLUS a wall-clock TRIP-WIRE (expert review 2026-10-10 #17). CLOCK_MONOTONIC does not advance
    # while the host is suspended (VM pause, live migration, laptop sleep), but peers judge our
    # stored heartbeat against WALL time. After a suspend longer than the TTL the monotonic
    # deadline still reads "valid", so no lapse was detected and coordinators kept acking until a
    # flush 412 quarantined them. If wall elapsed since the last good renewal says we are inside
    # the unsafe margin while the monotonic clock lost the difference, lapse now. The wall clock
    # can ONLY trip `mark_lapse` here — it never sets or extends `mono_deadline_ms`, so a wall step
    # cannot inflate validity (the #21 hazard stays closed; a backward step yields a negative
    # elapsed and trips nothing).
    #
    # KNOWN, ACCEPTED (fix-review R1-4): a FORWARD wall step of >= ~margin (NTP jump, VM clock
    # resync) is indistinguishable from a suspend here and trips a node-wide lapse. The cost is a
    # revalidate herd (every coordinator re-checks its fence once), not an outage.
    state =
      if not state.lapsed and not is_nil(state.mono_deadline_ms) and
           (now > state.mono_deadline_ms or suspend_forces_lapse?(state, now, wall)),
         do: mark_lapse(state),
         else: state

    state =
      case renew_within_cycle(state, now) do
        {:ok, %{expires_at_ms: exp}, store_now} ->
          :telemetry.execute(
            [:fathom, :shard, :heartbeat, :renewed],
            # renew_ms: how long the renewal PUT took (expert review 2026-10-15 #9) - the lead
            # indicator before the deadline margin is eaten.
            %{count: 1, renew_ms: System.monotonic_time(:millisecond) - now},
            %{owner: state.owner}
          )

          renewed = %{state | expires_at_ms: exp, renewed_mono_ms: now, renewed_wall_ms: wall}
          skew = skew_ms(store_now)
          renewed = %{renewed | skew_ms: clamp_skew(skew)}

          # OWNER-CLOCK SKEW (expert review 2026-09-05 #16). #13 fixed the READER (a stealer compares
          # exp against the store's Date); this is the OWNER, which stamped exp from its own wall
          # clock. If that clock LAGS the store past the bound, a peer reading exp against the store's
          # Date sees the lease stealable while our own monotonic deadline still says :ok — so
          # self-lapse here, arming the write fence + revalidation BEFORE a peer is entitled to steal.
          # mark_lapse ONLY on the transition, so a persistent skew does not churn the generation
          # every cycle; while it persists we hold the deadline in the past without recovering.
          #
          # EXCEPT WHEN THE STEAL WATCH PROTECTS US (audit 2026-11-22 #3). Since Jepsen 2026-10-24
          # finding 3 the store-clock rule above is an AND, never a replacement: a peer also has to
          # have seen our heartbeat unchanged for a whole watch window on ITS monotonic clock, and a
          # renewing owner rewrites `exp` every cycle. With the watch at (at least) `ttl + steal_margin`
          # a renewing owner cannot be stolen from however far its clock lags, so the self-lapse
          # protected nothing and cost the node every write for as long as the lag lasted, with no
          # failover. It alarms instead (`note_protected_skew/4`: same phrase, because the rig's
          # run.sh/chaos.sh grep it to invalidate a clock-stepped run) and keeps the skew published
          # for the write breaker. OPT-IN (`:skew_defer_to_steal_watch`, default off), because the
          # safety rests on every STEALER running the watch at that width while this node can only
          # read its OWN setting: a fleet that is not uniform (a node with the watch off, a rolling
          # config change) would leave a lagging owner writing while a peer may steal. With the
          # setting off, or this node's watch shorter, the self-lapse is exactly as before.
          skew_forced? =
            skew_forces_lapse?(skew, state.ttl_ms, state.renew_ms, Storage.steal_margin_ms())

          watch_protects? = skew_deferred_to_steal_watch?(state.ttl_ms)

          if skew_forced? and not watch_protects? do
            lapsed = %{renewed | mono_deadline_ms: now - 1, wall_deadline_ms: wall - 1}

            if state.lapsed do
              lapsed
            else
              Logger.error(
                "heartbeat owner clock lags the store for #{state.owner} by ~#{skew}ms " <>
                  "(> ttl - renew - steal_margin); self-lapsing to arm the write fence before a " <>
                  "peer treats the lease as stealable (expert review 2026-09-05 #16)"
              )

              # Once per episode (this branch runs only on the lapse transition).
              :telemetry.execute(
                [:fathom, :shard, :heartbeat, :skew_lapse],
                %{count: 1, skew_ms: skew},
                %{owner: state.owner}
              )

              mark_lapse(lapsed)
            end
          else
            # Recovered — fresh expiry, lapse episode over.
            #
            # BUMP THE GENERATION WHEN AN EPISODE ENDS (expert review 2026-10-15 #8). A coordinator
            # opened while `lapsed` was true, or before the first-ever renewal, sampled the
            # CURRENT generation: nothing separates it from "no lapse since acquire", so once this
            # recovery published a valid deadline `valid_for_write?/1` said :ok even though a peer
            # may have stolen the shard during the episode (it only needs the heartbeat stale for
            # ttl + steal_margin). Coordinators opened BEFORE the lapse were safe — mark_lapse's bump
            # makes them :revalidate. Bumping at the END extends that to everyone opened during the
            # episode, through the existing revalidate herd (one cheap check_lease each).
            recovered = %{
              note_protected_skew(renewed, state, skew, skew_forced?)
              | mono_deadline_ms: now + state.ttl_ms,
                wall_deadline_ms: wall + state.ttl_ms,
                lapsed: false
            }

            if state.lapsed or is_nil(state.mono_deadline_ms),
              do: end_episode(recovered),
              else: recovered
          end

        {:error, reason} ->
          Logger.warning("heartbeat renew failed for #{state.owner}: #{inspect(reason)}")

          :telemetry.execute(
            [:fathom, :shard, :heartbeat, :renew_failed],
            %{count: 1},
            %{owner: state.owner, reason: inspect(reason, limit: 5, printable_limit: 80)}
          )

          state
      end

    publish_status(state)
    schedule_renew(state, now)
  end

  @doc """
  Whether a skew past the self-lapse bound is left to the steal watch instead (audit 2026-11-22 #3).
  True only when the operator opted in (`:skew_defer_to_steal_watch`) AND this node's own watch is at
  least `ttl + steal_margin` wide; `Fathom.BootChecks.check_skew_defer_to_steal_watch!/0` refuses a
  boot with the first and not the second. Public for the boot check and the tests.
  """
  @spec skew_deferred_to_steal_watch?(pos_integer()) :: boolean()
  def skew_deferred_to_steal_watch?(ttl_ms) do
    Application.get_env(:fathom, :skew_defer_to_steal_watch, false) == true and
      Storage.steal_watch_window_ms() >= ttl_ms + Storage.steal_margin_ms()
  end

  # The skew bound is crossed but the steal watch protects the lease (see the comment in `do_renew/1`):
  # say so, ONCE per episode, and keep the writes. `skew_alarmed` is cleared when the skew drops back.
  # Keeps the phrase `clock lags the store` that the rig's scripts grep for.
  defp note_protected_skew(renewed, _state, _skew, false), do: %{renewed | skew_alarmed: false}
  defp note_protected_skew(%{skew_alarmed: true} = renewed, _state, _skew, true), do: renewed

  defp note_protected_skew(renewed, state, skew, true) do
    Logger.error(
      "heartbeat owner clock lags the store for #{state.owner} by ~#{skew}ms " <>
        "(> ttl - renew - steal_margin); the steal watch is on at >= ttl + steal_margin so a " <>
        "renewing owner cannot be stolen from, writes continue (audit 2026-11-22 #3). Fix the clock."
    )

    :telemetry.execute(
      [:fathom, :shard, :heartbeat, :skew_alarm],
      %{count: 1, skew_ms: skew},
      %{owner: state.owner}
    )

    %{renewed | skew_alarmed: true}
  end

  defp suspend_forces_lapse?(%{renewed_mono_ms: m, renewed_wall_ms: w} = state, now, wall)
       when is_integer(m) and is_integer(w),
       do: suspend_gap?(wall - w, now - m, state.ttl_ms, state.margin_ms)

  defp suspend_forces_lapse?(_state, _now, _wall), do: false

  @doc """
  Whether wall-clock time since the last good renewal shows a host suspend the monotonic clock
  missed (expert review 2026-10-10 #17).

  Pure, and public for the boundary test. True when the wall clock says we are inside the unsafe
  margin (`wall_elapsed >= ttl - margin`) AND the wall clock ran at least `margin` ahead of the
  monotonic one. The second condition keeps ordinary slow/failed renewals (wall and mono advance
  together — the monotonic deadline already handles those, later) on their existing path, and
  ignores a small NTP step. A negative `wall_elapsed` (backward step) is never true.
  """
  @spec suspend_gap?(integer(), integer(), pos_integer(), pos_integer()) :: boolean()
  def suspend_gap?(wall_elapsed_ms, mono_elapsed_ms, ttl_ms, margin_ms) do
    wall_elapsed_ms >= ttl_ms - margin_ms and wall_elapsed_ms - mono_elapsed_ms >= margin_ms
  end

  # Owner-behind-store skew in ms, or nil when the store did not state a clock (S3 Date absent).
  # `now_ms/0` is this node's WALL clock — NOT the monotonic `now` do_renew uses for the deadline;
  # the two are different clocks and must not be diffed.
  defp skew_ms(nil), do: nil
  defp skew_ms(store_now) when is_integer(store_now), do: store_now - Storage.now_ms()

  defp clamp_skew(skew) when is_integer(skew), do: max(skew, 0)
  defp clamp_skew(_), do: 0

  @doc """
  Whether an owner-behind-store clock skew is large enough to self-lapse (expert review #16).

  Pure, and public for the boundary test. The owner renews every `renew_ms`, so at worst its stamped
  `expires_at` is `renew_ms` old; a peer comparing it against the store's Date can steal once
  `skew > ttl - renew_ms + steal_margin` (the worst case, just before a renew). Tripping at
  `skew >= ttl - renew_ms - steal_margin` lapses with `2 * steal_margin` of headroom before that.
  Only the owner-BEHIND direction (`skew > 0`) risks a steal; a degenerate config whose bound is
  non-positive never trips, and an unknown (`nil`) skew never trips.
  """
  @spec skew_forces_lapse?(integer() | nil, pos_integer(), pos_integer(), non_neg_integer()) ::
          boolean()
  def skew_forces_lapse?(skew_ms, ttl_ms, renew_ms, steal_margin_ms) do
    bound = ttl_ms - renew_ms - steal_margin_ms
    is_integer(skew_ms) and bound > 0 and skew_ms >= bound
  end

  # RETRY INSIDE THE CYCLE, not across cycles (expert review 2026-08-26 #14).
  #
  # `Storage.renew_heartbeat/2` is a PUT, and Req's default `retry: :safe_transient` covers only
  # GET/HEAD — so a transient 5xx or socket error used to lose a whole renewal cycle with no retry
  # at all. Two lost cycles put `valid_for_write?/1` at `:not_valid`, which stops every durability
  # flush on the node, starts the write-fence clock, and at `margin + steal_margin` 503s this
  # node's writes fleet-wide; past `ttl + steal_margin` peers may steal its whole keyspace slice
  # while it is healthy and serving. The trigger for all of that is ordinary pool contention.
  #
  # Each attempt is budgeted at `renew_ms / 3` (see the `:budget_ms` option), so the cycle affords
  # about three, and the WHOLE loop is bounded by `renew_ms` — where a single unbudgeted attempt
  # could previously run ~23 s past it.
  #
  # Blocking this GenServer for up to a cycle is deliberate and is not a stall: every reader
  # (`valid_for_write?/1`, `generation/0`, `margin_ms/0`) goes through the lock-free `status`
  # ETS table, never through this process.
  defp renew_within_cycle(state, started) do
    budget = max(div(state.renew_ms, 3), 1)
    attempt_renew(state, started + state.renew_ms, budget, @renew_attempts)
  end

  defp attempt_renew(state, _deadline, budget, 1) do
    safe_renew(state, budget)
  end

  defp attempt_renew(state, deadline, budget, attempts_left) do
    case safe_renew(state, budget) do
      # 3-tuple: {:ok, heartbeat, store_now} (expert review 2026-09-05 #16 — the store clock rides
      # along for owner-skew detection in do_renew/1).
      {:ok, _, _} = ok ->
        ok

      {:error, _} = error ->
        # A connection-refused fails in microseconds, so without this the loop would spin the
        # remaining budget. Only retry if a whole further attempt fits before the cycle ends.
        remaining = deadline - System.monotonic_time(:millisecond)

        if remaining >= budget + @renew_retry_pause_ms do
          Process.sleep(@renew_retry_pause_ms)
          attempt_renew(state, deadline, budget, attempts_left - 1)
        else
          error
        end
    end
  end

  # A STORE CALL THAT RAISES IS A FAILED ATTEMPT, NOT A CRASH (expert review 2026-12-01 #8). The
  # loop above was built to survive a full connection pool (2026-08-26 #14): each attempt is
  # budgeted by `pool_timeout`, and an `{:error, _}` is retried within the cycle. But when Finch runs
  # out of connections it RAISES (`RuntimeError: Finch was unable to provide a connection within the
  # timeout`), Req does not catch it, and nothing between here and `S3.renew_heartbeat` did, so the
  # Heartbeat process died. Probed: the restarted process published a nil deadline (every coordinator
  # and Session read `:not_valid`: flushes stopped, commit acks refused node-wide), each restart bumped
  # the lapse generation so every open shard sent a revalidation PUT into the SAME full pool, and
  # `handle_continue(:renew)` hit it again: a crash loop for as long as the saturation lasted, while the
  # stored heartbeat was still valid for most of its TTL. A raise, throw or exit now returns the error
  # tuple the loop already handles, so the in-cycle retry and the deadline logic apply unchanged.
  defp safe_renew(state, budget) do
    Storage.renew_heartbeat(state.owner, state.ttl_ms, budget_ms: budget)
  rescue
    e -> {:error, {:renew_raised, Exception.message(e)}}
  catch
    :exit, reason -> {:error, {:renew_exited, reason}}
    kind, reason -> {:error, {:renew_thrown, kind, reason}}
  end

  # The persisted-generation key for `owner` (see init/1 — restart continuity).
  defp gen_key(owner), do: {__MODULE__, :generation, owner}

  # The per-owner term (what `init/1` reads back to continue the sequence) AND the node-global atomic
  # that `persisted_generation/0` reads without knowing the owner string.
  defp persist_generation(owner, gen) do
    :persistent_term.put(gen_key(owner), gen)
    :atomics.put(deadline_ref(), 2, gen)
  end

  # See init/1. The nonce file lives next to the shard files (node-local disk).
  #
  # THE FILE IS THE SET OF INCARNATIONS NOT YET JUDGED, current one last (2026-12-04 review, the second
  # half of #8). It used to hold ONE nonce and the current one replaced it, so whichever incarnation was
  # dropped from the file was never judged again: a raise in the recheck, or a BEAM that died before the
  # recheck fired, lost either the predecessor (its fresh heartbeat kept holding this node's old locks
  # `{:held, old}` for TTL + margin) or the incarnation that took locks since (the next boot judged the
  # older nonce and never it). Now boot appends the current nonce and keeps every predecessor that has
  # no verdict yet; a nonce leaves the file only when its heartbeat is proven dead or gone
  # (`{:nonce_settled, _}`, from the recheck), so a raise or a crash leaves it for the next boot to
  # judge. A heartbeat we could not read, or a LIVE one (a node sharing the data dir), is not a verdict
  # and stays too; the file is capped so such a nonce cannot grow it for ever.
  #
  # Returns the `{prev_owner, expires_at_ms}` pairs whose heartbeat is still fresh and needs the second
  # read (#16).
  @max_unjudged 8

  defp clear_previous_incarnations do
    path = incarnation_file()
    current = incarnation()
    prevs = read_nonces(path) -- [current]

    verdicts = for nonce <- prevs, do: {nonce, judge_previous_safely(owner_for(nonce))}

    keep =
      for {nonce, verdict} <- verdicts, verdict != :settled, do: nonce

    kept = Enum.take(keep, -@max_unjudged)

    if length(keep) > length(kept) do
      Logger.warning(
        "previous-incarnation file: dropping #{length(keep) - length(kept)} unjudged nonce(s) " <>
          "past the cap of #{@max_unjudged} (a boot loop, or a node sharing this data dir): " <>
          "#{inspect(keep -- kept)}"
      )
    end

    write_nonces(path, kept ++ [current])

    for {_nonce, {:recheck, prev_owner, exp}} <- verdicts, do: {prev_owner, exp}
  rescue
    e ->
      Logger.warning("previous-incarnation heartbeat clear failed: #{Exception.message(e)}")
      []
  end

  # A store call that raises or exits is "could not verify": the nonce stays for the next boot, and the
  # others in the file are still judged.
  defp judge_previous_safely(prev_owner) do
    judge_previous(prev_owner)
  rescue
    e ->
      Logger.warning(
        "could not verify previous incarnation #{prev_owner} (#{Exception.message(e)}); leaving it"
      )

      :unreadable
  catch
    :exit, reason ->
      Logger.warning(
        "could not verify previous incarnation #{prev_owner} (#{inspect(reason)}); leaving it"
      )

      :unreadable
  end

  defp read_nonces(path) do
    case File.read(path) do
      {:ok, body} ->
        body
        |> String.split("\n", trim: true)
        |> Enum.map(&String.trim/1)
        |> Enum.reject(&(&1 == ""))

      _ ->
        []
    end
  end

  # Never raises: it also runs from the Heartbeat's own call handler. A failed write only means the next
  # boot judges what the file still names. Temp + rename (`Storage.atomic_write/2`): two incarnations can
  # touch this file during a termination grace, and a crash mid-write must not leave it empty or torn
  # (an empty file reads as "no predecessors", which is the loss this file exists to prevent).
  defp write_nonces(path, nonces) do
    _ = File.mkdir_p(Path.dirname(path))

    case Storage.atomic_write(path, Enum.join(nonces, "\n")) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning("previous-incarnation file write failed: #{inspect(reason)}")
    end

    :ok
  rescue
    e ->
      Logger.warning("previous-incarnation file write failed: #{Exception.message(e)}")
      :ok
  end

  # The scheduled second read of a previous incarnation's still-fresh heartbeat (expert review #16),
  # run OFF-PROCESS by the {:clear_previous_incarnation, …} handler (expert review 2026-09-05 #25 —
  # see there). A dead predecessor's heartbeat is frozen at the expiry we captured, so an unchanged
  # value means it is safe to clear (the #6 fast restart, one renew interval late). ANY advance
  # means a live renewer shares this data dir — clearing its heartbeat would declare its long-held
  # shards stealable while it keeps serving (split-brain), so refuse loudly and leave it. Rescued so
  # a storage exception logs and returns rather than crashing (harmless in a supervised child, but
  # it keeps the crash report out of the logs).
  defp recheck_previous_incarnation(heartbeat, prev_owner, prev_exp) do
    result =
      case Storage.read_heartbeat(prev_owner) do
        {:ok, %{expires_at_ms: ^prev_exp}} ->
          _ = Storage.clear_heartbeat(prev_owner)
          # Frozen expiry = no renewer = proven dead; see judge_previous (round-2 #34).
          Storage.mark_incarnation_dead(prev_owner)
          :cleared

        {:ok, _advanced} ->
          Logger.error(
            "refusing to clear previous incarnation #{prev_owner}: its heartbeat is being " <>
              "RENEWED, so a live node shares this data dir (persisted/remounted volume?). " <>
              "Clearing it would open a split-brain steal window (expert review #16)."
          )

          :live

        # Gone (cleanly shut down meanwhile): nothing left to judge.
        :not_found ->
          :absent

        # Unreadable: fail closed, and no verdict (the nonce stays for the next boot).
        _ ->
          :unreadable
      end

    # A verdict (the heartbeat is dead or gone) takes the nonce out of the file; `:live` and
    # `:unreadable` do not, and a raise above never reaches here, so either leaves it for the next boot.
    # Settled BEFORE the completion event so an observer of the event sees the file as it will stay.
    if result in [:cleared, :absent], do: settle_nonce(heartbeat, prev_owner)

    # Observable completion of the OFF-PROCESS recheck (expert review 2026-09-05 #25): nothing
    # awaits the task otherwise, so this is how a test — or an operator — sees the outcome land.
    :telemetry.execute(
      [:fathom, :shard, :heartbeat, :prev_incarnation_recheck],
      %{count: 1},
      %{owner: prev_owner, result: result}
    )
  rescue
    e ->
      Logger.warning(
        "previous-incarnation recheck for #{prev_owner} failed: #{Exception.message(e)}"
      )

      :ok
  catch
    kind, reason ->
      Logger.warning(
        "previous-incarnation recheck for #{prev_owner} exited: #{inspect({kind, reason})}"
      )

      :ok
  end

  defp settle_nonce(heartbeat, prev_owner) do
    case String.split(prev_owner, "#") do
      [_ | [_ | _] = rest] -> GenServer.call(heartbeat, {:nonce_settled, List.last(rest)}, 5_000)
      _ -> :ok
    end
  end

  # Expert review round-2 #16: "shares the .incarnation file" is NOT proof the
  # predecessor is dead. A persisted :shard_data_dir (hostPath / PV / NFS — which the
  # warm-restart design actively encourages) is shared with a predecessor still in
  # its termination grace, or with a live node on another machine after a PV remount.
  # Unconditionally deleting a LIVE node's heartbeat declares its every long-held
  # shard instantly stealable (locks are never renewed in heartbeat mode, so their
  # frozen TTLs are long expired) while the victim keeps serving — fleet-wide
  # split-brain. So: stale-by-margin ⇒ dead for sure, clear now (the #6 fast path);
  # still fresh ⇒ can't tell "crashed seconds ago" from "alive", re-check after one
  # renew interval (a live renewer will have advanced the expiry; a dead one is
  # frozen); unreadable ⇒ leave it (fail closed — a TTL wait is the recoverable
  # direction, a spurious steal is not).
  defp judge_previous(prev_owner) do
    now = System.system_time(:millisecond)
    margin = Storage.steal_margin_ms()

    case Storage.read_heartbeat(prev_owner) do
      :not_found ->
        :settled

      {:ok, %{expires_at_ms: exp}} when now > exp + margin ->
        _ = Storage.clear_heartbeat(prev_owner)
        # Proven dead (round-2 #16) ⇒ its recently-renewed LOCKS are also dead —
        # skip the lock-TTL fallback that would otherwise block this node ~TTL+margin
        # per recently-held shard (round-2 #34).
        Storage.mark_incarnation_dead(prev_owner)
        :settled

      {:ok, %{expires_at_ms: exp}} ->
        {:recheck, prev_owner, exp}

      {:error, reason} ->
        Logger.warning(
          "could not verify previous incarnation #{prev_owner} before clearing " <>
            "(#{inspect(reason)}); leaving its heartbeat (fail closed)"
        )

        :unreadable
    end
  end

  defp incarnation_file do
    Path.join(Path.dirname(Fathom.Shard.db_path("x")), ".incarnation")
  end

  # The generation bump that closes an episode (see do_renew/1 #8). Unlike mark_lapse/1 it does not
  # set `lapsed` (the caller has just cleared it) — it only separates "acquired during the episode"
  # from "acquired after it", and tells subscribed coordinators to revalidate now.
  defp end_episode(state) do
    gen = state.generation + 1
    persist_generation(state.owner, gen)
    fan_out_lapse(state, gen)
    %{state | generation: gen}
  end

  defp mark_lapse(state) do
    gen = state.generation + 1
    persist_generation(state.owner, gen)

    Logger.warning(
      "heartbeat lapsed for #{state.owner} (generation #{gen}); coordinators will revalidate"
    )

    :telemetry.execute([:fathom, :shard, :heartbeat, :lapsed], %{generation: gen}, %{
      owner: state.owner
    })

    # THE FAN-OUT GOES OFF-PROCESS; the bump and the publish stay inline (expert review 2026-08-26
    # #18).
    #
    # `Phoenix.PubSub.broadcast/3` runs `Registry.dispatch/3`, which for a `:duplicate` registry
    # dispatches IN THE CALLING PROCESS — an `:ets.lookup` per partition copying one entry per
    # subscribed coordinator into this heap, then one `send` each. Every open coordinator on the
    # node subscribes to this single topic.
    #
    # MEASURED against a synthetic 30 000-subscriber topic, which is what the finding asks for
    # ("if it is microseconds, the dispatch is not the cost"): p50 **35 ms**, range 32-41 ms over
    # ten samples. Not microseconds. The one component whose entire purpose is to be O(1) per node
    # was doing 35 ms of O(open-shards) work inside its own critical path, at the one moment it is
    # already behind — and every millisecond here extends the lapse, which is what triggers #13's
    # revalidation fan-out.
    #
    # WHAT MUST NOT MOVE, and does not: the generation bump, the `:persistent_term.put` above, and
    # `publish_status/1` below. Those are what the lock-free fence readers consult, so the lapse is
    # visible to `valid_for_write?/1` before this function returns, exactly as before.
    #
    # A LATE BROADCAST IS STILL CORRECT. The message carries `gen`, and a coordinator compares it
    # against its OWN `acquire_gen`, not against the heartbeat's current generation — so a
    # broadcast landing after the next successful renewal still routes that coordinator to
    # revalidate. The episode is identified by the number, not by the timing.
    fan_out_lapse(state, gen)
    publish_status(%{state | generation: gen, lapsed: true})
  end

  # Best-effort in both directions: if the task supervisor is unavailable (the scale/bench harness
  # runs without the full tree), fall back to broadcasting inline rather than skipping the
  # notification — a slow heartbeat is better than a silent lapse.
  defp fan_out_lapse(%{task_supervisor: sup}, gen) do
    case Task.Supervisor.start_child(sup, fn -> dispatch_lapse(gen, false) end) do
      {:ok, _pid} -> :ok
      _ -> dispatch_lapse(gen, true)
    end
  rescue
    _ -> dispatch_lapse(gen, true)
  catch
    :exit, _ -> dispatch_lapse(gen, true)
  end

  # Emitted where the fan-out ACTUALLY happens, carrying whether it ran inline.
  #
  # This path had no observable at all, which is the same complaint expert review 2026-08-26 #40
  # makes about the subscribe side: `broadcast_lapse/1` swallows every failure, so a lapse that
  # notified nobody looked exactly like one that notified everybody. `inline: true` sustained in
  # production means the task supervisor is unavailable and the heartbeat is paying the dispatch —
  # measured at p50 35 ms against 30 000 subscribers — inside its own critical path.
  defp dispatch_lapse(gen, inline?) do
    broadcast_lapse(gen)

    :telemetry.execute(
      [:fathom, :shard, :heartbeat, :lapse_broadcast],
      %{count: 1},
      %{generation: gen, inline: inline?}
    )

    :ok
  end

  # Best-effort: the lapse broadcast is observability/proactive-revalidation only, so
  # a missing PubSub (e.g. the scale/bench harness runs without it) must not crash
  # the heartbeat.
  #
  # LOCAL ONLY (expert review 2026-11-07 #80). `Phoenix.PubSub.broadcast/3` also reaches every node
  # joined by distributed Erlang. There is no BEAM cluster by design (coordination is via S3), but the
  # phx.new `DNSCluster` child and its `DNS_CLUSTER_QUERY` knob were still wired when this was found,
  # and have since been removed (cleanliness audit 2026-11-13 #7); every PubSub broadcast in lib/ is
  # now `local_broadcast`, so a node that is ever clustered by hand does not fan out. A coordinator compares the message's generation with its OWN node's `acquire_gen`,
  # and another node's generation almost always differs, so one node's store trouble armed a jittered
  # `:revalidate_lapse` — a `check_lease` GET — on EVERY coordinator of EVERY node: O(open shards
  # fleet-wide) GETs aimed at the store that is already struggling. The generation is node-local
  # state and the subscribers are this node's coordinators; `local_broadcast/4` is identical for
  # them. (The admin collectors' topics are local too, for the same reason.)
  defp broadcast_lapse(gen) do
    Phoenix.PubSub.local_broadcast(Fathom.PubSub, @topic, {:heartbeat_lapsed, gen})
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  # FIXED RATE, measured from the start of the cycle (expert review 2026-08-26 #14). This used to
  # arm the next tick `renew_ms` after the previous attempt RETURNED, so the renewal cadence
  # degraded in proportion to store latency — precisely backwards for a liveness signal, which
  # needs to try HARDER as the store gets slower, not less often. A cycle that consumed its whole
  # budget now re-fires immediately rather than adding another full interval on top.
  defp schedule_renew(state, started) do
    if state.timer, do: Process.cancel_timer(state.timer)
    elapsed = System.monotonic_time(:millisecond) - started
    %{state | timer: Process.send_after(self(), :renew, renew_delay_ms(state.renew_ms, elapsed))}
  end

  # PURE so the cadence rule can be pinned without a timing test (AGENTS.md: a wall-clock
  # assertion here is the flake shape, and `@doc false` public is how `Shards.report_fork/2` and
  # `Shard.lapse_spread_ms/1` are tested for the same reason).
  # `round/1` is not decoration: the result flows straight into `Process.send_after/3`, which
  # requires a non-negative INTEGER, and `renew_ms` reaches this from an untyped state map — so
  # dialyzer can only see `number()` here and correctly refused the `non_neg_integer()` spec
  # without it. Normalizing at the boundary is the honest fix; widening the spec to admit a float
  # would document a value `send_after` would then reject at runtime.
  @doc false
  @spec renew_delay_ms(pos_integer(), integer()) :: non_neg_integer()
  def renew_delay_ms(renew_ms, elapsed_ms), do: max(round(renew_ms - elapsed_ms), 0)
end
