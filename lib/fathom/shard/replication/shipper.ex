defmodule Fathom.Shard.Replication.Shipper do
  @moduledoc """
  One connection to one follower **node** — the sending end of A2 replication.
  See `docs/a2-quorum-replication.md`.

  A shipper is per-node, not per-shard: every push names its shard and every reply names it back,
  so one socket carries every shard this node replicates to that follower. Per-shard sockets would
  be millions of connections at fathom's stated scale.

  ## Replies are messages, not call returns

  `push/2` does not block. A commit needs a **quorum** across several followers, so the caller has
  to wait on all of them at once and stop at the Q-th — which is impossible if each shipper is a
  blocking `GenServer.call`. Replies arrive as `{:repl_reply, shipper, result}` and
  `Fathom.Shard.Replication.ship_quorum/4` does the counting through
  `Fathom.Shard.Replication.Quorum`.

  This is also what makes a straggler cheap: gate 2 measured 2-of-4 at 1.6 ms against 4-of-4 at
  134 ms when two followers were 60 ms away. That win only exists if the primary can stop waiting,
  which means it must never be structurally blocked on the slowest follower.

  ## Correlating on shard id alone

  A shard has exactly one writer (the lease), so there is never more than one push in flight for it
  and the shard id is a sufficient correlation key. A second push for a shard already awaiting a
  reply is a bug in the caller, and is refused rather than silently replacing the waiter.

  ## Seeding streams; it does not interleave

  A seed is sent as `seed_begin` + N chunks + `seed_end`, which bounds MEMORY on both sides — a
  whole tenant database is never resident. It does **not** bound head-of-line blocking: one socket
  per follower *node* carries every shard, so a large seed still delays other shards' pushes on
  that link for its duration. Interleaving would need per-shard framing and a scheduler on top of
  this socket, and is deliberately not here. Do not read "chunked" as "concurrent".

  ## Disconnection is a rejection, not a crash

  If the socket drops, every in-flight waiter is told `:disconnected` immediately. A follower that
  has gone away must subtract from the quorum **now** — `Quorum` can then report `:impossible` as
  soon as too few remain, instead of every commit sitting on a timeout it could already prove will
  expire.

  ## A link that stops answering is dropped, even when TCP says it is fine

  A push holds its shard's waiter until the follower answers, and while it is held every later push
  for that shard is refused `:already_in_flight`. If the answer never comes and the socket never
  errors, that shard cannot reach this follower again. `TCP_USER_TIMEOUT`
  (`Fathom.Shard.Replication.Keepalive`) covers the direct case, where the kernel itself sees its
  data go unacknowledged. It cannot cover a TCP-terminating hop between the nodes (a proxy, a
  sidecar, the chaos rig's toxiproxy): the hop acknowledges every byte, so the primary's socket is
  healthy while the hop's own socket to a partitioned follower sits in retransmit backoff. Tier 0
  measured that on 2026-11-06 as shards still `:already_in_flight` 21 s after the follower healed.

  So the link is also dropped when, for `:replication_reply_timeout_ms` (default 10 s, `0`
  disables), it has had a push awaiting a reply and has shown no progress at all: no frame
  received, no seed chunk sent. Measuring the LINK, not the oldest push, is what keeps a slow
  follower from being mistaken for a dead one: one that is merely behind still answers other
  shards. Seeds are left out of "awaiting": the follower answers a seed only after installing it,
  and `Session` already bounds that wait itself (30 s).
  """
  use GenServer

  require Logger

  alias Fathom.Shard.Replication.Budget
  alias Fathom.Shard.Replication.Priority
  alias Fathom.Shard.Replication.Protocol
  alias Fathom.Shard.Replication.Shipper.Writer

  @connect_timeout 5_000

  # Well above the socket's `send_timeout` (5 s): a chunk's send either returns or fails the link,
  # and either way the writer's `{:sent, …}` or `drop/2` answers first (expert review
  # 2026-10-20-2027 #14). This is now also the only bound on a writer wedged past `send_timeout`
  # for a seed: the shipper no longer waits on the send itself, so it is not wedged with it.
  @seed_chunk_call_ms 60_000
  @reconnect_backoff_ms 500
  # How long the very first connect may hold the process before going asynchronous (see
  # `handle_continue/2`).
  @initial_connect_wait_ms 250

  # `chunk_calls`: seed-chunk calls handed to the writer and not yet answered (#14,
  # `handle_call({:seed_chunk, …})`), so `drop/2` can answer any the dead writer never will.
  defstruct [
    :host,
    :port,
    :sock,
    :writer,
    :writer_budget,
    :id,
    :name,
    :connecting,
    # Reply watchdog (see the moduledoc): the last moment the link made progress, and the armed
    # check's reference, so a stale timer from an earlier link is ignored.
    :progress_at,
    :reply_check,
    waiters: %{},
    # Shards whose waiter is a seed, not a push. Excluded from the watchdog.
    seeds: MapSet.new(),
    # `shard_id => {seeder_pid, monitor_ref}`: the process that owns a seed's waiter, watched so a
    # seeder that dies mid-stream does not strand it (expert review 2026-12-01 #10).
    seed_monitors: %{},
    # Shards whose seeder has already had its `seed_end` forwarded: the follower's ONE answer to it is
    # coming, so a seeder that dies after this point must not also trigger a `seed_abort` (a second
    # answer; 2026-12-04 review #7).
    seed_ended: MapSet.new(),
    chunk_calls: MapSet.new()
  ]

  # ------------------------------------------------------------------------------------------
  # api
  # ------------------------------------------------------------------------------------------

  # `fullsweep_after: 0`, for the same reason `Fathom.Shard` carries it (expert review 2026-07-24
  # #9) and with more force: this process handles WAL-frame PAYLOADS, and a binary over 64 bytes
  # lives off-heap, refcounted, freed only when the referencing process garbage-collects. A shipper's
  # own live set is tiny — a socket and a waiters map — so ERTS's default `fullsweep_after: 65535`
  # means it essentially never full-sweeps, and every frame it has ever forwarded stays reachable.
  #
  # MEASURED ON THE RIG, 2026-08-14, and this is why the option is here rather than a tidy-up: a
  # `tpc-fleet` sweep with replication on OOM-KILLED a node (fathom2, exit 137, `OOMKilled=true`)
  # about two minutes in, on a 94 GiB VM with no per-container limit. The survivors were carrying
  # 7–18 GiB each, of which `:erlang.memory()[:binary]` was 17,859 MB out of 18,034 MB on the worst
  # — against 71 MB of total PROCESS memory. Nothing was leaked: a full GC took that node from
  # 17,867 MB to 14 MB, and garbage-collecting ONLY the five shipper processes on another node
  # freed 8,105 MB → 3,995 MB. So the binaries were always releasable and simply never collected,
  # which is precisely what this flag fixes.
  #
  # No `max_heap_size`, deliberately, matching `Fathom.Shard`: killing a shipper at a heap limit
  # would fail every in-flight quorum wait on that peer rather than shed load.
  def start_link(opts) do
    GenServer.start_link(
      __MODULE__,
      opts,
      Keyword.take(opts, [:name]) ++ [spawn_opt: [fullsweep_after: 0]]
    )
  end

  @doc """
  Send a frame delta. The reply arrives as a message to the calling process:

      {:repl_reply, shipper_pid, {:ack, shard_id, next_offset}}
      {:repl_reply, shipper_pid, {:reject, shard_id, reason, expected_offset}}

  ## The node's byte budget is claimed HERE, in the caller

  `Fathom.Shard.Replication.Budget` is consulted before the payload is handed to a mailbox, and a
  refusal answers on the same reply channel without enqueueing anything. That placement IS the fix:
  `overloaded?/1` below checks a cap on DEQUEUE, which a burst outruns (one run reached a queue of
  12,828 against a cap of 8,192), and no dequeue-time check can bound a mailbox a cast can fill
  faster than the process drains it. The reservation is returned to the shipper in the cast so it
  can release exactly what was claimed.
  """
  @spec push(GenServer.server(), Protocol.Push.t()) :: :ok
  def push(shipper, %Protocol.Push{} = p) do
    # Charge what the writer will actually RETAIN: the compressed body when there is one (the
    # ordinal frame carries `zpayload` and not `payload`), else the raw payload. `payload` is one
    # refc binary shared across a round's followers, so charging it per follower overcounted by up
    # to N x the compression ratio and tripped `:overloaded` early (expert review 2026-10-17 #19).
    case Budget.reserve(shipper, byte_size(p.zpayload || p.payload)) do
      {:ok, reserved} ->
        GenServer.cast(shipper, {:push, p, self(), reserved})

      :rejected ->
        # Same answer, and for the same reason, as the `overloaded?` branch: a follower that cannot
        # take the work must subtract from the quorum NOW rather than absorb it. Reported as
        # `:overloaded` so the two paths are indistinguishable to `Quorum` and to the operator.
        count_reject(:overloaded)
        send(self(), {:repl_reply, shipper, {:reject, p.shard_id, :overloaded, 0}})
        :ok
    end
  end

  @doc """
  Open a streamed base copy. Registers the waiter for the WHOLE seed, not for this frame.

  A seed is many frames and exactly one reply, so the waiter is claimed here and released by the
  follower's answer to `seed_end/1` (or by a disconnect). Holding it across the stream is also what
  keeps the `already_in_flight` guard meaningful during a multi-second transfer: a `push/2` for the
  same shard mid-seed is refused rather than overwriting the seeder's waiter and stranding it.
  """
  @spec seed_begin(GenServer.server(), Protocol.SeedBegin.t()) :: :ok
  def seed_begin(shipper, %Protocol.SeedBegin{} = s),
    do: GenServer.cast(shipper, {:seed_begin, s, self()})

  @doc """
  Send one chunk and RETURN ONLY ONCE IT IS SENT. No waiter bookkeeping — `seed_begin/2` already
  claimed it.

  SYNCHRONOUS ON PURPOSE (expert review 2026-10-01 #6). This was a cast, and the seeder reads the
  next chunk the moment the previous call returns, so a cast let it `pread` the WHOLE database into
  this shipper's mailbox in one go while the shipper sent one chunk at a time — a 2 GB tenant was
  2 GB resident here, uncounted by `Budget`, which is exactly what chunking was meant to prevent.
  Waiting for the send bounds a seed to the one chunk in flight.

  A send failure drops the socket (failing every waiter, including this seed's) and is also
  returned here, so the seeder stops reading instead of streaming into a dead link.
  """
  @spec seed_chunk(GenServer.server(), String.t(), :db | :wal, non_neg_integer(), binary()) ::
          :ok | {:error, term()}
  def seed_chunk(shipper, shard_id, part, seq, bytes) do
    GenServer.call(
      shipper,
      {:seed_chunk, shard_id, {:chunk, part, seq, bytes}},
      @seed_chunk_call_ms
    )
  catch
    # The shipper died or stayed blocked past the bound: either way this seed is over.
    :exit, reason -> {:error, {:seed_chunk, reason}}
  end

  @doc "Commit the streamed seed. This is the frame the follower answers."
  @spec seed_end(GenServer.server(), String.t()) :: :ok
  def seed_end(shipper, shard_id),
    do: GenServer.cast(shipper, {:seed_frame, shard_id, :end, self()})

  @doc "Abandon a partial seed — the follower drops it and answers, releasing the waiter."
  @spec seed_abort(GenServer.server(), String.t()) :: :ok
  def seed_abort(shipper, shard_id),
    do: GenServer.cast(shipper, {:seed_frame, shard_id, :abort, self()})

  @doc """
  Whether the underlying socket is currently up. For tests, health reporting, and the Session's
  first-commit seed decision.

  A REGISTERED shipper (an atom name, which is every production link) is answered from the budget's
  writer row (`Budget.writer?/1`), not a `GenServer.call`: that call waits behind the Shipper's whole
  mailbox (push casts and active-mode TCP acks, 4,967 deep at 256 tenants, see `handle_cast/2`), and a
  Session asking each of its followers in turn paid it on a tenant's first write after every reopen.
  A bare pid (the test shape) still asks the process.
  """
  @spec connected?(GenServer.server()) :: boolean()
  def connected?(shipper) when is_atom(shipper) and not is_nil(shipper),
    do: Budget.writer?(shipper)

  def connected?(shipper), do: GenServer.call(shipper, :connected?)

  @doc """
  Answer every outstanding waiter `:disconnected`, for a shipper that is about to be stopped.

  A `Shipper` does not trap exits, so stopping one under `DynamicSupervisor.terminate_child/2`
  never runs `terminate/2` and its waiters were simply abandoned: each Session that had a push in
  flight to it kept that `inflight` entry for a process that no longer existed (expert review
  2026-11-07 #44, "same class"), and a catch-up cycle then settled on it until its deadline.
  Trapping exits instead was rejected: it would swallow the `{:EXIT, …}` of the writer and socket
  this process links to, which today crash it into a clean restart. Best effort, never raises: a
  shipper that is already gone has no waiters left to answer.
  """
  @spec retire(GenServer.server()) :: :ok
  def retire(shipper) do
    GenServer.call(shipper, :retire, 1_000)
  catch
    :exit, _ -> :ok
  end

  # ------------------------------------------------------------------------------------------
  # server
  # ------------------------------------------------------------------------------------------

  @impl true
  def init(opts) do
    name = Keyword.get(opts, :name)

    # A per-link hub: `:high` under REPLICATION_PROCESS_PRIORITY=hubs|all (expert review 2026-10-21
    # r7 #12). See `Fathom.Shard.Replication.Priority`.
    Priority.adopt(:hub)

    # A FRESH counter per incarnation, and that is the point rather than initialisation hygiene.
    # A shipper killed with a full mailbox never runs the `Budget.release/2` calls its queued
    # messages owed; with one long-lived counter those bytes would be charged to the node forever
    # and replication would eventually refuse everything. Publishing a new ref here makes a
    # stranded count die with the process that stranded it.
    Budget.install(name)

    # And drop the PREVIOUS incarnation's writer row, for the same reason. A Shipper that crashes
    # skips `terminate/2` and `drop/2`, so its `{:writer, name}` counter would keep counting in
    # `Budget.queued/0` (and keep `Budget.writer?/1` answering "connected") until the replacement's
    # first successful connect: indefinitely, if the follower is down. `install/1` replaces only the
    # shipper's own row.
    Budget.drop_writer(name)

    state = %__MODULE__{
      host: Keyword.fetch!(opts, :host),
      port: Keyword.fetch!(opts, :port),
      name: name,
      # THE IDENTITY EVERY REPLY CARRIES (expert review 2026-08-20 #24).
      #
      # A caller records what it expects back keyed by the term it used to ADDRESS this shipper;
      # every reply must therefore name that same term, or the expectation map and the answer key
      # on different things and a perfectly good ack is scored as a mismatch. `Fleet` passes
      # `id: name` because `Fleet.shippers/0` publishes names. The default is `self()`, which is
      # correct for anyone holding a bare pid.
      #
      # This replaced a `Process.whereis(name) || name` normalisation on the PRIMARY side, which
      # is wrong precisely when it matters: `whereis/1` returns `nil` for a shipper mid-restart
      # under the DynamicSupervisor or a node mid-`Membership` swap, so the expectation was filed
      # under the ATOM while the reply arrived under the PID. With N=3/Q=2 two such misses drive
      # `Quorum.settle/1` to `:impossible` and the tenant's write fails `FILO_NO_QUORUM` for no
      # reason, on a window that recurs on every restart and every roster swap.
      id: Keyword.get(opts, :id, self())
    }

    {:ok, state, {:continue, :connect}}
  end

  @impl true
  def handle_continue(:connect, state) do
    # The FIRST connect waits briefly for the task, so a healthy peer is connected by the time
    # `start_link` callers send their first message (a reachable follower connects in a few ms).
    # A black-holed one is left to finish asynchronously via `handle_info/2` after the bound,
    # which is the whole point of the task (expert review 2026-10-13 #13).
    %{connecting: {pid, mon}} = state = start_connect(state)

    receive do
      {:connect_result, ^pid, result} ->
        Process.demonitor(mon, [:flush])
        {:noreply, finish_connect(%{state | connecting: nil}, result)}
    after
      @initial_connect_wait_ms -> {:noreply, state}
    end
  end

  @impl true
  def handle_call(:connected?, _from, state), do: {:reply, state.sock != nil, state}

  # A shipper about to be stopped by a membership swap answers every outstanding waiter first
  # (`retire/1`). The socket is left alone: the process is terminated right after, and the link
  # close that follows would only repeat what this says.
  def handle_call(:retire, _from, state) do
    for {shard, from} <- state.waiters do
      send(from, {:repl_reply, state.id, {:reject, shard, :disconnected, 0}})
    end

    for {_shard, {_pid, mon}} <- state.seed_monitors, do: Process.demonitor(mon, [:flush])

    {:reply, :ok,
     %{
       state
       | waiters: %{},
         seeds: MapSet.new(),
         seed_monitors: %{},
         seed_ended: MapSet.new(),
         reply_check: nil
     }}
  end

  def handle_call({:seed_chunk, _shard_id, _frame}, _from, %{sock: nil} = state),
    do: {:reply, {:error, :disconnected}, state}

  # THE SEND RUNS IN THE WRITER, NOT HERE (expert review 2026-10-20-2027 #14). This used to
  # `Writer.send_now/2` inline, blocking this process — the link's ONLY ack reader — for the
  # chunk's whole wire time, so every other shard's ack on the link sat unread behind a seed (the
  # 2026-08-26 #19 hazard, back on the seed path; 4 MiB is ~34 ms at 1 Gbit). Now the chunk is
  # handed to the writer with the caller's `from`, the writer reports `{:sent, …}` after the send,
  # and `handle_info/2` answers the seeder. Same semantics for the seeder: its call returns after
  # the send, so the one-chunk-in-flight bound (2026-10-01 #6) holds; frames leave in the order
  # they reach the writer; a failure still answers `{:error, reason}` and drops the link.
  def handle_call({:seed_chunk, shard_id, frame}, {pid, _} = from, state) do
    cond do
      not seed_owner?(state, shard_id, pid) ->
        {:reply, {:error, :not_seeding}, state}

      state.writer == nil ->
        {:reply, {:error, :no_writer}, drop(state, :no_writer)}

      true ->
        Writer.frame_reply(state.writer, seed_frame(shard_id, frame), from)
        {:noreply, %{state | chunk_calls: MapSet.put(state.chunk_calls, from)}}
    end
  end

  @impl true
  def handle_cast({:push, p, from, reserved}, %{sock: nil} = state) do
    # Not connected. Fail the push immediately rather than buffering: a queued frame delta is a
    # commit the tenant is still waiting on, and silently holding it converts a follower outage
    # into unbounded write latency.
    Budget.release(state.name, reserved)
    send(from, {:repl_reply, state.id, {:reject, p.shard_id, :disconnected, 0}})
    {:noreply, state}
  end

  def handle_cast({:push, p, from, reserved}, state) do
    # EVERY BRANCH BELOW SETTLES `reserved` EXACTLY ONCE: the two rejects release it here, and the
    # send branch hands it to the writer, which releases it after `:gen_tcp.send/2` returns.
    #
    # It used to be released HERE, before the cond, for all three — correct when this process did
    # the send, wrong once the Writer took it over (expert review 2026-10-01 #17): a frame then
    # waited in the writer's mailbox behind a blocked send with its bytes uncounted, so on a
    # stalled link `Budget.queued/0` read ~0, `:overloaded` never fired, and the memory the budget
    # exists to bound grew one process down. Holding it to the send makes a saturated link reject
    # sooner (FILO_NO_QUORUM) instead of accumulating — the trade `Budget` was built to make.
    cond do
      # OVERLOADED: more work queued than this link can drain. Reject NOW, for exactly the reason
      # the `sock: nil` clause above rejects — a follower that cannot take the work must subtract
      # from the quorum immediately, not absorb it. `push/2` is a cast with no backpressure (it has
      # to be: a quorum waits on several followers at once and stops at the Q-th, so a blocking
      # call would structurally couple every commit to the slowest peer), and one socket per peer
      # node carries every shard — so if the aggregate write rate exceeds what that socket drains,
      # nothing bounds this mailbox.
      #
      # WHAT THIS BOUND IS FOR, AND WHY IT DOES NOT CLOSE THE 1024-TENANT OOM.
      #
      # The mailbox IS where the memory accumulates — that part is settled, by direct attribution
      # rather than inference. `deploy/chaos/bin_holders.sh` (which sums `Process.info(pid,
      # :binary)`, the payload `Process.info(pid, :memory)` omits) caught a node at 7,894 MB and
      # named the holders outright: two shippers at **6,475 MB / 6,263 queued** and **6,364 MB /
      # 6,453 queued**, i.e. ~1 MB per queued message.
      #
      # WHAT THIS BOUND GETS WRONG IS ARITHMETIC, not mechanism:
      #
      #     8,192 messages per shipper  x  ~1 MB per message  x  4 shippers per node  =  ~32 GB
      #
      # The cap is PER SHIPPER and a node runs one per peer, so the default permits ~32 GB before
      # it fires at all — and the observed peak queue of 6,263 is UNDER 8,192, so on that run it
      # never fired. That is the whole reason the OOM survived this fix.
      #
      # And no per-shipper message count fixes it, which is the useful conclusion: 1,024 throttles
      # a HEALTHY range (256 tenants legitimately queues 4,967; capping there turned 3,505 txn/s /
      # 0 errors into 1,580 / 5,333), while 8,192 permits 32 GB. The two constraints do not
      # overlap. A real bound has to be **in bytes and aggregated per node**, not messages per
      # shipper.
      #
      # THAT BOUND NOW EXISTS and is `Fathom.Shard.Replication.Budget`, claimed in `push/2` inside
      # the CALLER. Which is also why this one stays soft and stays: it is consulted on DEQUEUE, so
      # a burst outruns it — one run reached 12,828 against a cap of 8,192 — and a dequeue-time
      # check structurally cannot bound a mailbox a cast fills faster than the process drains it.
      # Keep it as the cheap message-count guard it is; the byte ceiling is enforced elsewhere.
      #
      # TWO WRONG READINGS ARE RECORDED HERE ON PURPOSE, because both are easy to reach again:
      #
      #   1. "The mailbox is the cause, so cap it." Right mechanism, no arithmetic — see above.
      #   2. "The mailbox is NOT the cause." Reached on 2026-08-16 from a SURVIVING node holding
      #      43,005 MB with a queue of **1**, which looked decisive. It was not: that queue had
      #      already DRAINED, leaving the binaries as garbage nothing had collected yet. Same
      #      mechanism, observed after the fact instead of during. The lesson is that a queue-depth
      #      reading taken after a burst says nothing about what filled the memory.
      #
      # The bound is KEPT: it costs nothing measurable (256 tenants runs 3,689 txn/s / 0 errors
      # with it, against 3,505 without) and an unbounded mailbox is a hazard on its own terms.
      #
      # Rejecting is cheap, so under overload the shipper becomes a fast rejector instead of a slow
      # accumulator. The cost is honest: writes fail with FILO_NO_QUORUM while a link is saturated.
      overloaded?(state) ->
        Budget.release(state.name, reserved)
        count_reject(:overloaded)
        send(from, {:repl_reply, state.id, {:reject, p.shard_id, :overloaded, 0}})
        {:noreply, state}

      Map.has_key?(state.waiters, p.shard_id) ->
        # One writer per shard means one push in flight. Two is a caller bug, and overwriting the
        # waiter would strand the first commit forever.
        Budget.release(state.name, reserved)
        count_reject(:already_in_flight)
        send(from, {:repl_reply, state.id, {:reject, p.shard_id, :already_in_flight, 0}})
        {:noreply, state}

      true ->
        # HANDED TO THE WRITER, NOT SENT HERE (expert review 2026-08-26 #19). `:gen_tcp.send/2`
        # blocks until the peer's receive window drains — up to `send_timeout`, 5 s — and this
        # process is also the socket's READER. So a blocking send here leaves incoming acks for
        # every OTHER shard on this link sitting unread in this mailbox: a shard whose ack has
        # already arrived cannot complete its quorum until an unrelated shard's send unblocks, and
        # `Budget.release/2` is delayed with it, so the node-wide byte budget stays claimed for the
        # stall. Absorbed at N=3/Q=2; it bites at N=2/Q=1, the documented development topology.
        #
        # The waiter is recorded BEFORE the send is attempted, which is the one semantic change: a
        # failure now arrives after further pushes have been accepted. `drop/2` fails all of them,
        # which is what today does too — the difference is only how many are in flight when it runs.
        Budget.hand_off(state.name, state.writer_budget, reserved)
        Writer.frame(state.writer, encode(p), state.writer_budget, reserved)
        state = if awaiting_pushes(state) == 0, do: progressed(state), else: state
        {:noreply, arm_reply_check(%{state | waiters: Map.put(state.waiters, p.shard_id, from)})}
    end
  end

  # Same shape as a push: claims the shard's single waiter, but holds it for the whole stream.
  def handle_cast({:seed_begin, s, from}, %{sock: nil} = state) do
    send(from, {:repl_reply, state.id, {:reject, s.shard_id, :disconnected, 0}})
    {:noreply, state}
  end

  def handle_cast({:seed_begin, s, from}, state) do
    if Map.has_key?(state.waiters, s.shard_id) do
      send(from, {:repl_reply, state.id, {:reject, s.shard_id, :already_in_flight, 0}})
      {:noreply, state}
    else
      # Queued, not sent inline (#14): the waiter is claimed first, so a failed send reaches the
      # seeder exactly once, as the `:disconnected` that `drop/2` sends every waiter — the same one
      # reject the inline failure branch used to send.
      Writer.frame(state.writer, Protocol.encode_seed_begin(s), nil, 0)

      # THE SEEDER IS WATCHED (expert review 2026-12-01 #10). Its waiter was cleared only by the
      # follower's answer (given only after `seed_end` or `seed_abort`), `drop/2` and `retire/1`, and a
      # seeder that died mid-stream sends neither: `Session.terminate/2` killing it when its coordinator
      # stops, `watch_session`, `expire_seeds` after 120 s (the path meant to "allow a fresh one"), or a
      # `stream_seed` error other than `:checkpoint_during_seed`. The entry then stayed forever: every
      # later push and `seed_begin` for that shard on this link was refused `:already_in_flight`, the
      # reply watchdog ignores seeds, and the Shipper is node-global so a REOPENED shard inherited the
      # wedge. One wedged follower silently removes the shard's redundancy margin; two fail every commit
      # with FILO_NO_QUORUM until the TCP link happens to drop. See `seeder_down/3`.
      mon = Process.monitor(from)

      {:noreply,
       %{
         state
         | waiters: Map.put(state.waiters, s.shard_id, from),
           seeds: MapSet.put(state.seeds, s.shard_id),
           seed_monitors: Map.put(state.seed_monitors, s.shard_id, {from, mon})
       }}
    end
  end

  # Chunks, end and abort all ride the waiter `seed_begin` claimed, so none of them registers or
  # answers anything. A failure drops the socket, and `drop/2` fails that waiter with
  # `:disconnected` — so the seeder is told, once, through the channel it is already listening on.
  #
  # ONLY THE SEED THAT OWNS THE WAITER MAY SEND THEM (rig 2026-10-03). `seed_begin` is refused
  # `:already_in_flight` when a push for the shard is still awaiting its reply, but the seeder does
  # not read that until it is done streaming, so it went on to send chunks and then `seed_abort` /
  # `seed_end` for a seed the follower never began. The follower ANSWERS those, and `reply_to/3`
  # matches answers by shard id — so the stray answer completed the PUSH's waiter (the session read
  # a reject for a commit that was fine), and the push's real ack then completed the NEXT waiter,
  # which could be a new seed: `Session.await_seed_reply/4` received an ack after an abort and
  # crashed on `gen_of(nil)`. Hundreds of times per 1024-tenant run once per-shard follower workers
  # (#7) made replies fast enough to hit the window.
  def handle_cast({:seed_frame, shard_id, frame, from}, %{sock: nil} = state) do
    not_seeding(state, shard_id, frame, from)
    {:noreply, state}
  end

  def handle_cast({:seed_frame, shard_id, frame, from}, state) do
    if seed_owner?(state, shard_id, from) do
      # Queued (#14); a failure drops the link via the writer's `{:send_failed, …}`, as before.
      Writer.frame(state.writer, seed_frame(shard_id, frame), nil, 0)

      state =
        if frame == :end,
          do: %{state | seed_ended: MapSet.put(state.seed_ended, shard_id)},
          else: state

      {:noreply, state}
    else
      not_seeding(state, shard_id, frame, from)
      {:noreply, state}
    end
  end

  defp seed_owner?(state, shard_id, pid), do: Map.get(state.waiters, shard_id) == pid

  # `end` and `abort` each expect one answer; give the seeder one so it never waits out its timeout.
  # Its mailbox may already hold the `seed_begin` refusal — the extra reply dies with the task.
  defp not_seeding(state, shard_id, frame, from) when frame in [:end, :abort],
    do: send(from, {:repl_reply, state.id, {:reject, shard_id, :not_seeding, 0}})

  defp not_seeding(_state, _shard_id, _frame, _from), do: :ok

  defp seed_frame(shard_id, {:chunk, part, seq, bytes}),
    do: Protocol.encode_seed_chunk(shard_id, part, seq, bytes)

  defp seed_frame(shard_id, :end), do: Protocol.encode_seed_end(shard_id)
  defp seed_frame(shard_id, :abort), do: Protocol.encode_seed_abort(shard_id)

  @impl true
  def handle_info({:tcp, _sock, bytes}, state) do
    state = progressed(state)

    case Protocol.decode(bytes) do
      {:ok, {:ack, shard, next}} ->
        {:noreply, reply_to(state, shard, {:ack, shard, next})}

      {:ok, {:reject, shard, reason, expected}} ->
        {:noreply, reply_to(state, shard, {:reject, shard, reason, expected})}

      {:ok, other} ->
        Logger.warning("shipper got an unexpected message: #{inspect(other)}")
        {:noreply, state}

      {:error, reason} ->
        # Framing may be out of sync; everything after this would be garbage read as replies.
        Logger.error("shipper closing connection: #{inspect(reason)}")
        {:noreply, drop(state, reason)}
    end
  end

  # MATCHED ON THE CURRENT SOCKET, and the guard is the whole point (expert review 2026-08-26 #19).
  #
  # `send_timeout_close: true` means a timed-out send CLOSES the socket, and this process is the
  # controlling process, so it receives `{:tcp_closed, _}` as well as the writer's
  # `{:send_failed, …}`. With a bare `_` here both arrive, `drop/2` runs TWICE and arms two
  # reconnect timers — two `connect/1` calls, two sockets, one leaked, and the leaked one is the
  # `active: true` reader for a link nobody drains. It shows up as a slow socket leak on a
  # long-lived link, not as a test failure.
  def handle_info({:tcp_closed, sock}, %{sock: sock} = state),
    do: {:noreply, drop(state, :closed)}

  def handle_info({:tcp_error, sock, reason}, %{sock: sock} = state),
    do: {:noreply, drop(state, reason)}

  # A WRITE FAILED ON THE CURRENT LINK. Same handling as an inline send error had: drop, which
  # fails every waiter with `:disconnected`. Tagged by the writer pid so a straggler from a
  # PREVIOUS incarnation — one that was still blocked in `send` when its socket was closed —
  # cannot tear down the socket that replaced it.
  def handle_info({:send_failed, writer, reason}, %{writer: writer} = state),
    do: {:noreply, drop(state, reason)}

  # A seed chunk's send finished in the writer (#14): answer the seeder's call. Only a call still
  # pending — one `drop/2` already answered (the link died first) is not answered twice.
  def handle_info({:sent, _writer, from, result}, state) do
    state = progressed(state)

    if MapSet.member?(state.chunk_calls, from) do
      GenServer.reply(from, result)
      {:noreply, %{state | chunk_calls: MapSet.delete(state.chunk_calls, from)}}
    else
      {:noreply, state}
    end
  end

  def handle_info(:reconnect, state), do: {:noreply, start_connect(state)}

  # The reply watchdog (see the moduledoc). Matched on the armed reference, so a timer from a link
  # that has since been dropped and replaced does nothing.
  def handle_info({:reply_check, ref}, %{reply_check: ref} = state) do
    state = %{state | reply_check: nil}
    now = System.monotonic_time(:millisecond)

    if reply_stalled?(now, state.progress_at, awaiting_pushes(state), reply_timeout_ms()) do
      {:noreply, drop(state, {:reply_timeout, now - state.progress_at})}
    else
      {:noreply, arm_reply_check(state)}
    end
  end

  # THE ASYNC CONNECT'S RESULT (expert review 2026-10-13 #13). Matched on the task we are waiting
  # for, so a straggler from a previous attempt (this process never has two) cannot install a socket.
  def handle_info({:connect_result, pid, result}, %{connecting: {pid, mon}} = state) do
    Process.demonitor(mon, [:flush])
    {:noreply, finish_connect(%{state | connecting: nil}, result)}
  end

  # The connect task died without reporting (killed, or a raise): the same outcome as a failed
  # connect, so the ordinary backoff and retry apply.
  def handle_info({:DOWN, mon, :process, pid, reason}, %{connecting: {pid, mon}} = state),
    do: {:noreply, finish_connect(%{state | connecting: nil}, {:error, {:connect_task, reason}})}

  # A SEEDER DIED (expert review 2026-12-01 #10). Matched on the monitor reference, so a DOWN from
  # anything else falls through to the catch-all.
  def handle_info({:DOWN, mon, :process, pid, _reason}, %{seed_monitors: monitors} = state)
      when map_size(monitors) > 0 do
    case Enum.find(monitors, fn {_shard, {p, m}} -> p == pid and m == mon end) do
      {shard, _} -> {:noreply, seeder_down(state, shard, pid)}
      nil -> {:noreply, state}
    end
  end

  # Stale socket / stale writer events land here on purpose. See the guards above.
  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    # Best-effort, and correctness does not rest on it: a replacement's `Budget.install/1`
    # supersedes this ref anyway, and `Budget.queued/0` only sums the shippers `Fleet` currently
    # publishes. This just keeps a departed follower's entry from outliving it in `:persistent_term`.
    Budget.forget(state.name)
    Writer.stop(state.writer)
    if state.sock, do: :gen_tcp.close(state.sock)
    with {pid, _mon} <- state.connecting, do: Process.exit(pid, :kill)
    :ok
  end

  # ------------------------------------------------------------------------------------------

  # CONNECT OFF THE GENSERVER LOOP (expert review 2026-10-13 #13). `connect/1` used to block this
  # process for up to 5 s in `:gen_tcp.connect` plus 5 s in the handshake, and a black-holed peer
  # (dropped SYNs) re-entered it every 500 ms backoff. While blocked, pushes queued instead of
  # taking the immediate `sock: nil` reject, `connected?/1` timed out, and the Session waited that
  # follower out to the deadline instead of subtracting it from the quorum. The dial and the
  # handshake now run in a short-lived task that hands the (passive) socket and the handshake's
  # connection binding back; this loop stays responsive and rejects at once while `sock` is nil.
  defp start_connect(%{connecting: nil} = state) do
    me = self()

    {pid, mon} =
      spawn_monitor(fn ->
        result = dial(state.host, state.port)

        # Hand the socket over BEFORE reporting, from the process that owns it. If the Shipper died
        # meanwhile this fails, and closing here is what keeps the socket from leaking.
        result =
          with {:ok, sock, _binding} <- result do
            try do
              :ok = :gen_tcp.controlling_process(sock, me)
              result
            catch
              _, _ ->
                :gen_tcp.close(sock)
                {:error, :shipper_gone}
            end
          end

        send(me, {:connect_result, self(), result})
      end)

    %{state | connecting: {pid, mon}}
  end

  defp start_connect(state), do: state

  defp dial(host, port) do
    host = if is_binary(host), do: String.to_charlist(host), else: host

    # `send_timeout` is what makes the mailbox bound in `overloaded?/1` actually hold. Without it
    # `:gen_tcp.send/2` blocks INDEFINITELY once the peer's receive window fills, and a shipper
    # blocked inside `send` dequeues nothing — so it cannot reject either, and the queue grows past
    # any cap regardless. Measured on the rig 2026-08-15: with the cap alone the queue still reached
    # 5,957 (peak 23 GB), because the cap is only consulted when a message is DEQUEUED.
    #
    # `send_timeout_close: true` because `packet: 4` framing makes a partially-sent frame
    # unrecoverable — the stream would resync mid-length-prefix. Closing routes into the existing
    # `{:error, reason} -> drop/2` path, which fails every waiter with `:disconnected` (the quorum
    # subtracts now, as the moduledoc requires) and schedules the ordinary reconnect.
    opts = [
      :binary,
      packet: 4,
      # See Protocol.max_frame_bytes/0: `packet: 4` allocates the DECLARED length before any body
      # arrives, and packet_size is the only bound. Applies to this direction too, because a
      # follower's reply frame is parsed the same way.
      packet_size: Fathom.Shard.Replication.Protocol.max_frame_bytes(),
      # PASSIVE until the #17 handshake completes: the acceptor's `@hello` is read with a plain
      # `recv`, and switching to active first would deliver it as a `{:tcp, …}` message that
      # `handle_info/2` decodes as a malformed reply. Flipped to active by the Shipper once it owns
      # the socket (`finish_connect/2`).
      active: false,
      # No `delay_send` (perf review 2026-10-01 #28, measured and dropped 2026-10-06). It coalesces
      # writes queued in one scheduling round into one syscall. Rig A/B, 1024 tenants, replication
      # and compression on, 30 s flush: 3,401 txn/s off vs 3,408 on, p99 493 vs 497 ms, identical
      # bytes — per-push syscalls are not the bottleneck at this load. Same on the follower side.
      nodelay: true,
      send_timeout: send_timeout(),
      send_timeout_close: true
    ]

    # Notice a hard-dead follower in ~60 s, not 2 h (expert review 2026-10-10 #11).
    connect = fn o -> :gen_tcp.connect(host, port, o, @connect_timeout) end

    with {:ok, sock} <- Fathom.Shard.Replication.Keepalive.with_fallback(opts, connect),
         :ok <- handshake(sock) do
      # The handshake bound this connection's nonces in THIS (task) process's dictionary; the
      # Shipper encodes and decodes every frame, so it adopts the binding (`Protocol.binding/0`).
      {:ok, sock, Protocol.binding()}
    end
  end

  defp finish_connect(state, result) do
    with {:ok, sock, binding} <- result,
         :ok <- Protocol.adopt_binding(binding),
         :ok <- activate(sock) do
      # ONE WRITER PER SOCKET, not per shipper: a writer is meaningless without the socket it
      # owns, and tying their lifetimes together is what makes a stale writer's report
      # distinguishable from the live one's.
      #
      # And one budget counter per writer, for the same reason: bytes still queued in a writer
      # that dies are never sent and never released, and must die with it (see `Budget`).
      %{
        state
        | sock: sock,
          writer: Writer.start_link(sock, self()),
          writer_budget: Budget.install_writer(state.name)
      }
    else
      {:error, reason} ->
        Logger.warning(
          "shipper could not reach #{inspect(state.host)}:#{state.port}: #{inspect(reason)}"
        )

        Process.send_after(self(), :reconnect, @reconnect_backoff_ms)
        %{state | sock: nil, writer: nil, writer_budget: nil}
    end
  end

  defp activate(sock) do
    case :inet.setopts(sock, active: true) do
      :ok ->
        :ok

      {:error, _} = error ->
        :gen_tcp.close(sock)
        error
    end
  end

  # Runs in the connect task, on the still-passive socket. Closes the socket on failure.
  defp handshake(sock) do
    case Protocol.handshake_connect(sock, Protocol.handshake_timeout_ms()) do
      :ok ->
        :ok

      {:error, _} = error ->
        :gen_tcp.close(sock)
        error
    end
  end

  # Tear the socket down and fail every waiter NOW. See the moduledoc: a departed follower must
  # subtract from the quorum immediately so an unreachable quorum surfaces as an error, not a wait.
  # The mailbox bound. Counted in MESSAGES because that is what ERTS makes cheap to read
  # (`:message_queue_len` is O(1)); the number that actually matters is bytes, and the conversion
  # measured on the rig was **0.8–1.8 MB per queued push**, so the default 1024 bounds a saturated
  # link at roughly 1–2 GB. Tune with `:replication_max_queue`.
  #
  # It does NOT bound total node memory, and the 44 GB peak is not what it prevents. The reason is
  # arithmetic and is spelled out on the `overloaded?` branch in `handle_cast/2`: this cap is PER
  # SHIPPER, a node runs one per peer, so 8,192 x ~1 MB x 4 peers permits ~32 GB before it fires.
  #
  # THE DEFAULT IS DERIVED FROM MEASUREMENT, NOT INTUITION, and the first guess was wrong in a way
  # worth recording: 1024 seemed generous ("steady state should be near-empty — one push in flight
  # per shard, duplicates refused") and it was not. Sampling the rig showed a HEALTHY 256-tenant
  # step legitimately reaching queue depth **4,967**, because the cap is only consulted when a
  # message is dequeued and a burst outruns that. Capping at 1024 therefore shed load in a range
  # that had been clean, turning 3,505 txn/s / 0 errors into 1,580 / 5,333.
  #
  # So the bound has a floor and a ceiling, both observed on 2026-08-15:
  #   * floor   — above the deepest queue a healthy range produces (4,967 at 256 tenants)
  #   * ceiling — below the deepest queue seen while a node was dying (25,866)
  # 8192 sits ~65% above the floor, and the clean 256 run at 3,689 txn/s / 0 errors confirms it
  # does not shed in a healthy range.
  #
  # THE CEILING HALF OF THAT REASONING IS WRONG, and the correction is the point of this comment.
  # It treated 25,866 as a per-shipper threshold to stay under. But a node runs FOUR shippers, so
  # the number that matters is the node aggregate: at 8,192 each, four shippers permit ~32 GB — and
  # the 2026-08-16 run peaked at a queue of 6,263, comfortably UNDER the cap, so it never fired and
  # the node died anyway.
  #
  # No value works. 1,024 throttles a healthy range (256 tenants legitimately reaches 4,967);
  # 8,192 permits 32 GB. A correct bound must be in BYTES and aggregated PER NODE, not messages per
  # shipper — which is `Fathom.Shard.Replication.Budget`, claimed in `push/2` before the cast, and
  # is where the memory ceiling actually lives. Do not retune THIS number to chase memory; it
  # cannot get there, and two of the three failed fixes were exactly that attempt.
  #
  # Set to 0 to disable the bound. That restores an unbounded mailbox, which is a hazard on its own
  # terms.
  defp overloaded?(_state) do
    case max_queue() do
      0 ->
        false

      cap ->
        case Process.info(self(), :message_queue_len) do
          {:message_queue_len, n} -> n > cap
          # No info means the process is dying; do not add work to it.
          nil -> true
        end
    end
  end

  defp max_queue, do: Application.get_env(:fathom, :replication_max_queue, 8192)

  # How long a single frame may block in `:gen_tcp.send/2` before the link is declared BROKEN.
  #
  # This is a stuck-link detector, NOT a backpressure knob, and the difference was measured the
  # hard way. `send_timeout_close: true` tears down the socket and fails every waiter on it, so a
  # value low enough to fire on a merely-BUSY link converts ordinary burstiness into a storm of
  # `:disconnected` rejects plus reconnect churn. At 1 s that regressed a range that had been
  # clean: 256 tenants went from 3,505 txn/s / 0 errors to 1,748 txn/s / 2,309 errors on the rig
  # 2026-08-15. The mailbox bound in `overloaded?/1` is what handles a busy link; this only has to
  # stop an indefinitely-blocked send from pinning the process forever.
  #
  # Defaulted to the ship timeout, so it can never be the thing that fails a commit first — by the
  # time it fires the quorum has already given up on this peer on its own terms.
  defp send_timeout do
    Application.get_env(
      :fathom,
      :replication_send_timeout_ms,
      Application.get_env(:fathom, :replication_timeout_ms, 5_000)
    )
  end

  defp drop(state, reason) do
    if state.sock, do: :gen_tcp.close(state.sock)
    Writer.stop(state.writer)
    # The dropped writer's queued frames will never be sent, so its share stops counting now —
    # not at the next successful connect, which for a peer that stays down may be never.
    Budget.drop_writer(state.name)

    for {shard, from} <- state.waiters do
      send(from, {:repl_reply, state.id, {:reject, shard, :disconnected, 0}})
    end

    for {_shard, {_pid, mon}} <- state.seed_monitors, do: Process.demonitor(mon, [:flush])

    # Seed-chunk calls the dead writer will never report (#14). `:disconnected` is what a chunk
    # sent on this now-socketless link answers anyway.
    for from <- state.chunk_calls, do: GenServer.reply(from, {:error, :disconnected})

    if reason != :closed do
      Logger.warning("shipper connection lost: #{inspect(reason)}")
    end

    Process.send_after(self(), :reconnect, @reconnect_backoff_ms)

    %{
      state
      | sock: nil,
        writer: nil,
        writer_budget: nil,
        waiters: %{},
        seeds: MapSet.new(),
        seed_monitors: %{},
        seed_ended: MapSet.new(),
        chunk_calls: MapSet.new(),
        reply_check: nil
    }
  end

  @doc """
  Whether a link has stopped answering: at least one push awaits a reply and the link has made no
  progress for `timeout_ms`. `timeout_ms` of `0` disables the check. Pure, for the boundary tests.
  """
  @spec reply_stalled?(integer(), integer() | nil, integer(), integer()) :: boolean()
  def reply_stalled?(_now, _progress_at, _awaiting, timeout_ms) when timeout_ms <= 0, do: false
  def reply_stalled?(_now, nil, _awaiting, _timeout_ms), do: false
  def reply_stalled?(_now, _progress_at, awaiting, _timeout_ms) when awaiting <= 0, do: false
  def reply_stalled?(now, progress_at, _awaiting, timeout_ms), do: now - progress_at >= timeout_ms

  defp reply_timeout_ms, do: Application.get_env(:fathom, :replication_reply_timeout_ms, 10_000)

  defp awaiting_pushes(state), do: map_size(state.waiters) - MapSet.size(state.seeds)

  defp progressed(state), do: %{state | progress_at: System.monotonic_time(:millisecond)}

  # At most one check is armed. It fires when the oldest possible stall would expire, so a busy
  # link costs one timer per timeout window, not one per push.
  defp arm_reply_check(%{reply_check: nil} = state) do
    timeout = reply_timeout_ms()

    if timeout > 0 and awaiting_pushes(state) > 0 do
      elapsed = System.monotonic_time(:millisecond) - (state.progress_at || 0)
      ref = make_ref()
      Process.send_after(self(), {:reply_check, ref}, max(timeout - elapsed, 0) + 1)
      %{state | reply_check: ref}
    else
      state
    end
  end

  defp arm_reply_check(state), do: state

  # ONE EVENT PER REFUSED PUSH, tagged by REASON only.
  #
  # Deliberately NOT tagged by shard: a per-shard tag at fathom's stated scale is cardinality death,
  # the same reason `Fathom.ShardLoad` is a read API rather than a metric. The reason atom set is
  # small and fixed, so this is a handful of series per node.
  #
  # Until this existed the only trace of a refusal was a `Logger.warning`, which meant the signal
  # that tracks saturation most cleanly across the whole sweep — `:overloaded` at 0 / ~9k / ~17k for
  # 512 / 1024 / 2048 tenants — was only reachable by grepping container logs after the fact.
  defp count_reject(reason) do
    :telemetry.execute([:fathom, :replication, :reject], %{count: 1}, %{reason: reason})
  end

  defp encode(%Protocol.Push{} = p), do: Protocol.encode_push(p)

  defp reply_to(state, shard, msg) do
    case Map.pop(state.waiters, shard) do
      {nil, _} ->
        # A reply for a shard nobody is waiting on: a late reply after a disconnect already failed
        # the waiter. Dropping it is correct — the commit has already been answered.
        state

      {from, waiters} ->
        send(from, {:repl_reply, state.id, msg})

        %{
          release_seed_monitor(state, shard)
          | waiters: waiters,
            seeds: MapSet.delete(state.seeds, shard)
        }
    end
  end

  defp release_seed_monitor(state, shard) do
    case Map.pop(state.seed_monitors, shard) do
      {nil, _} ->
        state

      {{_pid, mon}, monitors} ->
        Process.demonitor(mon, [:flush])
        %{state | seed_monitors: monitors, seed_ended: MapSet.delete(state.seed_ended, shard)}
    end
  end

  # The seeder that owns `shard`'s waiter is gone. If it still owns the waiter, tell the follower to
  # DISCARD the half-received seed (`seed_abort`) and park the waiter on THIS process until the
  # follower answers. Not deleted outright: the follower answers an abort, `reply_to/3` matches
  # answers by shard id, and an answer with no waiter parked would complete the NEXT push's waiter
  # instead (rig 2026-10-03, the hazard `seed_frame`'s comment describes). Parked on `self()`, the
  # answer is `send`-ed here and the catch-all `handle_info/2` discards it. A disconnect clears
  # everything through `drop/2`, as before.
  #
  # NOT AFTER `seed_end` (2026-12-04 review #7). The follower answers `seed_end` once and ANSWERS EVERY
  # ABORT, so a seeder that died after sending it (its 30 s `await_seed_reply` timing out while the
  # follower is still syncing a multi-GB file, then exiting normally) got a second answer for one
  # waiter: the first cleared the parked waiter, and the second completed whatever push or seed
  # registered next, the off-by-one chain above. After `:end` only park: the seed_end's own answer is
  # the one the parked waiter absorbs.
  defp seeder_down(state, shard, pid) do
    ended? = MapSet.member?(state.seed_ended, shard)

    state = %{
      state
      | seed_monitors: Map.delete(state.seed_monitors, shard),
        seed_ended: MapSet.delete(state.seed_ended, shard)
    }

    if Map.get(state.waiters, shard) == pid and state.writer != nil do
      if not ended?, do: Writer.frame(state.writer, seed_frame(shard, :abort), nil, 0)
      %{state | waiters: Map.put(state.waiters, shard, self())}
    else
      state
    end
  end
end
