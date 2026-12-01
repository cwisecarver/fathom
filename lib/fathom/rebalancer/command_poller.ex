defmodule Fathom.Rebalancer.CommandPoller do
  @moduledoc """
  Executes handoff commands addressed to this node — the node-local half of the cross-node
  command channel. Every `:command_poll_ms` it reads `Commands.pending_for/1` for this
  node's `Fathom.Rebalancer.node_key/0` and runs each:

    * **drain** — `Fathom.Shards.drain/2` flushes + releases the lease so another node can
      acquire it. `:ok` ⇒ `done`; a `{:error, _}` (e.g. `:busy` — connections didn't drain
      in time) ⇒ `failed`, and the orchestrator decides whether to retry. Skipped
      (`cancelled`) if the shard has no active pin when the poller reaches it — the handoff
      reverted and the source is serving again (finding #7).

    * **drain_for_migration** — the same drain, issued by a migration; no pin required.
    * **flush** — `Fathom.Shards.flush/2` (local only) so another node's export / fork /
      `flush:true` snapshot sees this holder's current state.

  Gated by `:command_poller` (default off). Only this node's poller matches a command
  addressed to this node's key, so there's no cross-node contention.

  ## Concurrent execution + poll-tick decoupling (findings #8, #11)

  Commands in a poll batch run **concurrently** off the poller via a `Task.Supervisor`
  (`async_stream_nolink`, bounded by `:command_poll_concurrency`), so a slow `drain` (up to
  `Shards.drain`'s safety net) never head-of-line-blocks the other commands the node needs
  (a `flush`, another shard's drain) when it's simultaneously a handoff target. The timer path **dispatches each batch as a
  detached child task and reschedules immediately** (finding #11), so a slow batch doesn't gate
  the *next* tick either — a command arriving just after a drain batch begins is picked up on the
  next tick rather than waiting the whole drain out. In-flight command ids are tracked in state
  so an overlapping tick can't re-select a command still running (it stays `pending` in Postgres
  until its task calls `complete/3`). The poller **monitors** each detached batch task, so one
  killed by an exit *signal* (a `TaskSupervisor` restart, which `try/after` doesn't cover) still
  frees its ids on `DOWN` rather than wedging those commands `pending` forever (finding #19).
  `nolink` keeps a crashing command from taking the poller
  down, and each task has a **finite** timeout (`:command_task_timeout_ms`, default ordered above
  the drain worst-case) so `on_timeout: :kill_task` actually bounds a wedged command rather than
  the batch blocking forever. `poll_now/0` still consumes one batch synchronously (so tests
  observe completion) and respects the same in-flight set. The handoff-side timeout budget is
  ordered so a legitimately-slow drain isn't mislabeled a timeout (`HandoffJob`'s drain await ≥
  `command_drain_ms` + shutdown grace).
  """
  use GenServer

  require Logger

  alias Fathom.Rebalancer
  alias Fathom.Rebalancer.{Commands, Overrides}
  alias Fathom.Shards

  @default_poll_ms 1_000
  @default_drain_ms 10_000
  @default_concurrency 8
  @task_supervisor Fathom.Rebalancer.TaskSupervisor
  # A per-command task timeout must exceed the poller's worst-case drain (`command_drain_ms`
  # + `Shards.drain`'s coordinator-shutdown safety net) so a legitimately-slow drain isn't
  # killed mid-flight; only a genuinely wedged command hits it (finding #11).
  @task_shutdown_grace_ms 35_000

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "Runs one poll synchronously and returns how many commands were executed (tests)."
  @spec poll_now() :: non_neg_integer()
  def poll_now, do: GenServer.call(__MODULE__, :poll_now, 120_000)

  @impl true
  def init(_opts) do
    schedule()
    # in_flight: the union of every dispatched batch's ids (the O(1) anti-re-select gate).
    # batches: monitor_ref => that batch's ids, so a batch task that dies to an exit SIGNAL (a
    # kill / TaskSupervisor restart — try/after doesn't cover it) still frees its ids on DOWN
    # instead of wedging the commands `pending` forever (expert review #19).
    {:ok, %{in_flight: MapSet.new(), batches: %{}}}
  end

  # Timer path: dispatch this tick's fresh commands as a detached batch and reschedule
  # IMMEDIATELY (finding #11), so a slow batch never gates the next tick's command pickup.
  @impl true
  def handle_info(:poll, state) do
    state = dispatch(state)
    schedule()
    {:noreply, state}
  end

  # Fast path: a detached batch sends this from its `try/after` when it finishes (normal exit or
  # a raise). Clears its ids from the in-flight set. The `batches` entry is cleaned on the DOWN.
  @impl true
  def handle_info({:batch_done, ids}, state) do
    {:noreply, %{state | in_flight: MapSet.difference(state.in_flight, ids)}}
  end

  # Guaranteed path (expert review #19): the batch task's monitor. `try/after` runs on a raise or
  # normal exit but NOT on an exit SIGNAL — if the TaskSupervisor restarts (a crash-storm sibling
  # budget, or its own shutdown) while the poller survives, the non-trapping batch task is killed
  # without sending {:batch_done}, and its ids would stay in_flight forever, rejecting those
  # commands every future tick. The monitor fires regardless, so we free the ids here too
  # (idempotent with the fast path). If the ids are STILL in_flight on an abnormal DOWN, the fast
  # path never ran — a recovered leak, surfaced as telemetry.
  @impl true
  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case Map.pop(state.batches, ref) do
      {nil, _batches} ->
        {:noreply, state}

      {ids, batches} ->
        orphaned = MapSet.intersection(ids, state.in_flight)

        if reason != :normal and MapSet.size(orphaned) > 0 do
          Logger.warning(
            "command poller: batch task died (#{inspect(reason)}) without completing; " <>
              "recovered #{MapSet.size(orphaned)} leaked in-flight command(s)"
          )

          :telemetry.execute(
            [:fathom, :rebalancer, :command, :orphaned],
            %{count: MapSet.size(orphaned)},
            %{reason: reason}
          )
        end

        {:noreply,
         %{state | in_flight: MapSet.difference(state.in_flight, ids), batches: batches}}
    end
  end

  # Test-only: run one batch to completion synchronously so a test observes results
  # deterministically. Respects the same in-flight set so it can't double-run a command a
  # timer tick already dispatched.
  @impl true
  def handle_call(:poll_now, _from, state), do: {:reply, do_poll_sync(state), state}

  # Synchronous consume for poll_now (tests). Wraps fresh_pending's `Commands.pending_for` so a
  # Postgres blip is a no-op tick (like dispatch/1), not a crashed caller (finding #13).
  defp do_poll_sync(state) do
    state |> fresh_pending() |> run_batch()
  rescue
    e ->
      Logger.warning("command poller tick failed: #{Exception.message(e)}")
      0
  catch
    :exit, reason ->
      Logger.warning("command poller tick exited: #{inspect(reason)}")
      0
  end

  # Dispatch the fresh pending commands as ONE detached child task (which internally bounds
  # concurrency), returning the state with those ids marked in-flight. The child clears them via
  # {:batch_done} even if the batch raises (try/after), so in-flight never leaks.
  defp dispatch(state) do
    case fresh_pending(state) do
      [] ->
        state

      fresh ->
        poller = self()
        ids = MapSet.new(fresh, & &1.id)

        spawned =
          Task.Supervisor.start_child(@task_supervisor, fn ->
            try do
              run_batch(fresh)
            after
              send(poller, {:batch_done, ids})
            end
          end)

        case spawned do
          {:ok, pid} ->
            # Monitor the detached task so an exit SIGNAL that skips its `after` still frees these
            # ids on DOWN (finding #19). Marking in-flight only AFTER a confirmed spawn also fixes a
            # latent leak: a failed start_child previously marked ids in-flight with no task to
            # ever clear them.
            ref = Process.monitor(pid)

            %{
              state
              | in_flight: MapSet.union(state.in_flight, ids),
                batches: Map.put(state.batches, ref, ids)
            }

          other ->
            # Couldn't spawn (supervisor down / at capacity): leave the ids pending and retry
            # next tick, rather than marking them in-flight with no task behind them.
            Logger.warning("command poller: batch dispatch did not start (#{inspect(other)})")
            state
        end
    end
  rescue
    # A Postgres blip (e.g. pending_for) just means we retry next tick — never crash.
    e ->
      Logger.warning("command poller tick failed: #{Exception.message(e)}")
      state
  catch
    # Pool / :noproc / shutdown surface as an exit, which `rescue` misses (finding #13);
    # catch it too so a Postgres blip never takes the node down (like Directory.Recorder).
    :exit, reason ->
      Logger.warning("command poller tick exited: #{inspect(reason)}")
      state
  end

  # Pending commands for this node, minus any a prior tick already dispatched and hasn't
  # cleared yet (still `pending` in Postgres until its task completes) — the anti-re-select gate.
  defp fresh_pending(state) do
    # A node answers to its `node_key` alone. The rig 2026-10-14 B2 workaround also claimed
    # `node()` because the lease owner carried `node()` and RemoteFlush / the migration drain
    # addressed the holder by it; the owner now carries the key (expert review 2026-10-15 #17), and
    # every issuer (HandoffJob, RemoteFlush, ShardMigration) uses the key, so the second name is dead.
    [Rebalancer.node_key()]
    |> Commands.pending_for()
    |> Enum.reject(&MapSet.member?(state.in_flight, &1.id))
  end

  # Consume a batch concurrently off the caller; returns how many executed. `nolink` +
  # a finite per-task timeout keep a crashing/wedged command from taking the batch down.
  defp run_batch([]), do: 0

  defp run_batch(commands) do
    @task_supervisor
    |> Task.Supervisor.async_stream_nolink(commands, &execute_if_pending/1,
      max_concurrency: concurrency(),
      timeout: task_timeout(),
      on_timeout: :kill_task
    )
    # Ordered results, so each outcome pairs with the command that produced it.
    |> Enum.zip(commands)
    |> Enum.reduce(0, fn
      {{:ok, _}, _cmd}, acc ->
        acc + 1

      {{:exit, reason}, cmd}, acc ->
        Logger.warning("command poller: a command crashed: #{inspect(reason)}")
        # expert review 2026-10-12 #34. A killed or crashed execute never reached its own
        # `complete/3`, so the row stayed `pending` and the next tick re-selected it: a live drain
        # re-ran every tick, and each run re-closed the MigrationGate. Mark it terminal here. The
        # guarded complete is a no-op if the execute did finish in the window.
        _ = complete(cmd, "failed", "did not finish: #{inspect(reason)}")
        acc
    end)
  rescue
    e ->
      Logger.warning("command poller tick failed: #{Exception.message(e)}")
      0
  catch
    :exit, reason ->
      Logger.warning("command poller tick exited: #{inspect(reason)}")
      0
  end

  # Execute only a command that is STILL pending (audit 2026-11-28 #12). The batch was read a moment
  # ago, and the issuer may have cancelled a command since (its await gave up, or a handoff reverted):
  # running it anyway drained a shard the issuer no longer wanted drained, and re-closed the
  # `MigrationGate` for it. One indexed read per command; the guarded `complete/3` afterwards stays the
  # last word on which terminal status wins.
  @doc false
  @spec execute_if_pending(Fathom.Rebalancer.Command.t()) :: term()
  def execute_if_pending(%{id: id} = cmd) do
    case Commands.get(id) do
      %{status: "pending"} -> execute(cmd)
      _already_terminal_or_gone -> :skipped
    end
  end

  # Drain releases the lease. Failure (busy / drain_failed) is terminal-for-this-command;
  # the orchestrator re-issues if it still wants the move.
  #
  # Defense-in-depth for #7: re-check the pin immediately before draining. If the shard has
  # no active pin (never pinned, or reverted → failed_at set), the handoff was abandoned and
  # the source is serving again — draining now would strand it. Skip (cancel) instead. This
  # covers the race where the poller picks up the drain between issue and cancel_pending.
  defp execute(%{command: "drain", shard_id: id} = cmd) do
    case Overrides.for_shard(id) do
      %{failed_at: nil} ->
        case Shards.drain(id, drain_ms()) do
          :ok ->
            complete(cmd, "done", "drained")

          {:error, reason} ->
            complete(cmd, "failed", "drain failed (#{inspect(reason)})")
        end

      _gone_or_reverted ->
        complete(cmd, "cancelled", "pin reverted; drain skipped")
    end
  end

  # A migration/revert on another node needs this node's coordinator to release the lease (expert
  # review 2026-10-10 #3). No pin to check: the migrator's own lease acquire is the fence.
  #
  # The drained shard must NOT re-open here before that acquire lands (expert review 2026-10-12
  # #23): the LB still routes the tenant to this node, and on a hot tenant the next request re-took
  # the lease every time, so the migration livelocked. `MigrationGate` refuses re-opens for the
  # whole drain, then for a short TTL from its completion (the migrator polls the command every
  # 200 ms, then acquires); a failed drain lifts it, since the shard keeps serving here.
  defp execute(%{command: "drain_for_migration", shard_id: raw_id} = cmd) do
    alias Fathom.Shards.MigrationGate

    # The gate is keyed like the Registry (canonical id), which `Shards.drain/2` also casts to.
    id =
      case Fathom.ShardId.cast(raw_id) do
        {:ok, canonical} -> canonical
        :error -> raw_id
      end

    MigrationGate.close(id, drain_ms() + @task_shutdown_grace_ms)

    case Shards.drain(id, drain_ms()) do
      :ok ->
        MigrationGate.close(id)
        complete(cmd, "done", "drained")

      {:error, reason} ->
        MigrationGate.open(id)
        complete(cmd, "failed", "drain failed (#{inspect(reason)})")
    end
  end

  # A non-disruptive force-flush asked by another node's export / fork / snapshot (expert review
  # 2026-10-12 #7). `remote: false` so a holder that changed in the meantime answers from what THIS
  # node has instead of bouncing the request back through the channel.
  defp execute(%{command: "flush", shard_id: id} = cmd) do
    case Shards.flush(id, remote: false) do
      :ok -> complete(cmd, "done", "flushed")
      {:error, reason} -> complete(cmd, "failed", "flush failed (#{inspect(reason)})")
    end
  end

  defp execute(%{command: other} = cmd) do
    complete(cmd, "failed", "unknown command #{inspect(other)}")
  end

  # Complete a command and emit its outcome (rebalancer telemetry): drain :failed is the
  # thrash signal at the executor (a wedged/busy source), :cancelled is the abandoned-pin
  # skip (#7). Emit AFTER the durable completion (review 2026-07-09 #8) — for consistency with
  # the other emit sites and so a buggy handler can never sit between the executor and the DB
  # write. (`:telemetry.execute` already isolates a raising/exiting handler from the caller, so
  # the emit can't abort the completion in EITHER order — but emit-after is the correct shape.)
  # Emits only when the completion APPLIED (expert review 2026-10-12 #34): a command already
  # terminal (cancelled by a revert, or completed by its own execute) has no new outcome to report.
  defp complete(cmd, status, detail) do
    case Commands.complete(cmd, status, detail) do
      {:ok, _} = ok ->
        :telemetry.execute([:fathom, :rebalancer, :command, :stop], %{count: 1}, %{
          command: cmd.command,
          outcome: outcome_atom(status)
        })

        ok

      other ->
        other
    end
  end

  defp outcome_atom("done"), do: :done
  defp outcome_atom("failed"), do: :failed
  defp outcome_atom("cancelled"), do: :cancelled
  defp outcome_atom(_), do: :other

  defp schedule, do: Process.send_after(self(), :poll, poll_ms())
  defp poll_ms, do: Application.get_env(:fathom, :command_poll_ms, @default_poll_ms)
  defp drain_ms, do: Application.get_env(:fathom, :command_drain_ms, @default_drain_ms)

  @doc """
  How long an issuer must wait for a `drain_for_migration` to be answered before it may treat the holder
  as absent: one poll interval to be picked up, then the poller's own worst case, `task_timeout/0`
  (audit 2026-11-28 #12, completed by audit 2026-11-30 #3). A command stays `pending` for its whole
  execution (there is no `running` status), so an issuer that gives up sooner cannot tell "not picked
  up" from "draining right now", and its give-up cancels a drain that is under way.

  `drain_ms` alone is NOT the worst case: `Shards.drain/2` returns only when the coordinator has EXITED,
  and its `terminate/2` (a lapse settle, the pool close, an in-flight flush settle, the drop flush) can
  take another ~30 s on a large dirty shard. `task_timeout/0` and `HandoffJob.drain_timeout/0` are
  sized for that (`drain_ms + 35 s`); this must be too.
  """
  # `number()`: the env-read terms are untyped, so dialyzer cannot rule out a float.
  @spec drain_await_ms() :: number()
  def drain_await_ms, do: poll_ms() + task_timeout()

  # Ordered above the drain worst-case (drain budget + shutdown grace) so a slow-but-succeeding
  # drain isn't killed; an explicit :command_task_timeout_ms wins (operator owns the ordering).
  @doc false
  @spec task_timeout() :: pos_integer()
  def task_timeout do
    Application.get_env(:fathom, :command_task_timeout_ms) || drain_ms() + @task_shutdown_grace_ms
  end

  defp concurrency,
    do: Application.get_env(:fathom, :command_poll_concurrency, @default_concurrency)
end
