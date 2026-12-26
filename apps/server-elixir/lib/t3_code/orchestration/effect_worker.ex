defmodule T3Code.Orchestration.EffectWorker do
  @moduledoc """
  Lane-scoped outbox effect worker mirroring
  `apps/server/src/orchestration-v2/EffectWorker.ts` in T3 Code v0.1.17.

  Each of the 4 lanes (`:control`, `:turns`, `:titles`, `:housekeeping`) runs in
  its own supervised worker process so a slow or wedged provider call on `:turns`
  cannot starve `:control` (Stop / Approval responses) or `:housekeeping`
  (checkpoints / cleanups).

  Supports:
  - Immediate event-driven wakeups (`wake/1`)
  - Configurable `max_attempts` (default 5) and retry backoff
  - Non-retryable `:"provider-turn.interrupt"` handling (matching `EffectWorker.ts`)
  - Final-attempt failure settlement for `:starting` runs (`fail_starting_run/4`)
  - Deterministic `run_once/1` and `drain/2` for tests and manual stepping
  """

  use GenServer

  alias T3Code.Contracts.Domain.OutboxEffect
  alias T3Code.Orchestration.{EffectExecutor, EffectOutbox, Store}

  @default_max_attempts 5
  @default_retry_base_ms 25
  @default_poll_ms 100

  defstruct [
    :lane,
    :worker_id,
    :store,
    :executor,
    :max_attempts,
    :retry_base_ms,
    :poll_ms,
    auto_run: true,
    timer_ref: nil
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    lane = Keyword.fetch!(opts, :lane)

    %{
      id: {__MODULE__, lane},
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      shutdown: 5_000,
      type: :worker
    }
  end

  @doc "Wakes the lane worker immediately to claim and execute pending effects."
  @spec wake(GenServer.server()) :: :ok
  def wake(worker) do
    GenServer.cast(worker, :wake)
  end

  @doc "Synchronously claims and executes at most one pending effect on this lane."
  @spec run_once(GenServer.server()) :: boolean()
  def run_once(worker) do
    GenServer.call(worker, :run_once, 30_000)
  end

  @doc "Synchronously drains all currently claimable effects on this lane up to `max_effects`."
  @spec drain(GenServer.server(), pos_integer()) :: non_neg_integer()
  def drain(worker, max_effects \\ 100) do
    GenServer.call(worker, {:drain, max_effects}, 30_000)
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    lane = Keyword.fetch!(opts, :lane)
    auto_run = Keyword.get(opts, :auto_run, true)
    poll_ms = Keyword.get(opts, :poll_ms, @default_poll_ms)

    state = %__MODULE__{
      lane: lane,
      worker_id: Keyword.get(opts, :worker_id, "t3_code:#{lane}:#{inspect(self())}"),
      store: Keyword.fetch!(opts, :store),
      executor: Keyword.fetch!(opts, :executor),
      max_attempts: max(1, Keyword.get(opts, :max_attempts, @default_max_attempts)),
      retry_base_ms: Keyword.get(opts, :retry_base_ms, @default_retry_base_ms),
      poll_ms: poll_ms,
      auto_run: auto_run
    }

    state = if auto_run, do: schedule_poll(state), else: state
    {:ok, state}
  end

  @impl true
  def handle_cast(:wake, %{auto_run: false} = state), do: {:noreply, state}

  def handle_cast(:wake, state) do
    _ = drain_loop(state, 50, 0)
    {:noreply, state}
  end

  @impl true
  def handle_call(:run_once, _from, state) do
    {:reply, execute_one(state), state}
  end

  def handle_call({:drain, max_effects}, _from, state) do
    {:reply, drain_loop(state, max_effects, 0), state}
  end

  @impl true
  def handle_info(:poll, state) do
    state = %{state | timer_ref: nil}
    _ = drain_loop(state, 50, 0)
    state = if state.auto_run, do: schedule_poll(state), else: state
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # --- Execution Loop ---

  defp drain_loop(_state, max_effects, count) when count >= max_effects, do: count

  defp drain_loop(state, max_effects, count) do
    if execute_one(state) do
      drain_loop(state, max_effects, count + 1)
    else
      count
    end
  end

  defp execute_one(state) do
    case Store.claim_next_effect(state.store, state.worker_id, lane: state.lane) do
      nil ->
        false

      %OutboxEffect{} = eff ->
        will_retry? = eff.attempt_count < state.max_attempts

        result =
          try do
            EffectExecutor.execute(state.executor, eff, will_retry: will_retry?)
          rescue
            e -> {:error, {:exception, Exception.message(e)}}
          catch
            kind, reason -> {:error, {kind, reason}}
          end

        settle_effect(state, eff, result, will_retry?)
        true
    end
  end

  defp settle_effect(state, %OutboxEffect{} = eff, :ok, _will_retry?) do
    if Store.succeed_effect(state.store, eff.id, state.worker_id) do
      wake_unblocked_lanes(state, eff.thread_id)
    end
  end

  defp settle_effect(state, %OutboxEffect{} = eff, {:error, reason}, will_retry?) do
    cond do
      EffectExecutor.non_retryable_control_failure?(eff.request.type, reason) ->
        if Store.succeed_effect(state.store, eff.id, state.worker_id) do
          wake_unblocked_lanes(state, eff.thread_id)
        end

      will_retry? ->
        delay_ms = state.retry_base_ms * trunc(:math.pow(2, max(0, eff.attempt_count - 1)))
        Store.retry_effect(state.store, eff.id, state.worker_id, inspect(reason), delay_ms)

      true ->
        if Store.fail_effect(state.store, eff.id, state.worker_id, inspect(reason)) do
          maybe_settle_failed_effect(state, eff, reason)
          wake_unblocked_lanes(state, eff.thread_id)
        end
    end
  end

  defp maybe_settle_failed_effect(
         state,
         %OutboxEffect{thread_id: thread_id, request: %{type: type, run_id: run_id}},
         reason
       )
       when type in [:"provider-turn.start", :"provider-turn.restart"] do
    EffectExecutor.fail_starting_run(state.executor, thread_id, run_id, reason)
  end

  defp maybe_settle_failed_effect(
         state,
         %OutboxEffect{
           thread_id: thread_id,
           request: %{type: :"checkpoint.capture", run_id: run_id}
         },
         reason
       ) do
    EffectExecutor.fail_checkpoint_capture(state.executor, thread_id, run_id, reason)
  end

  defp maybe_settle_failed_effect(_state, _eff, _reason), do: :ok

  defp wake_unblocked_lanes(
         %{executor: %{event_sink: %{effect_notifier: notifier}}} = state,
         thread_id
       )
       when is_function(notifier, 1) do
    pending_lanes =
      state.store
      |> Store.list_effects(thread_id: thread_id, status: :pending)
      |> EffectOutbox.lanes_for_effects()

    if pending_lanes != [] do
      notifier.(pending_lanes)
    end

    :ok
  end

  defp wake_unblocked_lanes(_state, _thread_id), do: :ok

  defp schedule_poll(%{timer_ref: ref} = state) when is_reference(ref), do: state

  defp schedule_poll(%{poll_ms: poll_ms} = state) do
    ref = Process.send_after(self(), :poll, poll_ms)
    %{state | timer_ref: ref}
  end
end
