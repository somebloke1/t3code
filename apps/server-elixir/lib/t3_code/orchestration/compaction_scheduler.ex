defmodule T3Code.Orchestration.CompactionScheduler do
  @moduledoc """
  Supervised reactive background compaction trigger, invalidation tracker, and
  periodic/on-demand idle compaction sweep coordinator over `Runtime.pubsub`
  and `Runtime.store`.
  """

  use GenServer

  alias T3Code.Contracts.Domain
  alias T3Code.Contracts.Domain.{StoredEvent, ThreadProjection}
  alias T3Code.Orchestration.{BackgroundCompaction, IdleCompaction, Store}

  @default_sweep_interval_ms 60_000

  defstruct [
    :pubsub,
    :store,
    :sweep_interval_ms,
    :sweep_timer_ref,
    :start_ratio,
    :min_context_tokens,
    :cache_ttl_ms,
    :lead_ms,
    compaction_opts: [],
    prepared: %{},
    sweep_count: 0,
    invalidated_count: 0,
    last_sweep_at: nil
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, init_opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, init_opts, if(name, do: [name: name], else: []))
  end

  @spec run_sweep(GenServer.server(), integer() | DateTime.t(), keyword()) :: {:ok, [map()]}
  def run_sweep(server, now_ms \\ DateTime.utc_now(), opts \\ []) do
    GenServer.call(server, {:run_sweep, now_ms, opts})
  end

  @spec get_prepared(GenServer.server(), String.t()) :: map() | nil
  def get_prepared(server, thread_id) when is_binary(thread_id) do
    GenServer.call(server, {:get_prepared, thread_id})
  end

  @spec status(GenServer.server()) :: map()
  def status(server) do
    GenServer.call(server, :status)
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    pubsub = Keyword.fetch!(opts, :pubsub)
    store = Keyword.fetch!(opts, :store)
    sweep_interval_ms = Keyword.get(opts, :sweep_interval_ms, @default_sweep_interval_ms)

    {:ok, _} = Registry.register(pubsub, :all, :compaction_scheduler)

    state = %__MODULE__{
      pubsub: pubsub,
      store: store,
      sweep_interval_ms: sweep_interval_ms,
      start_ratio: Keyword.get(opts, :start_ratio, BackgroundCompaction.start_ratio()),
      min_context_tokens:
        Keyword.get(opts, :min_context_tokens, IdleCompaction.default_min_context_tokens()),
      cache_ttl_ms: Keyword.get(opts, :cache_ttl_ms, IdleCompaction.default_cache_ttl_ms()),
      lead_ms: Keyword.get(opts, :lead_ms, IdleCompaction.lead_ms()),
      compaction_opts: Keyword.get(opts, :compaction_opts, [])
    }

    {:ok, schedule_sweep(state)}
  end

  @impl true
  def handle_call({:run_sweep, now_ms, extra_opts}, _from, state) do
    {plans, next_state} = do_sweep(state, now_ms, extra_opts)
    {:reply, {:ok, plans}, next_state}
  end

  def handle_call({:get_prepared, thread_id}, _from, state) do
    {:reply, Map.get(state.prepared, thread_id), state}
  end

  def handle_call(:status, _from, state) do
    reply = %{
      prepared_count: map_size(state.prepared),
      prepared_thread_ids: state.prepared |> Map.keys() |> Enum.sort(),
      sweep_count: state.sweep_count,
      invalidated_count: state.invalidated_count,
      last_sweep_at: state.last_sweep_at
    }

    {:reply, reply, state}
  end

  @impl true
  def handle_info({:t3_event, %StoredEvent{event: ev}}, state) when is_map(ev) do
    state =
      state
      |> invalidate_prepared(ev)
      |> maybe_trigger_background(ev)

    {:noreply, state}
  end

  def handle_info(:idle_sweep, state) do
    {_plans, next_state} = do_sweep(state, DateTime.utc_now(), [])
    {:noreply, schedule_sweep(%{next_state | sweep_timer_ref: nil})}
  end

  def handle_info(_other, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    if is_reference(state.sweep_timer_ref) do
      Process.cancel_timer(state.sweep_timer_ref)
    end

    :ok
  end

  # --- Internals ---

  defp invalidate_prepared(%{prepared: prepared} = state, _ev) when map_size(prepared) == 0 do
    state
  end

  defp invalidate_prepared(state, ev) do
    {kept, evicted} =
      Enum.reduce(state.prepared, {%{}, []}, fn {thread_id, entry}, {keep_acc, evict_acc} ->
        if BackgroundCompaction.invalidated_by_event?(entry.source, ev) do
          {keep_acc, [{thread_id, entry} | evict_acc]}
        else
          {Map.put(keep_acc, thread_id, entry), evict_acc}
        end
      end)

    Enum.each(evicted, fn {thread_id, entry} ->
      payload = %{
        thread_id: thread_id,
        source: entry.source,
        event_type: Map.get(ev, :type)
      }

      broadcast(state.pubsub, thread_id, {:t3_compaction_invalidated, payload})
    end)

    %{
      state
      | prepared: kept,
        invalidated_count: state.invalidated_count + length(evicted)
    }
  end

  defp maybe_trigger_background(state, %{type: :"run.updated", thread_id: thread_id} = ev)
       when is_binary(thread_id) do
    payload = Map.get(ev, :payload)
    status = if is_map(payload), do: Map.get(payload, :status), else: nil

    if status == :completed do
      case Store.get_projection(state.store, thread_id) do
        %ThreadProjection{} = proj ->
          pt = resolve_provider_thread(proj)
          bg_opts = background_opts(state)

          if BackgroundCompaction.should_trigger?(proj, pt, bg_opts) do
            prepared =
              proj
              |> BackgroundCompaction.prepare(pt, bg_opts)
              |> Map.put(:kind, :background)

            broadcast(state.pubsub, thread_id, {:t3_compaction_prepared, prepared})
            %{state | prepared: Map.put(state.prepared, thread_id, prepared)}
          else
            state
          end

        nil ->
          state
      end
    else
      state
    end
  end

  defp maybe_trigger_background(state, _ev), do: state

  defp do_sweep(state, now_ms, extra_opts) do
    projections = Store.list_projections(state.store)
    merged_opts = Keyword.merge(idle_opts(state), extra_opts)
    plans = IdleCompaction.sweep(projections, now_ms, merged_opts)

    tagged_plans =
      Enum.map(plans, fn plan ->
        Map.put(plan, :kind, :idle)
      end)

    next_prepared =
      Enum.reduce(tagged_plans, state.prepared, fn plan, acc ->
        broadcast(state.pubsub, plan.thread_id, {:t3_compaction_prepared, plan})
        Map.put(acc, plan.thread_id, plan)
      end)

    next_state = %{
      state
      | prepared: next_prepared,
        sweep_count: state.sweep_count + 1,
        last_sweep_at: normalize_datetime(now_ms)
    }

    {tagged_plans, next_state}
  end

  defp background_opts(state) do
    state.compaction_opts
    |> Keyword.put_new(:start_ratio, state.start_ratio)
  end

  defp idle_opts(state) do
    state.compaction_opts
    |> Keyword.put_new(:min_context_tokens, state.min_context_tokens)
    |> Keyword.put_new(:cache_ttl_ms, state.cache_ttl_ms)
    |> Keyword.put_new(:lead_ms, state.lead_ms)
  end

  defp resolve_provider_thread(%ThreadProjection{} = proj) do
    latest_run = Domain.latest_started_run(proj.runs)

    pt_id =
      (latest_run && latest_run.provider_thread_id) ||
        proj.thread.active_provider_thread_id

    pt_id && Enum.find(proj.provider_threads, &(&1.id == pt_id))
  end

  defp schedule_sweep(%{sweep_interval_ms: ms} = state) when is_integer(ms) and ms > 0 do
    ref = Process.send_after(self(), :idle_sweep, ms)
    %{state | sweep_timer_ref: ref}
  end

  defp schedule_sweep(state), do: state

  defp broadcast(pubsub, thread_id, msg) do
    Registry.dispatch(pubsub, :all, fn entries ->
      for {pid, _} <- entries, do: send(pid, msg)
    end)

    if is_binary(thread_id) do
      Registry.dispatch(pubsub, thread_id, fn entries ->
        for {pid, _} <- entries, do: send(pid, msg)
      end)
    end
  end

  defp normalize_datetime(%DateTime{} = dt), do: dt
  defp normalize_datetime(ms) when is_integer(ms), do: DateTime.from_unix!(ms, :millisecond)
  defp normalize_datetime(_), do: DateTime.utc_now()
end
