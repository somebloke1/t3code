defmodule T3Code.Orchestration.CohortManager do
  @moduledoc """
  Supervised runtime owner for live `T3Code.Orchestration.DelegatedTaskCohorts`
  state, event recording, and post-transition PubSub fan-out.
  """

  use GenServer

  alias T3Code.Orchestration.{DelegatedTaskCohorts, Store}

  @default_max_events 10_000

  defstruct [
    :pubsub,
    :store,
    max_events: @default_max_events,
    cohort_state: nil,
    events: []
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, init_opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, init_opts, if(name, do: [name: name], else: []))
  end

  @doc """
  Executes a cohort command (`:create_cohort`, `:record_child_started`, or
  `:record_child_terminal`), persists the resulting events in memory, broadcasts
  `{:t3_delegated_cohort_event, ev}` on `pubsub`, and returns
  `{:ok, %{cohort: cohort, events: events}}`.
  """
  @spec dispatch(GenServer.server(), map(), keyword() | map()) ::
          {:ok,
           %{
             cohort: DelegatedTaskCohorts.cohort_state() | nil,
             events: [DelegatedTaskCohorts.event()]
           }}
          | {:error, term()}
  def dispatch(server, command, ctx \\ %{}) when is_map(command) do
    GenServer.call(server, {:dispatch, command, ctx})
  end

  @spec get_cohort(GenServer.server(), String.t()) :: DelegatedTaskCohorts.cohort_state() | nil
  def get_cohort(server, cohort_id) when is_binary(cohort_id) do
    GenServer.call(server, {:get_cohort, cohort_id})
  end

  @spec list_cohorts(GenServer.server(), keyword()) :: [DelegatedTaskCohorts.cohort_state()]
  def list_cohorts(server, opts \\ []) do
    GenServer.call(server, {:list_cohorts, opts})
  end

  @spec events(GenServer.server(), keyword()) :: [DelegatedTaskCohorts.event()]
  def events(server, opts \\ []) do
    GenServer.call(server, {:events, opts})
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    state = %__MODULE__{
      pubsub: Keyword.get(opts, :pubsub),
      store: Keyword.get(opts, :store),
      max_events: Keyword.get(opts, :max_events, @default_max_events),
      cohort_state: DelegatedTaskCohorts.new(),
      events: []
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:dispatch, command, ctx}, _from, state) do
    resolved_cmd = maybe_attach_parent_runtime_mode(command, state.store)

    case DelegatedTaskCohorts.decide(state.cohort_state, resolved_cmd, ctx) do
      {:ok, emitted} ->
        next_cohort_state =
          Enum.reduce(emitted, state.cohort_state, fn ev, acc ->
            DelegatedTaskCohorts.apply_event(acc, ev)
          end)

        next_events = append_bounded(state.events, emitted, state.max_events)
        cohort_id = Map.get(resolved_cmd, :cohort_id)
        cohort = cohort_id && DelegatedTaskCohorts.get_cohort(next_cohort_state, cohort_id)

        broadcast_events(state.pubsub, next_cohort_state, emitted)

        {:reply, {:ok, %{cohort: cohort, events: emitted}},
         %{state | cohort_state: next_cohort_state, events: next_events}}

      {:error, _} = err ->
        {:reply, err, state}
    end
  end

  def handle_call({:get_cohort, cohort_id}, _from, state) do
    {:reply, DelegatedTaskCohorts.get_cohort(state.cohort_state, cohort_id), state}
  end

  def handle_call({:list_cohorts, opts}, _from, state) do
    parent_filter = Keyword.get(opts, :parent_thread_id)

    cohorts =
      state.cohort_state.cohorts
      |> Map.values()
      |> then(fn list ->
        if is_binary(parent_filter) do
          Enum.filter(list, &(&1.parent_thread_id == parent_filter))
        else
          list
        end
      end)
      |> Enum.sort_by(& &1.cohort_id)

    {:reply, cohorts, state}
  end

  def handle_call({:events, opts}, _from, state) do
    cohort_filter = Keyword.get(opts, :cohort_id)

    filtered =
      if is_binary(cohort_filter) do
        Enum.filter(state.events, &(&1.cohort_id == cohort_filter))
      else
        state.events
      end

    {:reply, filtered, state}
  end

  # --- Internals ---

  defp maybe_attach_parent_runtime_mode(
         %{type: :create_cohort, parent_thread_id: parent_id} = cmd,
         store
       )
       when is_binary(parent_id) and not is_nil(store) do
    if Map.has_key?(cmd, :parent_runtime_mode) and not is_nil(Map.get(cmd, :parent_runtime_mode)) do
      cmd
    else
      case Store.get_projection(store, parent_id) do
        %{thread: %{runtime_mode: mode}} when not is_nil(mode) ->
          Map.put(cmd, :parent_runtime_mode, mode)

        _ ->
          cmd
      end
    end
  end

  defp maybe_attach_parent_runtime_mode(cmd, _store), do: cmd

  defp append_bounded(existing, [], _max), do: existing

  defp append_bounded(existing, emitted, max_events) do
    combined = existing ++ emitted
    excess = length(combined) - max_events
    if excess > 0, do: Enum.drop(combined, excess), else: combined
  end

  defp broadcast_events(nil, _cohort_state, _events), do: :ok
  defp broadcast_events(_pubsub, _cohort_state, []), do: :ok

  defp broadcast_events(pubsub, cohort_state, events) do
    Enum.each(events, fn ev ->
      msg = {:t3_delegated_cohort_event, ev}

      Registry.dispatch(pubsub, :all, fn entries ->
        for {pid, _} <- entries, do: send(pid, msg)
      end)

      parent_id =
        case DelegatedTaskCohorts.get_cohort(cohort_state, ev.cohort_id) do
          %{parent_thread_id: tid} when is_binary(tid) -> tid
          _ -> Map.get(ev.payload, :parent_thread_id)
        end

      if is_binary(parent_id) do
        Registry.dispatch(pubsub, parent_id, fn entries ->
          for {pid, _} <- entries, do: send(pid, msg)
        end)
      end
    end)
  end
end
