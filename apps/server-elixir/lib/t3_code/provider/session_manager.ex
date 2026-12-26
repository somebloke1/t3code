defmodule T3Code.Provider.SessionManager do
  @moduledoc """
  Supervises and routes live provider sessions across instances and threads,
  mirroring `ProviderSessionManager.ts` in T3 Code v0.1.17.

  Responsibilities:
  - Opens sessions via `AdapterRegistry` under a dedicated `DynamicSupervisor`.
  - Enforces strict instance & workspace environment-key isolation (`runtimePolicyEnvironmentKey`).
  - Reuses sessions across threads ONLY when the provider declares
    `capabilities.sessions.supports_multiple_provider_threads_per_session == true`.
  - Tracks thread attachments separately from native threads loaded into each session.
  - Monitors every session process; on unexpected crash/exit, notifies the
    configured `on_session_crashed` callback with terminal failure settlement for
    active runs owned by that session.
  - Routes `ProviderAdapterEvent`s emitted by adapters to `ProviderEventIngestor`.
  """

  use GenServer

  alias T3Code.Contracts.Capabilities
  alias T3Code.Contracts.Domain.{ProviderSession, ProviderThread}
  alias T3Code.Contracts.Ids
  alias T3Code.Contracts.RuntimePolicy
  alias T3Code.Provider.AdapterRegistry

  defmodule LiveSession do
    @moduledoc false
    @enforce_keys [
      :id,
      :instance_id,
      :driver,
      :module,
      :pid,
      :monitor_ref,
      :scope_key,
      :provider_session
    ]
    defstruct [
      :id,
      :instance_id,
      :driver,
      :module,
      :pid,
      :monitor_ref,
      :scope_key,
      :provider_session,
      thread_ids: MapSet.new(),
      loaded_thread_keys: %{},
      active_runs: %{}
    ]

    @type t :: %__MODULE__{}
  end

  defstruct [
    :registry,
    :session_supervisor,
    :on_provider_event,
    :on_session_crashed,
    sessions_by_id: %{},
    sessions_by_scope: %{},
    monitor_to_session_id: %{}
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @doc """
  Acquires an existing reusable live session or opens a new one for `(instance_id, thread_id, runtime_policy)`.
  """
  @spec acquire_session(GenServer.server(), String.t(), String.t(), RuntimePolicy.t()) ::
          {:ok, LiveSession.t()} | {:error, term()}
  def acquire_session(manager, instance_id, thread_id, %RuntimePolicy{} = policy) do
    GenServer.call(manager, {:acquire_session, instance_id, thread_id, policy})
  end

  @doc """
  Gets an active session by `provider_session_id`.
  """
  @spec get_session(GenServer.server(), String.t()) ::
          {:ok, LiveSession.t()} | {:error, :not_found}
  def get_session(manager, session_id) do
    GenServer.call(manager, {:get_session, session_id})
  end

  @doc "Checks whether this attachment has the requested native thread loaded."
  @spec thread_loaded?(LiveSession.t(), ProviderThread.t()) :: boolean()
  def thread_loaded?(%LiveSession{} = live, %ProviderThread{} = thread) do
    Map.get(live.loaded_thread_keys, thread.app_thread_id) == thread_key(thread)
  end

  @doc "Records a successful adapter ensure, resume, or fork."
  @spec mark_thread_loaded(GenServer.server(), String.t(), ProviderThread.t()) ::
          :ok | {:error, :provider_session_not_attached}
  def mark_thread_loaded(manager, session_id, %ProviderThread{} = thread) do
    GenServer.call(manager, {:mark_thread_loaded, session_id, thread})
  end

  @doc """
  Associates an active run and provider turn with their session so detach and
  process exit can settle the turn.
  """
  @spec track_active_run(GenServer.server(), String.t(), map()) :: :ok
  def track_active_run(manager, session_id, run_info) do
    GenServer.call(manager, {:track_active_run, session_id, run_info})
  end

  @spec untrack_active_run(GenServer.server(), String.t(), String.t(), keyword()) :: :ok
  def untrack_active_run(manager, session_id, provider_turn_id, opts \\ []) do
    GenServer.call(manager, {:untrack_active_run, session_id, provider_turn_id, opts})
  end

  @doc """
  Detaches a thread when `:thread_id` is supplied, closing the session after its
  last thread leaves. Without a thread ID, closes the entire session.
  """
  @spec detach(GenServer.server(), String.t(), keyword()) :: :ok | {:error, term()}
  def detach(manager, session_id, opts \\ []) do
    GenServer.call(manager, {:detach, session_id, opts})
  end

  @spec list_sessions(GenServer.server()) :: [LiveSession.t()]
  def list_sessions(manager) do
    GenServer.call(manager, :list_sessions)
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    {:ok,
     %__MODULE__{
       registry: Keyword.fetch!(opts, :registry),
       session_supervisor: Keyword.fetch!(opts, :session_supervisor),
       on_provider_event: Keyword.get(opts, :on_provider_event),
       on_session_crashed: Keyword.get(opts, :on_session_crashed)
     }}
  end

  @impl true
  def handle_call(
        {:acquire_session, instance_id, thread_id, %RuntimePolicy{} = policy},
        _from,
        state
      ) do
    with {:ok, entry} <- AdapterRegistry.get(state.registry, instance_id),
         :ok <- ensure_enabled(entry),
         {:ok, %Capabilities{} = caps} <- entry.module.get_capabilities(entry.config) do
      env_key = RuntimePolicy.environment_key(policy)
      multi_thread? = caps.sessions.supports_multiple_provider_threads_per_session

      scope_key =
        if multi_thread? do
          {instance_id, :shared, policy.cwd, env_key}
        else
          {instance_id, :thread, thread_id, policy.cwd, env_key}
        end

      case Map.get(state.sessions_by_scope, scope_key) do
        session_id when is_binary(session_id) ->
          case Map.get(state.sessions_by_id, session_id) do
            %LiveSession{} = live ->
              if Process.alive?(live.pid) do
                updated = %{live | thread_ids: MapSet.put(live.thread_ids, thread_id)}

                next_state = %{
                  state
                  | sessions_by_id: Map.put(state.sessions_by_id, session_id, updated)
                }

                {:reply, {:ok, updated}, next_state}
              else
                open_new_session(
                  entry,
                  caps,
                  scope_key,
                  thread_id,
                  policy,
                  drop_session(state, session_id)
                )
              end

            nil ->
              open_new_session(entry, caps, scope_key, thread_id, policy, state)
          end

        nil ->
          open_new_session(entry, caps, scope_key, thread_id, policy, state)
      end
    else
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:get_session, session_id}, _from, state) do
    case Map.get(state.sessions_by_id, session_id) do
      nil -> {:reply, {:error, :not_found}, state}
      live -> {:reply, {:ok, live}, state}
    end
  end

  def handle_call({:mark_thread_loaded, session_id, thread}, _from, state) do
    with %LiveSession{} = live <- Map.get(state.sessions_by_id, session_id),
         true <- MapSet.member?(live.thread_ids, thread.app_thread_id) do
      keys = Map.put(live.loaded_thread_keys, thread.app_thread_id, thread_key(thread))
      {:reply, :ok, put_live_session(state, %{live | loaded_thread_keys: keys})}
    else
      _ -> {:reply, {:error, :provider_session_not_attached}, state}
    end
  end

  def handle_call(
        {:track_active_run, session_id, %{provider_turn_id: turn_id} = info},
        _from,
        state
      ) do
    case Map.get(state.sessions_by_id, session_id) do
      nil ->
        {:reply, :ok, state}

      live ->
        updated = %{live | active_runs: Map.put(live.active_runs, turn_id, info)}

        {:reply, :ok, put_live_session(state, updated)}
    end
  end

  def handle_call({:untrack_active_run, session_id, turn_id, opts}, _from, state) do
    case Map.get(state.sessions_by_id, session_id) do
      nil ->
        {:reply, :ok, state}

      live ->
        {run, active_runs} = Map.pop(live.active_runs, turn_id)

        keys =
          if run && Keyword.get(opts, :forget_loaded, false) do
            Map.delete(live.loaded_thread_keys, run.thread_id)
          else
            live.loaded_thread_keys
          end

        {:reply, :ok,
         put_live_session(state, %{live | active_runs: active_runs, loaded_thread_keys: keys})}
    end
  end

  def handle_call({:detach, session_id, opts}, from, state) do
    case Map.get(state.sessions_by_id, session_id) do
      nil ->
        {:reply, :ok, state}

      %LiveSession{} = live ->
        case detach_session(
               state,
               live,
               Keyword.get(opts, :thread_id),
               Keyword.get(opts, :reason)
             ) do
          {:ok, next_state} ->
            # The adapter can send its terminal events before replying to the detach call.
            # Ingest those events before the executor records the closed attachment.
            send(self(), {:detach_finished, from})
            {:noreply, next_state}

          {:error, reason} ->
            {:reply, {:error, reason}, state}
        end
    end
  end

  def handle_call(:list_sessions, _from, state) do
    {:reply, Map.values(state.sessions_by_id), state}
  end

  @impl true
  def handle_info({:detach_finished, from}, state) do
    GenServer.reply(from, :ok)
    {:noreply, state}
  end

  def handle_info({:provider_event, session_id, event}, state) do
    # Untrack active run when terminal arrives so crash handler doesn't double-settle
    state =
      case event do
        %{type: :"turn.terminal", provider_turn_id: turn_id} ->
          case Map.get(state.sessions_by_id, session_id) do
            nil ->
              state

            live ->
              updated = %{live | active_runs: Map.delete(live.active_runs, turn_id)}
              put_live_session(state, updated)
          end

        _ ->
          state
      end

    if is_function(state.on_provider_event, 2) do
      state.on_provider_event.(session_id, event)
    end

    {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case Map.get(state.monitor_to_session_id, ref) do
      nil ->
        {:noreply, state}

      session_id ->
        live = Map.get(state.sessions_by_id, session_id)
        next_state = drop_session(state, session_id)

        if live && is_function(state.on_session_crashed, 2) do
          state.on_session_crashed.(live, reason)
        end

        {:noreply, next_state}
    end
  end

  def handle_info(_msg, state), do: {:noreply, state}

  defp ensure_enabled(%{enabled: true}), do: :ok
  defp ensure_enabled(%{instance_id: id}), do: {:error, {:provider_instance_disabled, id}}

  defp detach_session(state, live, nil, reason) do
    next_state = close_session(state, live)
    settle_closed_runs(live, live.active_runs, reason)
    {:ok, next_state}
  end

  defp detach_session(state, live, thread_id, reason) do
    if MapSet.member?(live.thread_ids, thread_id) do
      thread_ids = MapSet.delete(live.thread_ids, thread_id)

      {departing_runs, remaining_runs} =
        Map.split_with(live.active_runs, fn {_turn_id, run} -> run.thread_id == thread_id end)

      unload? = function_exported?(live.module, :detach_thread, 2)
      last_thread? = MapSet.size(thread_ids) == 0

      with :ok <- detach_provider_thread(live, thread_id, departing_runs, unload?, last_thread?) do
        if last_thread? do
          next_state = close_session(state, live)
          unless unload?, do: settle_closed_runs(live, departing_runs, reason)
          {:ok, next_state}
        else
          updated = %{
            live
            | thread_ids: thread_ids,
              loaded_thread_keys: Map.delete(live.loaded_thread_keys, thread_id),
              active_runs: remaining_runs
          }

          {:ok, put_live_session(state, updated)}
        end
      end
    else
      {:ok, state}
    end
  end

  defp detach_provider_thread(live, thread_id, _runs, true, _last_thread?) do
    live.module.detach_thread(live.pid, thread_id)
  catch
    :exit, reason -> {:error, reason}
  end

  defp detach_provider_thread(_live, _thread_id, _runs, false, true), do: :ok

  defp detach_provider_thread(live, thread_id, runs, false, false) do
    Enum.reduce_while(runs, :ok, fn {turn_id, run}, :ok ->
      input = %{
        thread_id: thread_id,
        provider_thread: run.provider_thread,
        provider_turn_id: turn_id,
        subagent: nil
      }

      case live.module.interrupt_turn(live.pid, input) do
        :ok -> {:cont, :ok}
        {:error, :turn_not_active} -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  catch
    :exit, reason -> {:error, reason}
  end

  defp settle_closed_runs(live, runs, reason) do
    for {turn_id, run} <- runs do
      event = %{
        type: :"turn.terminal",
        driver: live.driver,
        thread_id: run.thread_id,
        provider_thread_id: run.provider_thread_id,
        provider_turn_id: turn_id,
        run_ordinal: run.run_ordinal,
        status: :interrupted,
        reason: reason || "Provider session detached."
      }

      send(self(), {:provider_event, live.id, event})
    end
  end

  defp close_session(state, live) do
    Process.demonitor(live.monitor_ref, [:flush])

    if Process.alive?(live.pid) do
      try do
        live.module.close_session(live.pid)
      rescue
        _ -> :ok
      catch
        _, _ -> :ok
      end
    end

    drop_session(state, live.id)
  end

  defp put_live_session(state, %LiveSession{} = live) do
    %{state | sessions_by_id: Map.put(state.sessions_by_id, live.id, live)}
  end

  defp thread_key(thread) do
    native_id = thread.native_thread_ref && thread.native_thread_ref.native_id
    {thread.id, native_id}
  end

  defp open_new_session(entry, caps, scope_key, thread_id, policy, state) do
    session_id = Ids.provider_session_id()

    open_input = %{
      provider_session_id: session_id,
      instance_id: entry.instance_id,
      event_sink_pid: self(),
      runtime_policy: policy,
      cwd: policy.cwd,
      supervisor: state.session_supervisor
    }

    case entry.module.open_session(entry.config, open_input) do
      {:ok, pid, %ProviderSession{} = ps} ->
        mon = Process.monitor(pid)

        ps_with_caps = %{
          ps
          | id: session_id,
            capabilities: caps,
            provider_instance_id: entry.instance_id
        }

        live = %LiveSession{
          id: session_id,
          instance_id: entry.instance_id,
          driver: entry.driver,
          module: entry.module,
          pid: pid,
          monitor_ref: mon,
          scope_key: scope_key,
          provider_session: ps_with_caps,
          thread_ids: MapSet.new([thread_id]),
          active_runs: %{}
        }

        next_state = %{
          state
          | sessions_by_id: Map.put(state.sessions_by_id, session_id, live),
            sessions_by_scope: Map.put(state.sessions_by_scope, scope_key, session_id),
            monitor_to_session_id: Map.put(state.monitor_to_session_id, mon, session_id)
        }

        {:reply, {:ok, live}, next_state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  defp drop_session(state, session_id) do
    case Map.get(state.sessions_by_id, session_id) do
      nil ->
        state

      %LiveSession{scope_key: scope_key, monitor_ref: mon} ->
        %{
          state
          | sessions_by_id: Map.delete(state.sessions_by_id, session_id),
            sessions_by_scope: Map.delete(state.sessions_by_scope, scope_key),
            monitor_to_session_id: Map.delete(state.monitor_to_session_id, mon)
        }
    end
  end
end
