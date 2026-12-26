defmodule T3Code.ProviderTesting.ScriptedAdapter do
  @moduledoc """
  Deterministic scripted `T3Code.Provider.Adapter` implementation for testing
  orchestration loops, cross-provider handoffs, approvals, steering, interrupts,
  subagents, usage limits, rollback, and crash recovery.

  Mirrors the fake/scripted test adapters in `@t3tools/provider-testing` and
  `apps/server/src/orchestration-v2/Adapters/*Fake*.ts` (T3 Code v0.1.17).
  """

  @behaviour T3Code.Provider.Adapter

  alias T3Code.Contracts.Capabilities

  alias T3Code.Contracts.Domain.{
    ConversationMessage,
    PlanArtifact,
    ProviderRef,
    ProviderSession,
    ProviderThread,
    ProviderTurn,
    RuntimeRequest,
    Subagent,
    TurnItem
  }

  alias T3Code.Contracts.{Failure, Ids}
  alias T3Code.Provider.SelectionTransition

  defmodule Session do
    @moduledoc false
    use GenServer

    defstruct [
      :config,
      :provider_session_id,
      :instance_id,
      :driver,
      :event_sink_pid,
      :capabilities,
      threads: %{},
      active_turns: %{},
      pending_requests: %{}
    ]

    def start_link(opts) do
      GenServer.start_link(__MODULE__, opts)
    end

    @impl true
    def init(opts) do
      cfg = Keyword.fetch!(opts, :config)
      ps_id = Keyword.fetch!(opts, :provider_session_id)
      sink = Keyword.fetch!(opts, :event_sink_pid)

      state = %__MODULE__{
        config: cfg,
        provider_session_id: ps_id,
        instance_id: Map.fetch!(cfg, :instance_id),
        driver: Map.get(cfg, :driver, :scripted),
        event_sink_pid: sink,
        capabilities: Map.get(cfg, :capabilities, Capabilities.new())
      }

      notify_observer(state, {:session_opened, ps_id, self()})
      {:ok, state}
    end

    @impl true
    def handle_call({:ensure_thread, input}, _from, state) do
      now = DateTime.utc_now()
      pt_id = input.provider_thread_id
      native_id = "native_thr_#{pt_id}"

      pt = %ProviderThread{
        id: pt_id,
        provider_instance_id: state.instance_id,
        driver: state.driver,
        app_thread_id: input.app_thread_id,
        provider_session_id: state.provider_session_id,
        native_thread_ref: %ProviderRef{native_id: native_id, strength: :stable},
        status: :active,
        created_at: now,
        updated_at: now
      }

      notify_observer(state, {:ensure_thread, input})
      {:reply, {:ok, pt}, %{state | threads: Map.put(state.threads, pt_id, pt)}}
    end

    def handle_call({:resume_thread, input}, _from, state) do
      pt = %{
        input.provider_thread
        | provider_session_id: state.provider_session_id,
          updated_at: DateTime.utc_now()
      }

      notify_observer(state, {:resume_thread, input})
      {:reply, {:ok, pt}, %{state | threads: Map.put(state.threads, pt.id, pt)}}
    end

    def handle_call({:start_turn, input}, _from, state) do
      notify_observer(state, {:start_turn, input})
      thread_id = input.thread_id

      start_result =
        case Map.get(state.threads, input.provider_thread.id) do
          %ProviderThread{app_thread_id: ^thread_id} ->
            case Map.get(state.config, :start_turn_error) do
              nil -> :ok
              fun when is_function(fun, 1) -> fun.(input)
              err -> {:error, err}
            end

          _ ->
            {:error, :provider_thread_not_found}
        end

      case start_result do
        :ok ->
          send(self(), {:run_turn_script, input})

          {:reply, :ok,
           %{state | active_turns: Map.put(state.active_turns, input.provider_turn_id, input)}}

        {:error, _} = error ->
          {:reply, error, state}
      end
    end

    def handle_call({:steer_turn, input}, _from, state) do
      notify_observer(state, {:steer_turn, input})

      if state.capabilities.turns.supports_active_steering do
        emit(state, %{
          type: :"steer.updated",
          driver: state.driver,
          thread_id: input.thread_id,
          run_id: input.run_id,
          message_id: input.message.message_id,
          status: :completed
        })

        if turn_input = Map.get(state.active_turns, input.provider_turn_id) do
          if is_function(Map.get(state.config, :on_steer), 3) do
            state.config.on_steer.(state, turn_input, input)
          end
        end

        {:reply, :ok, state}
      else
        {:reply, {:error, :active_steering_not_supported}, state}
      end
    end

    def handle_call({:interrupt_turn, input}, _from, state) do
      notify_observer(state, {:interrupt_turn, input})

      case Map.get(state.active_turns, input.provider_turn_id) do
        nil ->
          {:reply, {:error, "turn is not active"}, state}

        turn_input ->
          case Map.get(input, :subagent) do
            %{id: sub_id} ->
              now = DateTime.utc_now()

              emit(state, %{
                type: :"subagent.updated",
                driver: state.driver,
                subagent: %Subagent{
                  id: sub_id,
                  thread_id: turn_input.thread_id,
                  run_id: turn_input.run_id,
                  title: "Subagent",
                  status: :interrupted,
                  completed_at: now,
                  updated_at: now
                }
              })

              {:reply, :ok, state}

            nil ->
              {:reply, :ok, stop_turn(state, turn_input, "Stopped by user.")}
          end
      end
    end

    def handle_call({:detach_thread, thread_id}, _from, state) do
      state =
        state.active_turns
        |> Map.values()
        |> Enum.filter(&(&1.thread_id == thread_id))
        |> Enum.reduce(state, fn input, acc ->
          stop_turn(acc, input, "Provider session detached.")
        end)

      threads =
        Map.reject(state.threads, fn {_id, thread} -> thread.app_thread_id == thread_id end)

      {:reply, :ok, %{state | threads: threads}}
    end

    def handle_call({:respond_to_runtime_request, input}, _from, state) do
      notify_observer(state, {:runtime_request_response, input})

      case Map.pop(state.pending_requests, input.request_id) do
        {nil, _} ->
          {:reply, :ok, state}

        {%{turn_input: turn_input, on_resolved: on_resolved}, rest} ->
          if is_function(on_resolved, 3) do
            on_resolved.(state, turn_input, input)
          else
            complete_turn_after_request(state, turn_input, input)
          end

          active =
            if is_function(on_resolved, 3) do
              state.active_turns
            else
              Map.delete(state.active_turns, turn_input.provider_turn_id)
            end

          {:reply, :ok, %{state | pending_requests: rest, active_turns: active}}
      end
    end

    def handle_call({:rollback_thread, input}, _from, state) do
      notify_observer(state, {:rollback_thread, input})

      if state.capabilities.checkpointing.provider_can_rollback_conversation do
        {:reply, {:ok, %{rolled_back_to_ordinal: input.target_turn_ordinal}}, state}
      else
        {:reply, {:error, :rollback_not_supported}, state}
      end
    end

    def handle_call({:fork_thread, input}, _from, state) do
      notify_observer(state, {:fork_thread, input})

      if state.capabilities.threads.can_fork_thread do
        now = DateTime.utc_now()

        pt = %ProviderThread{
          id: input.target_provider_thread_id,
          provider_instance_id: state.instance_id,
          driver: state.driver,
          app_thread_id: input.target_app_thread_id,
          provider_session_id: state.provider_session_id,
          native_thread_ref: %ProviderRef{
            native_id: "native_fork_#{input.target_provider_thread_id}"
          },
          status: :active,
          created_at: now,
          updated_at: now
        }

        {:reply, {:ok, pt}, %{state | threads: Map.put(state.threads, pt.id, pt)}}
      else
        {:reply, {:error, :fork_not_supported}, state}
      end
    end

    def handle_call({:emit_custom, event}, _from, state) do
      emit(state, event)
      {:reply, :ok, state}
    end

    def handle_call(:simulate_crash, _from, state) do
      {:stop, :simulated_provider_crash, :ok, state}
    end

    @impl true
    def handle_info({:trigger_crash, turn_id}, state) do
      if Map.has_key?(state.active_turns, turn_id) do
        {:stop, :simulated_provider_crash, state}
      else
        {:noreply, state}
      end
    end

    def handle_info({:run_turn_script, input}, state)
        when is_map_key(state.active_turns, input.provider_turn_id) do
      now = DateTime.utc_now()
      # Emit running provider_turn first
      emit(state, %{
        type: :"provider_turn.updated",
        driver: state.driver,
        thread_id: input.thread_id,
        provider_turn: %ProviderTurn{
          id: input.provider_turn_id,
          provider_thread_id: input.provider_thread.id,
          node_id: input.root_node_id,
          run_attempt_id: input.attempt_id,
          native_turn_ref: %ProviderRef{native_id: "native_turn_#{input.provider_turn_id}"},
          ordinal: input.run_ordinal,
          status: :running,
          started_at: now,
          model: input.model_selection.model
        }
      })

      behavior = resolve_turn_behavior(state.config, input)
      next_state = run_behavior(behavior, state, input, now)
      {:noreply, next_state}
    end

    def handle_info({:run_turn_script, _input}, state), do: {:noreply, state}

    defp stop_turn(state, input, reason) do
      turn_id = input.provider_turn_id

      emit(state, %{
        type: :"turn.terminal",
        driver: state.driver,
        thread_id: input.thread_id,
        provider_thread_id: input.provider_thread.id,
        provider_turn_id: turn_id,
        run_ordinal: input.run_ordinal,
        status: :interrupted,
        reason: reason,
        thread_disposition: :reusable
      })

      pending_requests =
        Map.reject(state.pending_requests, fn {_id, request} ->
          request.turn_input.provider_turn_id == turn_id
        end)

      %{
        state
        | active_turns: Map.delete(state.active_turns, turn_id),
          pending_requests: pending_requests
      }
    end

    defp resolve_turn_behavior(config, input) do
      case Map.get(config, :turn_handler) do
        fun when is_function(fun, 1) -> fun.(input)
        _ -> Map.get(config, :default_behavior, :echo)
      end
    end

    defp run_behavior(:echo, state, input, now) do
      handoff_prefix =
        case input.handoff_context do
          %{summary: s} when is_binary(s) and s != "" -> "[handoff] "
          _ -> ""
        end

      reply_text = "#{handoff_prefix}Reply from #{state.instance_id}: #{input.message.text}"
      msg_id = Ids.message_id()

      emit(state, %{
        type: :"message.updated",
        driver: state.driver,
        message: %ConversationMessage{
          id: msg_id,
          thread_id: input.thread_id,
          run_id: input.run_id,
          node_id: input.root_node_id,
          role: :assistant,
          text: reply_text,
          streaming: false,
          created_at: now,
          updated_at: now
        }
      })

      emit(state, %{
        type: :"turn.terminal",
        driver: state.driver,
        thread_id: input.thread_id,
        provider_thread_id: input.provider_thread.id,
        provider_turn_id: input.provider_turn_id,
        run_ordinal: input.run_ordinal,
        status: :completed,
        failure: nil,
        thread_disposition: :reusable
      })

      %{state | active_turns: Map.delete(state.active_turns, input.provider_turn_id)}
    end

    defp run_behavior({:stream_with_tool, opts}, state, input, now) do
      tool_id = Ids.turn_item_id()
      msg_id = Ids.message_id()
      tool_name = Keyword.get(opts, :tool_name, "shell")
      command = Keyword.get(opts, :command, "mix test")
      reply_text = Keyword.get(opts, :reply, "Completed tool execution.")

      # 1. Tool started
      emit(state, %{
        type: :"turn_item.updated",
        driver: state.driver,
        turn_item: %TurnItem{
          id: tool_id,
          thread_id: input.thread_id,
          run_id: input.run_id,
          node_id: input.root_node_id,
          provider_thread_id: input.provider_thread.id,
          provider_turn_id: input.provider_turn_id,
          type: :command_execution,
          ordinal: 10,
          status: :running,
          title: "#{tool_name}: #{command}",
          payload: %{command: command, output: ""},
          started_at: now,
          updated_at: now
        }
      })

      # 2. Ephemeral command output delta (unpersisted)
      emit(state, %{
        type: :"command_output.delta",
        driver: state.driver,
        thread_id: input.thread_id,
        item_id: tool_id,
        chunk: "Running tests...\n"
      })

      # 3. Tool completed
      emit(state, %{
        type: :"turn_item.updated",
        driver: state.driver,
        turn_item: %TurnItem{
          id: tool_id,
          thread_id: input.thread_id,
          run_id: input.run_id,
          node_id: input.root_node_id,
          provider_thread_id: input.provider_thread.id,
          provider_turn_id: input.provider_turn_id,
          type: :command_execution,
          ordinal: 10,
          status: :completed,
          title: "#{tool_name}: #{command}",
          payload: %{command: command, output: "Running tests...\nOK\n", exit_code: 0},
          started_at: now,
          completed_at: now,
          updated_at: now
        }
      })

      # 4. Plan update if requested
      if Keyword.get(opts, :emit_plan, false) do
        emit(state, %{
          type: :"plan.updated",
          driver: state.driver,
          plan: %PlanArtifact{
            id: Ids.plan_id(),
            thread_id: input.thread_id,
            run_id: input.run_id,
            node_id: input.root_node_id,
            kind: :proposed_plan,
            title: "Implementation Plan",
            markdown: "1. Build core\n2. Verify tests",
            status: :ready,
            updated_at: now
          }
        })
      end

      # 5. Stream assistant message chunks
      emit(state, %{
        type: :"message.updated",
        driver: state.driver,
        message: %ConversationMessage{
          id: msg_id,
          thread_id: input.thread_id,
          run_id: input.run_id,
          node_id: input.root_node_id,
          role: :assistant,
          text: String.slice(reply_text, 0, 5),
          streaming: true,
          created_at: now,
          updated_at: now
        }
      })

      emit(state, %{
        type: :"message.updated",
        driver: state.driver,
        message: %ConversationMessage{
          id: msg_id,
          thread_id: input.thread_id,
          run_id: input.run_id,
          node_id: input.root_node_id,
          role: :assistant,
          text: reply_text,
          streaming: false,
          created_at: now,
          updated_at: now
        }
      })

      # 6. Terminal completed
      emit(state, %{
        type: :"turn.terminal",
        driver: state.driver,
        thread_id: input.thread_id,
        provider_thread_id: input.provider_thread.id,
        provider_turn_id: input.provider_turn_id,
        run_ordinal: input.run_ordinal,
        status: :completed,
        failure: nil,
        thread_disposition: :reusable
      })

      %{state | active_turns: Map.delete(state.active_turns, input.provider_turn_id)}
    end

    defp run_behavior({:await_runtime_request, req_opts}, state, input, now) do
      req_id = Keyword.get(req_opts, :request_id) || Ids.runtime_request_id()
      kind = Keyword.get(req_opts, :kind, :command)
      prompt = Keyword.get(req_opts, :prompt, "Allow running command?")

      req = %RuntimeRequest{
        id: req_id,
        node_id: input.root_node_id,
        provider_turn_id: input.provider_turn_id,
        native_request_ref: %ProviderRef{native_id: "native_req_#{req_id}", strength: :ephemeral},
        kind: kind,
        status: :pending,
        response_capability: {:live, state.provider_session_id, [supports_feedback: true]},
        prompt: prompt,
        options:
          Keyword.get(req_opts, :options, [
            %{decision: :accept, label: "Allow"},
            %{decision: :decline, label: "Decline"}
          ]),
        questions: Keyword.get(req_opts, :questions, []),
        created_at: now
      }

      emit(state, %{
        type: :"runtime_request.updated",
        driver: state.driver,
        thread_id: input.thread_id,
        runtime_request: req
      })

      pending = %{turn_input: input, on_resolved: Keyword.get(req_opts, :on_resolved)}
      %{state | pending_requests: Map.put(state.pending_requests, req_id, pending)}
    end

    defp run_behavior({:hold_open, opts}, state, input, now) do
      if Keyword.get(opts, :open_tool, false) do
        emit(state, %{
          type: :"turn_item.updated",
          driver: state.driver,
          turn_item: %TurnItem{
            id: Ids.turn_item_id(),
            thread_id: input.thread_id,
            run_id: input.run_id,
            node_id: input.root_node_id,
            provider_thread_id: input.provider_thread.id,
            provider_turn_id: input.provider_turn_id,
            type: :command_execution,
            ordinal: 20,
            status: :running,
            title: "long running command",
            payload: %{command: "sleep 60"},
            started_at: now,
            updated_at: now
          }
        })
      end

      if Keyword.get(opts, :open_subagent, false) do
        emit(state, %{
          type: :"subagent.updated",
          driver: state.driver,
          subagent: %Subagent{
            id: Keyword.get(opts, :subagent_id, Ids.node_id()),
            thread_id: input.thread_id,
            run_id: input.run_id,
            parent_node_id: input.root_node_id,
            native_task_id: "native_sub_1",
            title: "Research subagent",
            status: :running,
            started_at: now,
            updated_at: now
          }
        })
      end

      if Keyword.get(opts, :open_request, false) do
        req_id = Keyword.get(opts, :request_id, Ids.runtime_request_id())

        emit(state, %{
          type: :"runtime_request.updated",
          driver: state.driver,
          thread_id: input.thread_id,
          runtime_request: %RuntimeRequest{
            id: req_id,
            node_id: input.root_node_id,
            provider_turn_id: input.provider_turn_id,
            native_request_ref: %ProviderRef{native_id: "native_req_#{req_id}"},
            kind: Keyword.get(opts, :request_kind, :command),
            status: :pending,
            response_capability: {:live, state.provider_session_id, []},
            prompt: "Pending approval",
            created_at: now
          }
        })
      end

      state
    end

    defp run_behavior({:fail, failure_attrs}, state, input, _now) do
      failure =
        case failure_attrs do
          %Failure.ProviderFailure{} = f -> f
          attrs -> Failure.new(attrs)
        end

      emit(state, %{
        type: :"turn.terminal",
        driver: state.driver,
        thread_id: input.thread_id,
        provider_thread_id: input.provider_thread.id,
        provider_turn_id: input.provider_turn_id,
        run_ordinal: input.run_ordinal,
        status: :failed,
        failure: failure,
        thread_disposition:
          Keyword.get(
            List.wrap(if(is_list(failure_attrs), do: failure_attrs, else: [])),
            :thread_disposition,
            :reusable
          )
      })

      %{state | active_turns: Map.delete(state.active_turns, input.provider_turn_id)}
    end

    defp run_behavior(:crash_mid_turn, state, input, now) do
      # Leave an open tool and subagent, then exit abnormally to test crash settlement!
      emit(state, %{
        type: :"turn_item.updated",
        driver: state.driver,
        turn_item: %TurnItem{
          id: Ids.turn_item_id(),
          thread_id: input.thread_id,
          run_id: input.run_id,
          node_id: input.root_node_id,
          provider_thread_id: input.provider_thread.id,
          provider_turn_id: input.provider_turn_id,
          type: :command_execution,
          ordinal: 30,
          status: :running,
          title: "crashing tool",
          started_at: now,
          updated_at: now
        }
      })

      Process.send_after(self(), {:trigger_crash, input.provider_turn_id}, 15)
      state
    end

    defp run_behavior(fun, state, input, now) when is_function(fun, 3) do
      fun.(state, input, now)
    end

    defp complete_turn_after_request(state, turn_input, response_input) do
      now = DateTime.utc_now()

      text =
        case response_input do
          %{decision: :decline} ->
            "Action declined by user."

          %{answers: answers} when is_map(answers) and map_size(answers) > 0 ->
            "Received answers: #{JSON.encode!(answers)}"

          %{decision: decision} ->
            "Approved (#{decision}) and completed."
        end

      emit(state, %{
        type: :"message.updated",
        driver: state.driver,
        message: %ConversationMessage{
          id: Ids.message_id(),
          thread_id: turn_input.thread_id,
          run_id: turn_input.run_id,
          node_id: turn_input.root_node_id,
          role: :assistant,
          text: text,
          streaming: false,
          created_at: now,
          updated_at: now
        }
      })

      emit(state, %{
        type: :"turn.terminal",
        driver: state.driver,
        thread_id: turn_input.thread_id,
        provider_thread_id: turn_input.provider_thread.id,
        provider_turn_id: turn_input.provider_turn_id,
        run_ordinal: turn_input.run_ordinal,
        status: :completed,
        failure: nil,
        thread_disposition: :reusable
      })
    end

    defp emit(state, event) do
      send(state.event_sink_pid, {:provider_event, state.provider_session_id, event})
    end

    defp notify_observer(%{config: %{observer: pid}}, msg) when is_pid(pid) do
      send(pid, {:scripted_adapter, msg})
    end

    defp notify_observer(_, _), do: :ok
  end

  # --- Provider.Adapter Callbacks ---

  @impl true
  def driver(config), do: Map.get(config, :driver, :scripted)

  @impl true
  def instance_id(config), do: Map.fetch!(config, :instance_id)

  @impl true
  def get_capabilities(config) do
    {:ok, Map.get(config, :capabilities, Capabilities.new())}
  end

  @impl true
  def plan_selection_transition(_config, input) do
    {:ok, SelectionTransition.turn_scoped(input)}
  end

  @impl true
  def open_session(config, input) do
    now = DateTime.utc_now()
    caps = Map.get(config, :capabilities, Capabilities.new())

    child_spec = %{
      id: {Session, input.provider_session_id},
      start:
        {Session, :start_link,
         [
           [
             config: config,
             provider_session_id: input.provider_session_id,
             event_sink_pid: input.event_sink_pid
           ]
         ]},
      restart: :temporary
    }

    start_result =
      case input.supervisor do
        nil ->
          Session.start_link(
            config: config,
            provider_session_id: input.provider_session_id,
            event_sink_pid: input.event_sink_pid
          )

        sup ->
          DynamicSupervisor.start_child(sup, child_spec)
      end

    with {:ok, pid} <- start_result do
      ps = %ProviderSession{
        id: input.provider_session_id,
        driver: driver(config),
        provider_instance_id: instance_id(config),
        status: :ready,
        capabilities: caps,
        startup_phase: Map.get(config, :initial_startup_phase),
        started_at: now,
        updated_at: now
      }

      {:ok, pid, ps}
    end
  end

  @impl true
  def ensure_thread(session_pid, input), do: GenServer.call(session_pid, {:ensure_thread, input})

  @impl true
  def resume_thread(session_pid, input), do: GenServer.call(session_pid, {:resume_thread, input})

  @impl true
  def start_turn(session_pid, input), do: GenServer.call(session_pid, {:start_turn, input})

  @impl true
  def steer_turn(session_pid, input), do: GenServer.call(session_pid, {:steer_turn, input})

  @impl true
  def interrupt_turn(session_pid, input),
    do: GenServer.call(session_pid, {:interrupt_turn, input})

  @impl true
  def detach_thread(session_pid, thread_id),
    do: GenServer.call(session_pid, {:detach_thread, thread_id})

  @impl true
  def respond_to_runtime_request(session_pid, input) do
    GenServer.call(session_pid, {:respond_to_runtime_request, input})
  end

  @impl true
  def rollback_thread(session_pid, input),
    do: GenServer.call(session_pid, {:rollback_thread, input})

  @impl true
  def fork_thread(session_pid, input), do: GenServer.call(session_pid, {:fork_thread, input})

  @impl true
  def close_session(session_pid) do
    if Process.alive?(session_pid), do: GenServer.stop(session_pid, :normal)
    :ok
  end
end
