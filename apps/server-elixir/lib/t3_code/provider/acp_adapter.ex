defmodule T3Code.Provider.AcpAdapter do
  @moduledoc """
  Strict ACP (Agent Client Protocol) JSON-RPC 2.0 over stdio Erlang `Port`
  provider adapter mirroring `packages/provider-acp` in T3 Code v0.1.17.

  Follows T3 Code's strict ACP policy (`docs/internals/03_providers.md`):
  - Zero vendor-specific branches or private RPCs.
  - Exact `AcpProviderCapabilities` profile (`packages/provider-acp/src/server/capabilities.ts`).
  - Bidirectional newline-delimited JSON-RPC 2.0 over stdin/stdout:
    - Client -> Agent: `initialize`, `session/new`, `session/load`, `session/resume`, `session/prompt`, `session/cancel`
    - Agent -> Client notifications: `session/update` (`agent_message_chunk`, `agent_thought_chunk`,
      `tool_call`, `tool_call_update`, `plan`)
    - Agent -> Client requests: `session/request_permission`
  """

  @behaviour T3Code.Provider.Adapter

  alias T3Code.Contracts.{Capabilities, Failure, Ids, RuntimePolicy}

  alias T3Code.Contracts.Domain.{
    ConversationMessage,
    PlanArtifact,
    ProviderRef,
    ProviderSession,
    ProviderThread,
    ProviderTurn,
    RuntimeRequest,
    TurnItem
  }

  alias T3Code.Provider.{
    AcpClientPolicy,
    AcpElicitationForm,
    AcpSessionConfig,
    SelectionTransition
  }

  @spec capabilities() :: Capabilities.t()
  def capabilities do
    Capabilities.new(
      sessions: [
        supports_multiple_provider_threads_per_session: false,
        supports_model_switch_in_session: false,
        supports_provider_switching_via_handoff: true,
        supports_runtime_mode_switch_in_session: false,
        pending_requests_survive_restart: false
      ],
      threads: [
        can_create_empty_thread: true,
        can_read_thread_snapshot: false,
        can_rollback_thread: true,
        can_fork_thread: false,
        can_fork_from_turn: false,
        can_fork_from_subagent_thread: false,
        exposes_native_thread_id: true
      ],
      turns: [
        exposes_native_turn_id: false,
        emits_turn_started: true,
        emits_turn_completed: true,
        supports_interrupt: true,
        supports_native_resume: false,
        supports_active_steering: false,
        supports_steering_by_interrupt_restart: true,
        supports_queued_messages: true,
        terminal_status_quality: :strong
      ],
      streaming: [
        streams_assistant_text: true,
        streams_reasoning: true,
        streams_tool_output: true,
        streams_plan_text: false,
        emits_message_completed: true
      ],
      tools: [
        exposes_tool_item_ids: true,
        emits_tool_started: true,
        emits_tool_completed: true,
        emits_tool_output: true,
        supports_mcp_tools: false,
        supports_dynamic_tool_callbacks: false
      ],
      approvals: [
        supports_command_approval: true,
        supports_file_read_approval: true,
        supports_file_change_approval: true,
        supports_apply_patch_approval: false,
        approvals_have_native_request_ids: false,
        approval_callbacks_are_live_only: true,
        approvals_can_originate_from_subagents: false
      ],
      planning: [
        emits_plan_updated: true,
        emits_todo_list: true,
        emits_proposed_plan: false,
        supports_structured_questions: true,
        plan_deltas_have_item_ids: false
      ],
      subagents: [
        supports_subagents: false,
        exposes_subagent_thread_ids: false,
        emits_subagent_lifecycle: false,
        can_wait_for_subagents: false,
        can_close_subagents: false,
        can_fork_subagent_thread: false
      ],
      context: [
        accepts_system_context: false,
        accepts_developer_context: false,
        accepts_synthetic_user_context: true,
        can_generate_summaries: true,
        can_consume_handoff_summaries: true,
        supports_delta_handoff: true,
        supports_full_thread_handoff: true,
        max_recommended_handoff_chars: nil
      ],
      checkpointing: [
        app_can_checkpoint_filesystem: true,
        supports_nested_checkpoint_scopes: true,
        provider_can_rollback_conversation: false,
        provider_rollback_returns_snapshot: true,
        provider_can_read_conversation_snapshot: false
      ],
      runtime_policy: [enforcement: :client_boundary]
    )
  end

  defmodule Session do
    @moduledoc false
    use GenServer

    defstruct [
      :config,
      :provider_session_id,
      :instance_id,
      :driver,
      :event_sink_pid,
      :port,
      :cwd,
      :runtime_policy,
      :session_resume_method,
      :protocol_version,
      :agent_info,
      :agent_capabilities,
      next_rpc_id: 1,
      line_buffer: "",
      pending_rpc: %{},
      threads_by_acp_id: %{},
      active_session_id: nil,
      config_options_by_session: %{},
      mode_state_by_session: %{},
      active_turn: nil,
      assistant_msg: nil,
      reasoning_item: nil,
      tool_ordinals: %{},
      tracked_tools: %{},
      next_item_ordinal: 1,
      next_elicitation_ordinal: 1,
      pending_permission_requests: %{},
      pending_elicitation_requests: %{},
      client_policy_grants: %AcpClientPolicy.Grants{}
    ]

    def start_link(opts) do
      GenServer.start_link(__MODULE__, opts)
    end

    @impl true
    def init(opts) do
      cfg = Keyword.fetch!(opts, :config)
      ps_id = Keyword.fetch!(opts, :provider_session_id)
      sink = Keyword.fetch!(opts, :event_sink_pid)
      policy = Keyword.fetch!(opts, :runtime_policy)
      cwd = Keyword.get(opts, :cwd) || Map.get(cfg, :cwd)

      executable =
        cfg
        |> Map.fetch!(:command)
        |> resolve_executable()

      case executable do
        nil ->
          {:stop, {:acp_executable_not_found, Map.fetch!(cfg, :command)}}

        exe_path ->
          args = Map.get(cfg, :args, [])

          env =
            cfg
            |> Map.get(:env, %{})
            |> Map.merge(RuntimePolicy.plain_environment(policy))
            |> Enum.map(fn {k, v} ->
              {String.to_charlist(to_string(k)), String.to_charlist(to_string(v))}
            end)

          port_opts =
            [
              :binary,
              :exit_status,
              :use_stdio,
              {:line, 1_048_576},
              {:args, args}
            ] ++
              if(env != [], do: [{:env, env}], else: []) ++
              if(is_binary(cwd) and cwd != "", do: [{:cd, cwd}], else: [])

          port = Port.open({:spawn_executable, exe_path}, port_opts)

          state = %__MODULE__{
            config: cfg,
            provider_session_id: ps_id,
            instance_id: Map.fetch!(cfg, :instance_id),
            driver: Map.get(cfg, :driver, :acp),
            event_sink_pid: sink,
            port: port,
            cwd: cwd,
            runtime_policy: policy,
            client_policy_grants: AcpClientPolicy.Grants.new()
          }

          {:ok, state}
      end
    end

    @impl true
    def handle_call(:initialize, from, state) do
      params = %{
        "protocolVersion" => 1,
        "clientCapabilities" => %{},
        "clientInfo" => %{"name" => "t3_code_elixir", "version" => "0.1.17"}
      }

      send_rpc_request(state, "initialize", params, {:initialize, from})
    end

    def handle_call({:ensure_thread, input}, from, state) do
      params = %{
        "cwd" => input.runtime_policy.cwd || state.cwd || File.cwd!(),
        "mcpServers" => []
      }

      send_rpc_request(state, "session/new", params, {:ensure_thread, from, input})
    end

    def handle_call({:resume_thread, input}, from, state) do
      native_id =
        input.provider_thread.native_thread_ref &&
          input.provider_thread.native_thread_ref.native_id

      cond do
        is_binary(native_id) and state.active_session_id == native_id ->
          {:reply,
           {:ok, %{input.provider_thread | provider_session_id: state.provider_session_id}},
           state}

        is_binary(native_id) and is_binary(state.session_resume_method) ->
          params = %{
            "sessionId" => native_id,
            "cwd" =>
              (input[:runtime_policy] && input[:runtime_policy].cwd) || state.cwd || File.cwd!(),
            "mcpServers" => []
          }

          send_rpc_request(
            state,
            state.session_resume_method,
            params,
            {:resume_thread, from, input}
          )

        true ->
          {:reply, {:error, :native_thread_unavailable}, state}
      end
    end

    def handle_call({:fork_thread, input}, from, state) do
      source_native_id =
        input.source_provider_thread.native_thread_ref &&
          input.source_provider_thread.native_thread_ref.native_id

      if is_binary(source_native_id) do
        params = %{
          "sessionId" => source_native_id,
          "cwd" =>
            (input[:runtime_policy] && input[:runtime_policy].cwd) || state.cwd || File.cwd!(),
          "mcpServers" => []
        }

        send_rpc_request(state, "session/fork", params, {:fork_thread, from, input})
      else
        {:reply, {:error, :missing_source_native_session_id}, state}
      end
    end

    def handle_call({:set_config_option, acp_session_id, option_id, value}, from, state) do
      target_session_id = acp_session_id || state.active_session_id

      cond do
        not is_binary(target_session_id) ->
          {:reply, {:error, :no_active_session}, state}

        option_id == AcpSessionConfig.session_mode_option_id() ->
          mode_id = AcpSessionConfig.decode_choice_value(to_string(value))
          params = %{"sessionId" => target_session_id, "modeId" => mode_id}

          send_rpc_request(
            state,
            "session/set_mode",
            params,
            {:set_mode, from, target_session_id, mode_id}
          )

        true ->
          decoded_value =
            if is_binary(value), do: AcpSessionConfig.decode_choice_value(value), else: value

          params = %{
            "sessionId" => target_session_id,
            "configId" => option_id,
            "value" => decoded_value
          }

          send_rpc_request(
            state,
            "session/set_config_option",
            params,
            {:set_config_option, from, target_session_id}
          )
      end
    end

    def handle_call({:set_mode, acp_session_id, mode_id}, from, state) do
      target_session_id = acp_session_id || state.active_session_id

      if is_binary(target_session_id) do
        params = %{"sessionId" => target_session_id, "modeId" => mode_id}

        send_rpc_request(
          state,
          "session/set_mode",
          params,
          {:set_mode, from, target_session_id, mode_id}
        )
      else
        {:reply, {:error, :no_active_session}, state}
      end
    end

    def handle_call({:session_option_descriptors, acp_session_id}, _from, state) do
      target_session_id = acp_session_id || state.active_session_id

      descriptors =
        if is_binary(target_session_id) do
          AcpSessionConfig.provider_option_descriptors(%{
            config_options: Map.get(state.config_options_by_session, target_session_id),
            mode_state: Map.get(state.mode_state_by_session, target_session_id)
          })
        else
          []
        end

      {:reply, descriptors, state}
    end

    def handle_call({:start_turn, input}, _from, state) do
      now = DateTime.utc_now()
      acp_session_id = input.provider_thread.native_thread_ref.native_id

      prompt_text =
        case input.handoff_context do
          %{summary: summary} when is_binary(summary) and summary != "" ->
            "Conversation context:\n#{summary}\n\nUser request:\n#{input.message.text}"

          _ ->
            input.message.text
        end

      emit(state, %{
        type: :"provider_turn.updated",
        driver: state.driver,
        thread_id: input.thread_id,
        provider_turn: %ProviderTurn{
          id: input.provider_turn_id,
          provider_thread_id: input.provider_thread.id,
          node_id: input.root_node_id,
          run_attempt_id: input.attempt_id,
          ordinal: input.run_ordinal,
          status: :running,
          started_at: now,
          model: input.model_selection.model
        }
      })

      params = %{
        "sessionId" => acp_session_id,
        "prompt" => [%{"type" => "text", "text" => prompt_text}]
      }

      {:noreply, next_state} =
        send_rpc_request(state, "session/prompt", params, {:prompt_turn, input})

      next_state = %{
        next_state
        | active_session_id: acp_session_id || next_state.active_session_id,
          active_turn: input,
          runtime_policy: Map.get(input, :runtime_policy) || next_state.runtime_policy,
          assistant_msg: nil,
          reasoning_item: nil,
          tool_ordinals: %{},
          tracked_tools: %{},
          next_item_ordinal: 1
      }

      {:reply, :ok, next_state}
    end

    def handle_call({:interrupt_turn, input}, _from, state) do
      acp_session_id =
        input.provider_thread.native_thread_ref &&
          input.provider_thread.native_thread_ref.native_id

      if is_binary(acp_session_id) do
        send_rpc_notification(state, "session/cancel", %{"sessionId" => acp_session_id})
      end

      {:reply, :ok, state}
    end

    def handle_call({:respond_to_runtime_request, input}, _from, state) do
      case Map.pop(state.pending_permission_requests, input.request_id) do
        {%{rpc_id: rpc_id, options: options} = pending, rest} ->
          grants =
            if input.decision in [:accept, :accept_for_session] do
              scope = if(input.decision == :accept_for_session, do: :session, else: :turn)

              AcpClientPolicy.Grants.record_approval(state.client_policy_grants, %{
                tool_kind: Map.get(pending, :tool_kind),
                scope: scope,
                turn_key: Map.get(pending, :turn_key)
              })
            else
              state.client_policy_grants
            end

          result = build_permission_outcome(input.decision, options)
          send_rpc_response(state, rpc_id, result)

          {:reply, :ok,
           %{state | pending_permission_requests: rest, client_policy_grants: grants}}

        {nil, _} ->
          case Map.pop(state.pending_elicitation_requests, input.request_id) do
            {%{rpc_id: rpc_id, respond: respond_fn}, rest} ->
              response =
                case Map.get(input, :decision) do
                  :decline ->
                    %{"action" => "decline"}

                  :cancel ->
                    %{"action" => "cancel"}

                  _ ->
                    respond_fn.(Map.get(input, :answers))
                end

              send_rpc_response(state, rpc_id, response)
              {:reply, :ok, %{state | pending_elicitation_requests: rest}}

            {nil, _} ->
              {:reply, :ok, state}
          end
      end
    end

    def handle_call(:client_policy_grants, _from, state) do
      {:reply, state.client_policy_grants, state}
    end

    def handle_call(:session_info, _from, state) do
      os_pid =
        case Port.info(state.port, :os_pid) do
          {:os_pid, pid} -> pid
          _ -> nil
        end

      info = %{
        os_pid: os_pid,
        protocol_version: state.protocol_version,
        agent_info: state.agent_info,
        agent_capabilities: state.agent_capabilities,
        session_resume_method: state.session_resume_method,
        active_session_id: state.active_session_id,
        thread_ids: Map.keys(state.threads_by_acp_id)
      }

      {:reply, {:ok, info}, state}
    end

    def handle_call({:close_thread, acp_session_id}, from, state) do
      supports_native_close? =
        is_map(state.agent_capabilities) and
          is_map(get_in(state.agent_capabilities, ["sessionCapabilities", "close"]))

      if supports_native_close? do
        send_rpc_request(
          state,
          "session/close",
          %{"sessionId" => acp_session_id},
          {:close_thread, from, acp_session_id}
        )
      else
        {:reply, :ok, drop_closed_thread(state, acp_session_id)}
      end
    end

    @impl true
    def handle_info({port, {:data, {:noeol, chunk}}}, %{port: port} = state) do
      {:noreply, %{state | line_buffer: state.line_buffer <> chunk}}
    end

    def handle_info({port, {:data, {:eol, chunk}}}, %{port: port} = state) do
      line = state.line_buffer <> chunk
      state = %{state | line_buffer: ""}
      next_state = handle_json_line(String.trim(line), state)
      {:noreply, next_state}
    end

    def handle_info({port, {:exit_status, status}}, %{port: port} = state) do
      # Fail any pending synchronous RPC callers and stop abnormally so SessionManager settles active turns!
      Enum.each(state.pending_rpc, fn
        {_id, {:initialize, from}} ->
          GenServer.reply(from, {:error, {:acp_exited, status}})

        {_id, {:ensure_thread, from, _}} ->
          GenServer.reply(from, {:error, {:acp_exited, status}})

        {_id, {:resume_thread, from, _}} ->
          GenServer.reply(from, {:error, {:acp_exited, status}})

        {_id, {:fork_thread, from, _}} ->
          GenServer.reply(from, {:error, {:acp_exited, status}})

        {_id, {:set_config_option, from, _}} ->
          GenServer.reply(from, {:error, {:acp_exited, status}})

        {_id, {:set_mode, from, _, _}} ->
          GenServer.reply(from, {:error, {:acp_exited, status}})

        {_id, {:close_thread, from, _}} ->
          GenServer.reply(from, {:error, {:acp_exited, status}})

        _ ->
          :ok
      end)

      if status == 0 and is_nil(state.active_turn) do
        {:stop, :normal, state}
      else
        {:stop, {:acp_process_exited, status}, state}
      end
    end

    def handle_info(_msg, state), do: {:noreply, state}

    @impl true
    def terminate(_reason, %{port: port}) when is_port(port) do
      if Port.info(port) != nil, do: Port.close(port)
      :ok
    end

    def terminate(_reason, _state), do: :ok

    # --- JSON-RPC Framing ---

    defp handle_json_line("", state), do: state

    defp handle_json_line(line, state) do
      case JSON.decode(line) do
        {:ok, %{"id" => id, "method" => method} = msg} when not is_nil(id) ->
          handle_agent_request(id, method, Map.get(msg, "params", %{}), state)

        {:ok, %{"method" => method} = msg} ->
          handle_agent_notification(method, Map.get(msg, "params", %{}), state)

        {:ok, %{"id" => id} = msg} ->
          handle_rpc_response(id, msg, state)

        _ ->
          state
      end
    end

    defp handle_rpc_response(id, msg, state) do
      case Map.pop(state.pending_rpc, id) do
        {nil, _} ->
          state

        {pending, rest} ->
          state = %{state | pending_rpc: rest}

          case msg do
            %{"error" => err} ->
              handle_rpc_error(pending, err, state)

            %{"result" => result} ->
              handle_rpc_ok(pending, result, state)

            _ ->
              handle_rpc_ok(pending, %{}, state)
          end
      end
    end

    defp handle_rpc_ok({:initialize, from}, result, state) do
      method =
        case Map.get(result, "agentCapabilities") do
          %{"loadSession" => true} ->
            "session/load"

          %{"sessionCapabilities" => %{"resume" => resume}} when is_map(resume) ->
            "session/resume"

          _ ->
            nil
        end

      GenServer.reply(from, {:ok, result})

      %{
        state
        | session_resume_method: method,
          protocol_version: Map.get(result, "protocolVersion"),
          agent_info: Map.get(result, "agentInfo"),
          agent_capabilities: Map.get(result, "agentCapabilities")
      }
    end

    defp handle_rpc_ok({:ensure_thread, from, input}, result, state) do
      now = DateTime.utc_now()
      acp_session_id = Map.get(result, "sessionId") || Ids.new("acp_ses")

      pt = %ProviderThread{
        id: input.provider_thread_id,
        provider_instance_id: state.instance_id,
        driver: state.driver,
        app_thread_id: input.app_thread_id,
        provider_session_id: state.provider_session_id,
        native_thread_ref: %ProviderRef{native_id: acp_session_id, strength: :stable},
        status: :active,
        created_at: now,
        updated_at: now
      }

      GenServer.reply(from, {:ok, pt})

      state
      |> record_session_setup_config(acp_session_id, result)
      |> Map.put(:active_session_id, acp_session_id)
      |> Map.put(:threads_by_acp_id, Map.put(state.threads_by_acp_id, acp_session_id, pt))
    end

    defp handle_rpc_ok({:resume_thread, from, input}, result, state) do
      pt = %{
        input.provider_thread
        | provider_session_id: state.provider_session_id,
          updated_at: DateTime.utc_now()
      }

      acp_id = pt.native_thread_ref && pt.native_thread_ref.native_id
      GenServer.reply(from, {:ok, pt})

      if is_binary(acp_id) do
        state
        |> record_session_setup_config(acp_id, result)
        |> Map.put(:active_session_id, acp_id)
        |> Map.put(:threads_by_acp_id, Map.put(state.threads_by_acp_id, acp_id, pt))
      else
        state
      end
    end

    defp handle_rpc_ok({:fork_thread, from, input}, result, state) do
      now = DateTime.utc_now()
      acp_session_id = Map.get(result, "sessionId") || Ids.new("acp_ses")

      pt = %ProviderThread{
        id: input.target_provider_thread_id,
        provider_instance_id: state.instance_id,
        driver: state.driver,
        app_thread_id: input.target_app_thread_id,
        provider_session_id: state.provider_session_id,
        native_thread_ref: %ProviderRef{native_id: acp_session_id, strength: :stable},
        status: :active,
        created_at: now,
        updated_at: now
      }

      GenServer.reply(from, {:ok, pt})

      state
      |> record_session_setup_config(acp_session_id, result)
      |> Map.put(:active_session_id, acp_session_id)
      |> Map.put(:threads_by_acp_id, Map.put(state.threads_by_acp_id, acp_session_id, pt))
    end

    defp handle_rpc_ok({:set_config_option, from, acp_session_id}, result, state) do
      next_state = record_session_setup_config(state, acp_session_id, result)
      GenServer.reply(from, {:ok, result})
      next_state
    end

    defp handle_rpc_ok({:set_mode, from, acp_session_id, mode_id}, result, state) do
      next_state =
        case Map.get(state.mode_state_by_session, acp_session_id) do
          %{available_modes: _} = ms ->
            %{
              state
              | mode_state_by_session:
                  Map.put(state.mode_state_by_session, acp_session_id, %{
                    ms
                    | current_mode_id: mode_id
                  })
            }

          nil ->
            state
        end

      next_state = record_session_setup_config(next_state, acp_session_id, result)
      GenServer.reply(from, {:ok, result})
      next_state
    end

    defp handle_rpc_ok({:close_thread, from, acp_session_id}, _result, state) do
      GenServer.reply(from, :ok)
      drop_closed_thread(state, acp_session_id)
    end

    defp handle_rpc_ok({:prompt_turn, turn_input}, result, state) do
      stop_reason = Map.get(result, "stopReason", "end_turn")

      status =
        case stop_reason do
          "cancelled" -> :interrupted
          "refusal" -> :completed
          _ -> :completed
        end

      # Finalize streaming assistant message if open
      if msg = state.assistant_msg do
        emit(state, %{
          type: :"message.updated",
          driver: state.driver,
          message: %{msg | streaming: false, updated_at: DateTime.utc_now()}
        })
      end

      emit(state, %{
        type: :"turn.terminal",
        driver: state.driver,
        thread_id: turn_input.thread_id,
        provider_thread_id: turn_input.provider_thread.id,
        provider_turn_id: turn_input.provider_turn_id,
        run_ordinal: turn_input.run_ordinal,
        status: status,
        failure: nil,
        reason: if(status == :interrupted, do: "Stopped by user.", else: nil),
        thread_disposition: :reusable
      })

      %{
        state
        | active_turn: nil,
          assistant_msg: nil,
          reasoning_item: nil,
          tool_ordinals: %{},
          tracked_tools: %{}
      }
    end

    defp record_session_setup_config(state, acp_session_id, result) when is_map(result) do
      config_options =
        case Map.get(result, "configOptions") do
          opts when is_list(opts) ->
            Map.put(state.config_options_by_session, acp_session_id, opts)

          _ ->
            state.config_options_by_session
        end

      mode_state =
        case AcpSessionConfig.parse_session_mode_state(result) do
          nil -> state.mode_state_by_session
          parsed -> Map.put(state.mode_state_by_session, acp_session_id, parsed)
        end

      %{
        state
        | config_options_by_session: config_options,
          mode_state_by_session: mode_state
      }
    end

    defp record_session_setup_config(state, _acp_session_id, _result), do: state

    defp handle_rpc_error({:initialize, from}, err, state) do
      GenServer.reply(from, {:error, err})
      state
    end

    defp handle_rpc_error({:ensure_thread, from, _input}, err, state) do
      GenServer.reply(from, {:error, err})
      state
    end

    defp handle_rpc_error({:resume_thread, from, _input}, err, state) do
      GenServer.reply(from, {:error, map_unavailable_thread_error(err)})
      state
    end

    defp handle_rpc_error({:fork_thread, from, _input}, err, state) do
      GenServer.reply(from, {:error, map_unavailable_thread_error(err)})
      state
    end

    defp handle_rpc_error({:set_config_option, from, _acp_session_id}, err, state) do
      GenServer.reply(from, {:error, err})
      state
    end

    defp handle_rpc_error({:set_mode, from, _acp_session_id, _mode_id}, err, state) do
      GenServer.reply(from, {:error, err})
      state
    end

    defp handle_rpc_error({:close_thread, from, _acp_session_id}, err, state) do
      GenServer.reply(from, {:error, err})
      state
    end

    defp handle_rpc_error({:prompt_turn, turn_input}, err, state) do
      message = Map.get(err, "message") || inspect(err)
      code = if(is_integer(err["code"]), do: Integer.to_string(err["code"]), else: err["code"])
      failure = Failure.classify(message, code: code)

      emit(state, %{
        type: :"turn.terminal",
        driver: state.driver,
        thread_id: turn_input.thread_id,
        provider_thread_id: turn_input.provider_thread.id,
        provider_turn_id: turn_input.provider_turn_id,
        run_ordinal: turn_input.run_ordinal,
        status: :failed,
        failure: failure,
        thread_disposition: :reusable
      })

      %{
        state
        | active_turn: nil,
          assistant_msg: nil,
          reasoning_item: nil,
          tool_ordinals: %{},
          tracked_tools: %{}
      }
    end

    defp handle_agent_notification("session/update", params, state) do
      update = Map.get(params, "update", %{})
      notif_session_id = Map.get(params, "sessionId")

      case Map.get(update, "sessionUpdate") do
        "config_option_update" ->
          if is_binary(notif_session_id) do
            record_session_setup_config(state, notif_session_id, update)
          else
            state
          end

        "current_mode_update" ->
          mode_id = Map.get(update, "currentModeId") || Map.get(update, "modeId")

          if is_binary(notif_session_id) and is_binary(mode_id) do
            case Map.get(state.mode_state_by_session, notif_session_id) do
              %{available_modes: _} = ms ->
                %{
                  state
                  | mode_state_by_session:
                      Map.put(state.mode_state_by_session, notif_session_id, %{
                        ms
                        | current_mode_id: mode_id
                      })
                }

              nil ->
                state
            end
          else
            state
          end

        _ ->
          case state.active_turn do
            %{} = turn ->
              active_sid = active_turn_session_id(turn)

              # Strict session isolation: only ingest root-turn stream/tool/plan updates
              # belonging to the active turn's ACP sessionId (v0.1.17 adapter.ts).
              if is_binary(active_sid) and notif_session_id == active_sid do
                handle_active_turn_session_update(update, turn, state)
              else
                state
              end

            nil ->
              state
          end
      end
    end

    defp handle_agent_notification(_method, _params, state), do: state

    defp handle_active_turn_session_update(update, turn, state) do
      now = DateTime.utc_now()

      case Map.get(update, "sessionUpdate") do
        "agent_message_chunk" ->
          chunk = extract_text_content(update)

          msg =
            case state.assistant_msg do
              nil ->
                %ConversationMessage{
                  id: Ids.message_id(),
                  thread_id: turn.thread_id,
                  run_id: turn.run_id,
                  node_id: turn.root_node_id,
                  role: :assistant,
                  text: chunk,
                  streaming: true,
                  created_at: now,
                  updated_at: now
                }

              existing ->
                %{existing | text: existing.text <> chunk, streaming: true, updated_at: now}
            end

          emit(state, %{type: :"message.updated", driver: state.driver, message: msg})
          %{state | assistant_msg: msg}

        "agent_thought_chunk" ->
          chunk = extract_text_content(update)

          {item, next_ord} =
            case state.reasoning_item do
              nil ->
                {%TurnItem{
                   id: Ids.turn_item_id(),
                   thread_id: turn.thread_id,
                   run_id: turn.run_id,
                   node_id: turn.root_node_id,
                   provider_thread_id: turn.provider_thread.id,
                   provider_turn_id: turn.provider_turn_id,
                   type: :reasoning,
                   ordinal: state.next_item_ordinal,
                   status: :running,
                   title: "Reasoning",
                   payload: %{text: chunk},
                   started_at: now,
                   updated_at: now
                 }, state.next_item_ordinal + 1}

              existing ->
                {%{
                   existing
                   | payload: %{text: (existing.payload[:text] || "") <> chunk},
                     updated_at: now
                 }, state.next_item_ordinal}
            end

          emit(state, %{type: :"turn_item.updated", driver: state.driver, turn_item: item})
          %{state | reasoning_item: item, next_item_ordinal: next_ord}

        kind when kind in ["tool_call", "tool_call_update"] ->
          tool_call_id = Map.get(update, "toolCallId") || Ids.new("tc")

          item_id =
            Ids.derive_turn_item_id(state.driver, "#{turn.provider_turn_id}:#{tool_call_id}")

          {ordinal, ordinals, next_ord} =
            case Map.get(state.tool_ordinals, tool_call_id) do
              nil ->
                {state.next_item_ordinal,
                 Map.put(state.tool_ordinals, tool_call_id, state.next_item_ordinal),
                 state.next_item_ordinal + 1}

              existing ->
                {existing, state.tool_ordinals, state.next_item_ordinal}
            end

          status = map_acp_tool_status(Map.get(update, "status"))

          item = %TurnItem{
            id: item_id,
            thread_id: turn.thread_id,
            run_id: turn.run_id,
            node_id: turn.root_node_id,
            provider_thread_id: turn.provider_thread.id,
            provider_turn_id: turn.provider_turn_id,
            native_item_ref: %ProviderRef{native_id: tool_call_id, strength: :ephemeral},
            type: map_acp_tool_kind(Map.get(update, "kind")),
            ordinal: ordinal,
            status: status,
            title: Map.get(update, "title") || "Tool call",
            payload: %{
              raw_input: Map.get(update, "rawInput"),
              raw_output: Map.get(update, "rawOutput")
            },
            started_at: now,
            completed_at: if(status in [:completed, :failed], do: now, else: nil),
            updated_at: now
          }

          emit(state, %{type: :"turn_item.updated", driver: state.driver, turn_item: item})

          prev_tracked = Map.get(state.tracked_tools, tool_call_id)
          incoming_kind = Map.get(update, "kind")
          incoming_title = Map.get(update, "title")
          incoming_raw_input = Map.get(update, "rawInput")
          incoming_locations = Map.get(update, "locations")
          incoming_content = Map.get(update, "content")

          tracked_entry = %{
            kind: incoming_kind || (prev_tracked && prev_tracked.kind),
            title: incoming_title || (prev_tracked && prev_tracked.title),
            raw_input:
              if(non_empty_raw_input?(incoming_raw_input),
                do: incoming_raw_input,
                else: prev_tracked && prev_tracked.raw_input
              ),
            locations:
              if(is_list(incoming_locations) and incoming_locations != [],
                do: incoming_locations,
                else: prev_tracked && prev_tracked.locations
              ),
            content:
              if(is_list(incoming_content) and incoming_content != [],
                do: incoming_content,
                else: prev_tracked && prev_tracked.content
              ),
            changed_paths:
              AcpClientPolicy.merge_changed_paths(
                prev_tracked && prev_tracked.changed_paths,
                AcpClientPolicy.changed_paths_of_tool_call(update)
              )
          }

          %{
            state
            | tool_ordinals: ordinals,
              tracked_tools: Map.put(state.tracked_tools, tool_call_id, tracked_entry),
              next_item_ordinal: next_ord
          }

        "plan" ->
          entries = Map.get(update, "entries", [])

          steps =
            entries
            |> Enum.with_index(1)
            |> Enum.map(fn {entry, idx} ->
              %{
                id: "step_#{idx}",
                text: Map.get(entry, "content", ""),
                status: map_acp_plan_status(Map.get(entry, "status"))
              }
            end)

          plan = %PlanArtifact{
            id:
              Ids.derive_node_id(
                state.driver,
                turn.provider_thread.id,
                "plan:#{turn.provider_turn_id}"
              ),
            thread_id: turn.thread_id,
            run_id: turn.run_id,
            node_id: turn.root_node_id,
            kind: :todo_list,
            title: "Plan",
            steps: steps,
            status: :active,
            updated_at: now
          }

          emit(state, %{type: :"plan.updated", driver: state.driver, plan: plan})
          state

        _ ->
          state
      end
    end

    defp handle_agent_request(
           rpc_id,
           "session/request_permission",
           params,
           %{active_turn: %{} = turn} = state
         ) do
      now = DateTime.utc_now()
      raw_options = Map.get(params, "options", [])
      tool_call = Map.get(params, "toolCall", %{})
      tool_call_id = Map.get(tool_call, "toolCallId")
      active_sid = active_turn_session_id(turn) || state.active_session_id
      req_session_id = Map.get(params, "sessionId")

      # Mirrors v0.1.17 packages/provider-acp/src/server/adapter.ts:9990,10044,10064,8920:
      # Tool call IDs are only unique within a session, and `state.tracked_tools` tracks
      # the active root session's tools. Never inherit tracked metadata or changed paths
      # for a permission request carrying a different or missing `sessionId`.
      same_session? = is_binary(active_sid) and req_session_id == active_sid

      tracked =
        if same_session? and is_binary(tool_call_id) do
          Map.get(state.tracked_tools, tool_call_id)
        else
          nil
        end

      options =
        Enum.map(raw_options, fn opt ->
          %{
            option_id: Map.get(opt, "optionId"),
            label: Map.get(opt, "name") || Map.get(opt, "optionId") || "Option",
            kind: Map.get(opt, "kind"),
            decision: map_acp_option_kind_to_decision(Map.get(opt, "kind"))
          }
        end)

      subject = Map.get(params, "subject")

      enriched_params = with_tracked_permission_tool_call(params, tracked)
      effective_tool_call = Map.get(enriched_params, "toolCall", %{})

      policy_request =
        enriched_params
        |> then(fn req ->
          if tracked, do: Map.put(req, :tracked_changed_paths, tracked.changed_paths), else: req
        end)

      runtime_policy =
        Map.get(turn, :runtime_policy) || state.runtime_policy || RuntimePolicy.new()

      case AcpClientPolicy.permission_disposition(runtime_policy, policy_request) do
        :allow ->
          result =
            case select_auto_approved_permission_option_id(options) do
              nil -> %{"outcome" => %{"outcome" => "cancelled"}}
              option_id -> %{"outcome" => %{"outcome" => "selected", "optionId" => option_id}}
            end

          send_rpc_response(state, rpc_id, result)
          state

        :deny ->
          result = build_permission_outcome(:decline, options)
          send_rpc_response(state, rpc_id, result)
          state

        :ask ->
          req_id =
            Ids.derive_runtime_request_id(state.driver, turn.provider_thread.id, "perm:#{rpc_id}")

          req = %RuntimeRequest{
            id: req_id,
            node_id: turn.root_node_id,
            provider_turn_id: turn.provider_turn_id,
            native_request_ref: %ProviderRef{native_id: to_string(rpc_id), strength: :ephemeral},
            kind: :permission,
            status: :pending,
            response_capability: {:live, state.provider_session_id, [supports_feedback: false]},
            prompt: Map.get(effective_tool_call, "title") || "Permission requested",
            options: options,
            created_at: now
          }

          emit(state, %{
            type: :"runtime_request.updated",
            driver: state.driver,
            thread_id: turn.thread_id,
            runtime_request: req
          })

          resolved_kind =
            if is_map(subject) and Map.get(subject, "type") == "command" do
              "execute"
            else
              Map.get(effective_tool_call, "kind") || "other"
            end

          pending = %{
            rpc_id: rpc_id,
            options: options,
            tool_kind: resolved_kind,
            turn_key: turn.provider_turn_id
          }

          %{
            state
            | pending_permission_requests:
                Map.put(state.pending_permission_requests, req_id, pending)
          }
      end
    end

    defp handle_agent_request(rpc_id, "session/request_permission", _params, state) do
      send_rpc_response(state, rpc_id, %{"outcome" => %{"outcome" => "cancelled"}})
      state
    end

    defp handle_agent_request(
           rpc_id,
           "elicitation/create",
           params,
           %{active_turn: %{} = turn} = state
         ) do
      now = DateTime.utc_now()
      active_sid = active_turn_session_id(turn) || state.active_session_id
      req_session_id = Map.get(params, "sessionId")

      if is_binary(req_session_id) and is_binary(active_sid) and req_session_id != active_sid do
        send_rpc_response(state, rpc_id, %{"action" => "cancel"})
        state
      else
        runtime_policy =
          Map.get(turn, :runtime_policy) || state.runtime_policy || RuntimePolicy.new()

        case AcpClientPolicy.mcp_tool_approval_elicitation_disposition(
               runtime_policy,
               params,
               to_string(rpc_id)
             ) do
          :allow ->
            send_rpc_response(state, rpc_id, %{"action" => "accept", "content" => %{}})
            state

          _ ->
            mode = Map.get(params, "mode")
            meta = Map.get(params, "_meta")
            allow_other? = is_map(meta) and Map.get(meta, "cognition.ai/allowOther") == true

            if mode != "form" or not Map.has_key?(params, "requestedSchema") do
              send_rpc_response(state, rpc_id, %{"action" => "decline"})
              state
            else
              case AcpElicitationForm.parse_elicitation_question_form(
                     Map.get(params, "requestedSchema"),
                     Map.get(params, "message") || "",
                     allow_other: allow_other?
                   ) do
                nil ->
                  send_rpc_response(state, rpc_id, %{"action" => "decline"})
                  state

                %{questions: questions, respond: respond_fn} ->
                  ordinal = state.next_elicitation_ordinal
                  native_req_id = "#{turn.provider_turn_id}:elicitation:#{ordinal}"

                  req_id =
                    Ids.derive_runtime_request_id(
                      state.driver,
                      turn.provider_thread.id,
                      "elicitation:#{rpc_id}:#{ordinal}"
                    )

                  req = %RuntimeRequest{
                    id: req_id,
                    node_id: turn.root_node_id,
                    provider_turn_id: turn.provider_turn_id,
                    native_request_ref: %ProviderRef{
                      native_id: native_req_id,
                      strength: :ephemeral
                    },
                    kind: :user_input,
                    status: :pending,
                    response_capability:
                      {:live, state.provider_session_id, [supports_feedback: false]},
                    prompt: Map.get(params, "message") || "Input requested",
                    questions: questions,
                    created_at: now
                  }

                  emit(state, %{
                    type: :"runtime_request.updated",
                    driver: state.driver,
                    thread_id: turn.thread_id,
                    runtime_request: req
                  })

                  pending = %{rpc_id: rpc_id, respond: respond_fn}

                  %{
                    state
                    | next_elicitation_ordinal: ordinal + 1,
                      pending_elicitation_requests:
                        Map.put(state.pending_elicitation_requests, req_id, pending)
                  }
              end
            end
        end
      end
    end

    defp handle_agent_request(rpc_id, "elicitation/create", _params, state) do
      send_rpc_response(state, rpc_id, %{"action" => "cancel"})
      state
    end

    defp handle_agent_request(rpc_id, method, _params, state) do
      send_rpc_error(state, rpc_id, -32_601, "Method not supported by client: #{method}")
      state
    end

    defp send_rpc_request(state, method, params, pending_tag) do
      id = state.next_rpc_id
      frame = %{"jsonrpc" => "2.0", "id" => id, "method" => method, "params" => params}
      Port.command(state.port, JSON.encode!(frame) <> "\n")

      {:noreply,
       %{state | next_rpc_id: id + 1, pending_rpc: Map.put(state.pending_rpc, id, pending_tag)}}
    end

    defp send_rpc_notification(state, method, params) do
      frame = %{"jsonrpc" => "2.0", "method" => method, "params" => params}
      Port.command(state.port, JSON.encode!(frame) <> "\n")
    end

    defp send_rpc_response(state, id, result) do
      frame = %{"jsonrpc" => "2.0", "id" => id, "result" => result}
      Port.command(state.port, JSON.encode!(frame) <> "\n")
    end

    defp send_rpc_error(state, id, code, message) do
      frame = %{
        "jsonrpc" => "2.0",
        "id" => id,
        "error" => %{"code" => code, "message" => message}
      }

      Port.command(state.port, JSON.encode!(frame) <> "\n")
    end

    defp emit(state, event) do
      send(state.event_sink_pid, {:provider_event, state.provider_session_id, event})
    end

    defp extract_text_content(%{"content" => %{"type" => "text", "text" => text}})
         when is_binary(text),
         do: text

    defp extract_text_content(%{"content" => %{"text" => text}}) when is_binary(text), do: text
    defp extract_text_content(_), do: ""

    defp map_acp_tool_status("completed"), do: :completed
    defp map_acp_tool_status("failed"), do: :failed
    defp map_acp_tool_status("error"), do: :failed
    defp map_acp_tool_status(_), do: :running

    defp map_acp_tool_kind("execute"), do: :command_execution
    defp map_acp_tool_kind("edit"), do: :file_change
    defp map_acp_tool_kind("delete"), do: :file_change
    defp map_acp_tool_kind("search"), do: :file_search
    defp map_acp_tool_kind(_), do: :dynamic_tool

    defp map_acp_plan_status("completed"), do: :completed
    defp map_acp_plan_status("in_progress"), do: :running
    defp map_acp_plan_status(_), do: :pending

    def map_acp_option_kind_to_decision("allow_always"), do: :accept_for_session
    def map_acp_option_kind_to_decision("allow_once"), do: :accept
    def map_acp_option_kind_to_decision("reject_always"), do: :decline
    def map_acp_option_kind_to_decision("reject_once"), do: :decline
    def map_acp_option_kind_to_decision(_), do: :accept

    @doc """
    Maps a `t:RuntimePolicy.approval_decision/0` onto the agent's offered
    `session/request_permission` options, mirroring `selectPermissionOptionId`
    in `packages/provider-acp/src/server/adapter.ts` (v0.1.17):

      - `:accept_for_session` prefers `allow_always` and falls back to
        `allow_once` ("answering cancelled would stop the turn the user approved").
      - `:accept` selects `allow_once` only, so a one-shot approval never
        escalates to an agent's persistent `allow_always`.
      - `:decline` selects `reject_once`, never a persistent `reject_always`.

    Returns `nil` when the agent offers no option of that kind; the caller then
    answers `cancelled`, exactly as upstream does.
    """
    @spec select_permission_option_id([map()], RuntimePolicy.approval_decision()) ::
            String.t() | nil
    def select_permission_option_id(options, decision) do
      option_id_of_kind = fn kind ->
        case Enum.find(options, &(&1.kind == kind)) do
          %{option_id: option_id} when is_binary(option_id) -> option_id
          _ -> nil
        end
      end

      if decision == :accept_for_session do
        option_id_of_kind.("allow_always") || option_id_of_kind.("allow_once")
      else
        option_id_of_kind.(if(decision == :accept, do: "allow_once", else: "reject_once"))
      end
    end

    @doc """
    Selects the option ID for a policy auto-approved permission request, mirroring
    `selectAutoApprovedPermissionOption` in `packages/provider-acp/src/server/adapter.ts`
    (v0.1.17): prefers `allow_once`, falling back to `allow_always` when only
    persistent allow is offered.
    """
    @spec select_auto_approved_permission_option_id([map()]) :: String.t() | nil
    def select_auto_approved_permission_option_id(options) do
      select_permission_option_id(options, :accept) ||
        select_permission_option_id(options, :accept_for_session)
    end

    defp build_permission_outcome(decision, _options) when decision in [:cancel, nil] do
      %{"outcome" => %{"outcome" => "cancelled"}}
    end

    defp build_permission_outcome(decision, options) do
      case select_permission_option_id(options, decision) do
        nil -> %{"outcome" => %{"outcome" => "cancelled"}}
        option_id -> %{"outcome" => %{"outcome" => "selected", "optionId" => option_id}}
      end
    end

    defp active_turn_session_id(%{provider_thread: %{native_thread_ref: %{native_id: sid}}})
         when is_binary(sid),
         do: sid

    defp active_turn_session_id(_), do: nil

    defp non_empty_raw_input?(nil), do: false
    defp non_empty_raw_input?(map) when is_map(map), do: map_size(map) > 0
    defp non_empty_raw_input?(_), do: true

    # Mirrors `withTrackedPermissionToolCall` in `packages/provider-acp/src/server/runtimeModel.ts:1330`.
    defp with_tracked_permission_tool_call(params, nil), do: params

    defp with_tracked_permission_tool_call(params, tracked) when is_map(tracked) do
      tool_call = Map.get(params, "toolCall", %{})
      subject = Map.get(params, "subject")
      title = Map.get(tool_call, "title")
      kind = Map.get(tool_call, "kind")
      raw_input = Map.get(tool_call, "rawInput")
      locations = Map.get(tool_call, "locations")
      content = Map.get(tool_call, "content")

      missing_raw_input? =
        is_nil(raw_input) or
          (is_map(raw_input) and map_size(raw_input) == 0 and
             non_empty_raw_input?(tracked.raw_input))

      inherit_kind? =
        is_nil(kind) and not is_nil(tracked.kind) and
          (not is_map(subject) or Map.get(subject, "type") != "command" or
             tracked.kind == "execute")

      inherited_content =
        if is_nil(content) and is_list(tracked.content) do
          Enum.filter(tracked.content, fn entry ->
            tracked.changed_paths == :unknown or
              AcpClientPolicy.changed_paths_of_tool_call(%{"content" => [entry]}) != :unknown
          end)
        else
          []
        end

      merged_tool_call =
        tool_call
        |> then(fn tc ->
          if is_nil(title) and is_binary(tracked.title),
            do: Map.put(tc, "title", tracked.title),
            else: tc
        end)
        |> then(fn tc ->
          if inherit_kind?, do: Map.put(tc, "kind", tracked.kind), else: tc
        end)
        |> then(fn tc ->
          if missing_raw_input? and not is_nil(tracked.raw_input) do
            Map.put(tc, "rawInput", tracked.raw_input)
          else
            tc
          end
        end)
        |> then(fn tc ->
          if is_nil(locations) and is_list(tracked.locations) and tracked.locations != [] do
            Map.put(tc, "locations", tracked.locations)
          else
            tc
          end
        end)
        |> then(fn tc ->
          if inherited_content != [], do: Map.put(tc, "content", inherited_content), else: tc
        end)

      Map.put(params, "toolCall", merged_tool_call)
    end

    defp resolve_executable(cmd) when is_binary(cmd) do
      if File.exists?(cmd), do: cmd, else: System.find_executable(cmd)
    end

    defp map_unavailable_thread_error(%{"code" => code}) when code in [-32601, -32002],
      do: :native_thread_unavailable

    # Some ACP agents (including OpenCode 1.19.3 Zod parameter validation) report
    # missing/invalid session IDs as JSON-RPC -32602 rather than -32002. Only map
    # -32602 when the message or error data points at a session / missing resource,
    # so genuine parameter-encoding bugs surface instead of silently resetting threads.
    defp map_unavailable_thread_error(%{"code" => -32602} = err) do
      if session_invalid_params?(err), do: :native_thread_unavailable, else: err
    end

    defp map_unavailable_thread_error(%{"code" => -32603, "data" => %{"service" => "session"}}),
      do: :native_thread_unavailable

    defp map_unavailable_thread_error(err), do: err

    defp session_invalid_params?(err) do
      msg = Map.get(err, "message")
      data = Map.get(err, "data")
      haystack = String.downcase("#{msg} #{inspect(data)}")

      String.contains?(haystack, "session") or
        String.contains?(haystack, "ses_") or
        String.contains?(haystack, "not found") or
        String.contains?(haystack, "unknown")
    end

    defp drop_closed_thread(state, acp_session_id) do
      threads = Map.delete(state.threads_by_acp_id, acp_session_id)

      active_session_id =
        if state.active_session_id == acp_session_id do
          threads |> Map.keys() |> List.first()
        else
          state.active_session_id
        end

      %{
        state
        | threads_by_acp_id: threads,
          active_session_id: active_session_id,
          config_options_by_session: Map.delete(state.config_options_by_session, acp_session_id),
          mode_state_by_session: Map.delete(state.mode_state_by_session, acp_session_id)
      }
    end
  end

  # --- Provider.Adapter Callbacks ---

  @impl true
  def driver(config), do: Map.get(config, :driver, :acp)

  @impl true
  def instance_id(config), do: Map.fetch!(config, :instance_id)

  @impl true
  def get_capabilities(config) do
    {:ok, Map.get(config, :capabilities, capabilities())}
  end

  @impl true
  def plan_selection_transition(_config, input) do
    {:ok, SelectionTransition.acp_transition(input)}
  end

  @impl true
  def open_session(config, input) do
    now = DateTime.utc_now()
    {:ok, caps} = get_capabilities(config)

    child_spec = %{
      id: {Session, input.provider_session_id},
      start:
        {Session, :start_link,
         [
           [
             config: config,
             provider_session_id: input.provider_session_id,
             event_sink_pid: input.event_sink_pid,
             runtime_policy: input.runtime_policy,
             cwd: input.cwd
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
            event_sink_pid: input.event_sink_pid,
            runtime_policy: input.runtime_policy,
            cwd: input.cwd
          )

        sup ->
          DynamicSupervisor.start_child(sup, child_spec)
      end

    with {:ok, pid} <- start_result,
         {:ok, _init_result} <- GenServer.call(pid, :initialize, 10_000) do
      ps = %ProviderSession{
        id: input.provider_session_id,
        driver: driver(config),
        provider_instance_id: instance_id(config),
        status: :ready,
        capabilities: caps,
        started_at: now,
        updated_at: now
      }

      {:ok, pid, ps}
    else
      {:error, reason} -> {:error, reason}
    end
  end

  @impl true
  def ensure_thread(session_pid, input),
    do: GenServer.call(session_pid, {:ensure_thread, input}, 10_000)

  @impl true
  def resume_thread(session_pid, input),
    do: GenServer.call(session_pid, {:resume_thread, input}, 10_000)

  @impl true
  def fork_thread(session_pid, input),
    do: GenServer.call(session_pid, {:fork_thread, input}, 10_000)

  @impl true
  def start_turn(session_pid, input),
    do: GenServer.call(session_pid, {:start_turn, input}, 10_000)

  @impl true
  def interrupt_turn(session_pid, input),
    do: GenServer.call(session_pid, {:interrupt_turn, input}, 10_000)

  @impl true
  def respond_to_runtime_request(session_pid, input) do
    GenServer.call(session_pid, {:respond_to_runtime_request, input}, 10_000)
  end

  @doc "Returns the session's current `T3Code.Provider.AcpClientPolicy.Grants` state."
  @spec client_policy_grants(pid()) :: AcpClientPolicy.Grants.t()
  def client_policy_grants(session_pid) do
    GenServer.call(session_pid, :client_policy_grants, 10_000)
  end

  @doc """
  Applies an ACP config option (`session/set_config_option`) or session mode
  (`session/set_mode` when `option_id == "_t3/session-mode"`).
  """
  @spec set_config_option(pid(), String.t() | nil, String.t(), term()) ::
          {:ok, map()} | {:error, term()}
  def set_config_option(session_pid, acp_session_id \\ nil, option_id, value) do
    GenServer.call(session_pid, {:set_config_option, acp_session_id, option_id, value}, 10_000)
  end

  @doc "Applies an ACP session mode via `session/set_mode`."
  @spec set_mode(pid(), String.t() | nil, String.t()) :: {:ok, map()} | {:error, term()}
  def set_mode(session_pid, acp_session_id \\ nil, mode_id) do
    GenServer.call(session_pid, {:set_mode, acp_session_id, mode_id}, 10_000)
  end

  @doc "Returns normalized T3 `ProviderOptionDescriptor` entries advertised by the ACP session."
  @spec session_option_descriptors(pid(), String.t() | nil) :: [
          AcpSessionConfig.option_descriptor()
        ]
  def session_option_descriptors(session_pid, acp_session_id \\ nil) do
    GenServer.call(session_pid, {:session_option_descriptors, acp_session_id}, 10_000)
  end

  @doc """
  Returns live ACP session metadata including the child OS PID and `initialize`
  negotiation fields (`agent_info`, `protocol_version`, `agent_capabilities`).
  """
  @spec session_info(pid()) :: {:ok, map()} | {:error, term()}
  def session_info(session_pid) do
    GenServer.call(session_pid, :session_info, 10_000)
  end

  @doc """
  Closes an ACP session/thread (`session/close` when advertised in
  `sessionCapabilities.close`, or local tracking removal otherwise).
  """
  @spec close_thread(pid(), String.t()) :: :ok | {:error, term()}
  def close_thread(session_pid, acp_session_id) when is_binary(acp_session_id) do
    GenServer.call(session_pid, {:close_thread, acp_session_id}, 10_000)
  end

  defdelegate select_permission_option_id(options, decision), to: Session
  defdelegate select_auto_approved_permission_option_id(options), to: Session

  @impl true
  def close_session(session_pid) do
    if Process.alive?(session_pid) do
      try do
        GenServer.stop(session_pid, :normal)
      catch
        :exit, _ -> :ok
      end
    end

    :ok
  end
end
