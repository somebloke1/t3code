defmodule T3Code.Provider.CodexAdapter do
  @moduledoc """
  Native external-process adapter for `codex app-server` speaking JSON-RPC 2.0
  over stdio JSON lines via `T3Code.Provider.StdioJsonLineSession`.

  Protocol surface:
  - Lifecycle: `initialize`, `initialized`
  - Threads: `thread/start`, `thread/resume`, `thread/fork`, `thread/rollback`
  - Turns: `turn/start`, `turn/interrupt`, `turn/steer`
  - Server-initiated approvals: `item/commandExecution/requestApproval`,
    `item/fileChange/requestApproval`, `execCommandApproval`, `applyPatchApproval`
  - Streaming notifications: `turn/started`, `turn/completed`,
    `item/agentMessage/delta`, `item/reasoning/summaryTextDelta`,
    `item/reasoning/textDelta`, `item/started`, `item/completed`,
    `turn/plan/updated`, `error`
  """

  @behaviour T3Code.Provider.Adapter

  alias T3Code.Contracts.{Capabilities, Failure, Ids, RuntimePolicy}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection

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

  alias T3Code.Provider.{SelectionTransition, StdioJsonLineSession}

  @spec default_command() :: String.t()
  def default_command do
    System.find_executable("codex") || "codex"
  end

  @spec default_args() :: [String.t()]
  def default_args, do: ["app-server"]

  @spec capabilities() :: Capabilities.t()
  def capabilities do
    Capabilities.new(
      sessions: [
        supports_multiple_provider_threads_per_session: false,
        supports_model_switch_in_session: true,
        supports_provider_switching_via_handoff: true,
        supports_runtime_mode_switch_in_session: true,
        pending_requests_survive_restart: false
      ],
      threads: [
        can_create_empty_thread: true,
        can_read_thread_snapshot: false,
        can_rollback_thread: true,
        can_fork_thread: true,
        can_fork_from_turn: true,
        can_fork_from_subagent_thread: false,
        exposes_native_thread_id: true
      ],
      turns: [
        exposes_native_turn_id: true,
        emits_turn_started: true,
        emits_turn_completed: true,
        supports_interrupt: true,
        supports_native_resume: true,
        supports_active_steering: true,
        supports_steering_by_interrupt_restart: false,
        supports_queued_messages: true,
        terminal_status_quality: :strong
      ],
      streaming: [
        streams_assistant_text: true,
        streams_reasoning: true,
        streams_tool_output: true,
        streams_plan_text: true,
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
        supports_apply_patch_approval: true,
        approvals_have_native_request_ids: true,
        approval_callbacks_are_live_only: true,
        approvals_can_originate_from_subagents: false
      ],
      planning: [
        emits_plan_updated: true,
        emits_todo_list: true,
        emits_proposed_plan: false,
        supports_structured_questions: false,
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
        accepts_developer_context: true,
        accepts_synthetic_user_context: true,
        can_generate_summaries: true,
        can_consume_handoff_summaries: true,
        supports_delta_handoff: true,
        supports_full_thread_handoff: true,
        max_recommended_handoff_chars: nil
      ],
      checkpointing: [
        app_can_checkpoint_filesystem: true,
        supports_nested_checkpoint_scopes: false,
        provider_can_rollback_conversation: true,
        provider_rollback_returns_snapshot: false,
        provider_can_read_conversation_snapshot: false
      ],
      identity: [
        native_thread_ids: :stable,
        native_turn_ids: :stable,
        native_item_ids: :stable,
        native_request_ids: :ephemeral
      ],
      runtime_policy: [enforcement: :native]
    )
  end

  defmodule Session do
    @moduledoc false
    @behaviour T3Code.Provider.StdioJsonLineSession

    defstruct [
      :config,
      :provider_session_id,
      :instance_id,
      :driver,
      :event_sink_pid,
      :cwd,
      :runtime_policy,
      active_thread_id: nil,
      active_turn: nil,
      native_turn_id: nil,
      assistant_msg: nil,
      reasoning_item: nil,
      tool_ordinals: %{},
      next_item_ordinal: 1,
      pending_approvals: %{},
      threads: %{}
    ]

    @impl true
    def init_session(opts) do
      cfg = Keyword.fetch!(opts, :config)

      {:ok,
       %__MODULE__{
         config: cfg,
         provider_session_id: Keyword.fetch!(opts, :provider_session_id),
         instance_id: Keyword.fetch!(opts, :instance_id),
         driver: Keyword.fetch!(opts, :driver),
         event_sink_pid: Keyword.fetch!(opts, :event_sink_pid),
         cwd: Keyword.get(opts, :cwd),
         runtime_policy: Keyword.get(opts, :runtime_policy)
       }}
    end

    @impl true
    def handle_call(:initialize, from, state) do
      params = %{
        "clientInfo" => %{
          "name" => "t3_code_elixir",
          "title" => "T3 Code Elixir",
          "version" => "0.1.17"
        },
        "capabilities" => %{"experimentalApi" => true}
      }

      send_rpc_request(state, "initialize", params, {:initialize, from})
    end

    def handle_call({:ensure_thread, input}, from, state) do
      hs = state.handler_state
      policy = input[:runtime_policy] || hs.runtime_policy
      cwd = (policy && policy.cwd) || hs.cwd || File.cwd!()

      params =
        %{"cwd" => cwd}
        |> maybe_put("model", model_id(input[:model_selection]))
        |> maybe_put("approvalPolicy", approval_policy(policy))
        |> maybe_put("sandbox", sandbox_mode(policy))

      send_rpc_request(state, "thread/start", params, {:ensure_thread, from, input})
    end

    def handle_call({:resume_thread, input}, from, state) do
      native_id =
        input.provider_thread.native_thread_ref &&
          input.provider_thread.native_thread_ref.native_id

      if is_binary(native_id) and native_id != "" do
        send_rpc_request(
          state,
          "thread/resume",
          %{"threadId" => native_id},
          {:resume_thread, from, input}
        )
      else
        {:reply, {:error, :native_thread_unavailable}, state}
      end
    end

    def handle_call({:fork_thread, input}, from, state) do
      source_native_id =
        input.source_provider_thread.native_thread_ref &&
          input.source_provider_thread.native_thread_ref.native_id

      if is_binary(source_native_id) and source_native_id != "" do
        params =
          %{"threadId" => source_native_id}
          |> maybe_put("turnId", input[:from_provider_turn_id])

        send_rpc_request(state, "thread/fork", params, {:fork_thread, from, input})
      else
        {:reply, {:error, :native_thread_unavailable}, state}
      end
    end

    def handle_call({:rollback_thread, input}, from, state) do
      native_id =
        input.provider_thread.native_thread_ref &&
          input.provider_thread.native_thread_ref.native_id

      if is_binary(native_id) and native_id != "" do
        params = %{
          "threadId" => native_id,
          "targetTurnOrdinal" => input.target_turn_ordinal,
          "numTurns" => 1
        }

        send_rpc_request(state, "thread/rollback", params, {:rollback_thread, from, input})
      else
        {:reply, {:error, :missing_native_thread_id}, state}
      end
    end

    def handle_call({:start_turn, input}, _from, state) do
      hs = state.handler_state
      now = DateTime.utc_now()
      native_thread_id = input.provider_thread.native_thread_ref.native_id
      prompt_text = format_prompt_text(input)

      emit(hs, %{
        type: :"provider_turn.updated",
        driver: hs.driver,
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

      params =
        %{
          "threadId" => native_thread_id,
          "input" => [%{"type" => "text", "text" => prompt_text}]
        }
        |> maybe_put("model", model_id(input[:model_selection]))

      {:noreply, next_state} =
        send_rpc_request(state, "turn/start", params, {:turn_start, input})

      next_hs = %{
        next_state.handler_state
        | active_thread_id: native_thread_id,
          active_turn: input,
          native_turn_id: nil,
          runtime_policy: Map.get(input, :runtime_policy) || hs.runtime_policy,
          assistant_msg: nil,
          reasoning_item: nil,
          tool_ordinals: %{},
          next_item_ordinal: 1
      }

      {:reply, :ok, %{next_state | handler_state: next_hs}}
    end

    def handle_call({:steer_turn, input}, from, state) do
      hs = state.handler_state
      native_thread_id = input.provider_thread.native_thread_ref.native_id
      expected_turn_id = hs.native_turn_id || input.provider_turn_id

      params = %{
        "threadId" => native_thread_id,
        "expectedTurnId" => expected_turn_id,
        "input" => [%{"type" => "text", "text" => input.message.text}]
      }

      send_rpc_request(state, "turn/steer", params, {:steer_turn, from, input})
    end

    def handle_call({:interrupt_turn, input}, from, state) do
      hs = state.handler_state

      native_thread_id =
        (input.provider_thread.native_thread_ref &&
           input.provider_thread.native_thread_ref.native_id) || hs.active_thread_id

      native_turn_id = hs.native_turn_id || input.provider_turn_id

      if is_binary(native_thread_id) do
        params = %{
          "threadId" => native_thread_id,
          "turnId" => native_turn_id
        }

        send_rpc_request(state, "turn/interrupt", params, {:interrupt_turn, from})
      else
        {:reply, :ok, state}
      end
    end

    def handle_call({:respond_to_runtime_request, input}, _from, state) do
      hs = state.handler_state

      case Map.pop(hs.pending_approvals, input.request_id) do
        {nil, _} ->
          {:reply, :ok, state}

        {%{rpc_id: rpc_id}, rest} ->
          send_rpc_response(state, rpc_id, %{"decision" => map_approval_decision(input.decision)})
          {:reply, :ok, %{state | handler_state: %{hs | pending_approvals: rest}}}
      end
    end

    def handle_call(:session_info, _from, state) do
      hs = state.handler_state

      {:reply,
       {:ok,
        %{
          os_pid: state.os_pid,
          driver: hs.driver,
          active_thread_id: hs.active_thread_id,
          thread_ids: Map.keys(hs.threads)
        }}, state}
    end

    @impl true
    def handle_json(%{"id" => id, "method" => method} = msg, state) when not is_nil(id) do
      handle_server_request(id, method, Map.get(msg, "params", %{}), state)
    end

    def handle_json(%{"method" => method} = msg, state) do
      handle_notification(method, Map.get(msg, "params", %{}), state)
    end

    def handle_json(%{"id" => id} = msg, state) when not is_nil(id) do
      {pending, state} = StdioJsonLineSession.pop_pending_request(state, id)

      case pending do
        nil ->
          {:noreply, state}

        tag ->
          case msg do
            %{"error" => err} -> handle_rpc_error(tag, err, state)
            %{"result" => result} -> handle_rpc_ok(tag, result, state)
            _ -> handle_rpc_ok(tag, %{}, state)
          end
      end
    end

    def handle_json(_frame, state), do: {:noreply, state}

    @impl true
    def handle_exit(status, state) do
      hs = state.handler_state

      state =
        StdioJsonLineSession.fail_pending_requests(state, fn _id, tag ->
          reply_pending_exit(tag, status)
        end)

      if turn = hs.active_turn do
        finalize_streaming_message(hs)

        failure =
          Failure.new(
            class: :transport_error,
            code: "provider_process_exited",
            message: "Codex app-server exited unexpectedly with status #{status}",
            retryable: true
          )

        emit(hs, %{
          type: :"turn.terminal",
          driver: hs.driver,
          thread_id: turn.thread_id,
          provider_thread_id: turn.provider_thread.id,
          provider_turn_id: turn.provider_turn_id,
          run_ordinal: turn.run_ordinal,
          status: :failed,
          failure: failure,
          thread_disposition: :broken
        })
      end

      if status == 0 and is_nil(hs.active_turn) do
        {:stop, :normal, state}
      else
        {:stop, {:codex_process_exited, status}, state}
      end
    end

    # --- RPC Responses ---

    defp handle_rpc_ok({:initialize, from}, result, state) do
      _ = send_rpc_notification(state, "initialized", %{})
      GenServer.reply(from, {:ok, result})
      {:noreply, state}
    end

    defp handle_rpc_ok({:ensure_thread, from, input}, result, state) do
      hs = state.handler_state
      now = DateTime.utc_now()

      native_id =
        get_in(result, ["thread", "id"]) || Map.get(result, "threadId") || Ids.new("codex_thr")

      pt = %ProviderThread{
        id: input.provider_thread_id,
        provider_instance_id: hs.instance_id,
        driver: hs.driver,
        app_thread_id: input.app_thread_id,
        provider_session_id: hs.provider_session_id,
        native_thread_ref: %ProviderRef{native_id: native_id, strength: :stable},
        status: :active,
        created_at: now,
        updated_at: now
      }

      GenServer.reply(from, {:ok, pt})

      next_hs = %{
        hs
        | active_thread_id: native_id,
          threads: Map.put(hs.threads, native_id, pt)
      }

      {:noreply, %{state | handler_state: next_hs}}
    end

    defp handle_rpc_ok({:resume_thread, from, input}, result, state) do
      hs = state.handler_state

      native_id =
        get_in(result, ["thread", "id"]) ||
          (input.provider_thread.native_thread_ref &&
             input.provider_thread.native_thread_ref.native_id)

      pt = %{
        input.provider_thread
        | provider_session_id: hs.provider_session_id,
          updated_at: DateTime.utc_now()
      }

      GenServer.reply(from, {:ok, pt})

      next_hs =
        if is_binary(native_id) do
          %{hs | active_thread_id: native_id, threads: Map.put(hs.threads, native_id, pt)}
        else
          hs
        end

      {:noreply, %{state | handler_state: next_hs}}
    end

    defp handle_rpc_ok({:fork_thread, from, input}, result, state) do
      hs = state.handler_state
      now = DateTime.utc_now()

      native_id =
        get_in(result, ["thread", "id"]) || Map.get(result, "threadId") || Ids.new("codex_thr")

      pt = %ProviderThread{
        id: input.target_provider_thread_id,
        provider_instance_id: hs.instance_id,
        driver: hs.driver,
        app_thread_id: input.target_app_thread_id,
        provider_session_id: hs.provider_session_id,
        native_thread_ref: %ProviderRef{native_id: native_id, strength: :stable},
        status: :active,
        created_at: now,
        updated_at: now
      }

      GenServer.reply(from, {:ok, pt})

      next_hs = %{
        hs
        | active_thread_id: native_id,
          threads: Map.put(hs.threads, native_id, pt)
      }

      {:noreply, %{state | handler_state: next_hs}}
    end

    defp handle_rpc_ok({:rollback_thread, from, input}, result, state) do
      GenServer.reply(
        from,
        {:ok, %{rolled_back_to_ordinal: input.target_turn_ordinal, raw: result}}
      )

      {:noreply, state}
    end

    defp handle_rpc_ok({:turn_start, _input}, result, state) do
      hs = state.handler_state
      native_turn_id = get_in(result, ["turn", "id"]) || Map.get(result, "turnId")

      next_hs =
        if is_binary(native_turn_id) do
          %{hs | native_turn_id: native_turn_id}
        else
          hs
        end

      {:noreply, %{state | handler_state: next_hs}}
    end

    defp handle_rpc_ok({:steer_turn, from, input}, _result, state) do
      hs = state.handler_state

      emit(hs, %{
        type: :"steer.updated",
        driver: hs.driver,
        thread_id: input.thread_id,
        run_id: input.run_id,
        message_id: input.message.message_id,
        status: :completed
      })

      GenServer.reply(from, :ok)
      {:noreply, state}
    end

    defp handle_rpc_ok({:interrupt_turn, from}, _result, state) do
      GenServer.reply(from, :ok)
      {:noreply, state}
    end

    defp handle_rpc_error({tag, from}, err, state)
         when tag in [:initialize, :interrupt_turn] do
      GenServer.reply(from, {:error, err})
      {:noreply, state}
    end

    defp handle_rpc_error({:ensure_thread, from, _input}, err, state) do
      GenServer.reply(from, {:error, err})
      {:noreply, state}
    end

    defp handle_rpc_error({tag, from, _input}, err, state)
         when tag in [:resume_thread, :fork_thread] do
      GenServer.reply(from, {:error, map_unavailable_thread_error(err)})
      {:noreply, state}
    end

    defp handle_rpc_error({:rollback_thread, from, _input}, err, state) do
      GenServer.reply(from, {:error, err})
      {:noreply, state}
    end

    defp handle_rpc_error({:steer_turn, from, _input}, err, state) do
      GenServer.reply(from, {:error, err})
      {:noreply, state}
    end

    defp handle_rpc_error({:turn_start, turn_input}, err, state) do
      hs = state.handler_state
      failure = failure_from_error(err)

      emit(hs, %{
        type: :"turn.terminal",
        driver: hs.driver,
        thread_id: turn_input.thread_id,
        provider_thread_id: turn_input.provider_thread.id,
        provider_turn_id: turn_input.provider_turn_id,
        run_ordinal: turn_input.run_ordinal,
        status: :failed,
        failure: failure,
        thread_disposition: :reusable
      })

      {:noreply, %{state | handler_state: reset_turn_state(hs)}}
    end

    # --- Server Notifications ---

    defp handle_notification("turn/started", params, state) do
      hs = state.handler_state
      native_turn_id = get_in(params, ["turn", "id"]) || Map.get(params, "turnId")

      if is_binary(native_turn_id) and hs.active_turn != nil do
        {:noreply, %{state | handler_state: %{hs | native_turn_id: native_turn_id}}}
      else
        {:noreply, state}
      end
    end

    defp handle_notification("item/agentMessage/delta", params, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          delta = Map.get(params, "delta", "")
          {:noreply, %{state | handler_state: append_assistant_delta(hs, turn, delta)}}
      end
    end

    defp handle_notification(method, params, state)
         when method in ["item/reasoning/summaryTextDelta", "item/reasoning/textDelta"] do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          delta = Map.get(params, "delta", "")
          {:noreply, %{state | handler_state: append_reasoning_delta(hs, turn, delta)}}
      end
    end

    defp handle_notification(method, params, state)
         when method in ["item/started", "item/completed"] do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          item = Map.get(params, "item", %{})
          terminal? = method == "item/completed"
          {:noreply, %{state | handler_state: handle_codex_item(hs, turn, item, terminal?)}}
      end
    end

    defp handle_notification("turn/plan/updated", params, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          now = DateTime.utc_now()

          steps =
            params
            |> Map.get("plan", [])
            |> Enum.with_index(1)
            |> Enum.map(fn {entry, idx} ->
              %{
                id: "step_#{idx}",
                text: Map.get(entry, "step", Map.get(entry, "content", "")),
                status: map_plan_status(Map.get(entry, "status"))
              }
            end)

          plan = %PlanArtifact{
            id:
              Ids.derive_node_id(
                hs.driver,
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

          emit(hs, %{type: :"plan.updated", driver: hs.driver, plan: plan})
          {:noreply, state}
      end
    end

    defp handle_notification("turn/completed", params, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          turn_obj = Map.get(params, "turn", %{})
          raw_status = Map.get(turn_obj, "status", "completed")

          {status, failure, reason} =
            case raw_status do
              s when s in ["interrupted", "cancelled"] ->
                {:interrupted, nil, "Stopped by user."}

              "failed" ->
                err = Map.get(turn_obj, "error") || Map.get(params, "error")
                {:failed, failure_from_error(err), nil}

              _ ->
                {:completed, nil, nil}
            end

          finalize_streaming_message(hs)

          emit(hs, %{
            type: :"turn.terminal",
            driver: hs.driver,
            thread_id: turn.thread_id,
            provider_thread_id: turn.provider_thread.id,
            provider_turn_id: turn.provider_turn_id,
            run_ordinal: turn.run_ordinal,
            status: status,
            failure: failure,
            reason: reason,
            thread_disposition: :reusable
          })

          {:noreply, %{state | handler_state: reset_turn_state(hs)}}
      end
    end

    defp handle_notification("error", params, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          err = Map.get(params, "error", params)
          finalize_streaming_message(hs)

          emit(hs, %{
            type: :"turn.terminal",
            driver: hs.driver,
            thread_id: turn.thread_id,
            provider_thread_id: turn.provider_thread.id,
            provider_turn_id: turn.provider_turn_id,
            run_ordinal: turn.run_ordinal,
            status: :failed,
            failure: failure_from_error(err),
            thread_disposition: :reusable
          })

          {:noreply, %{state | handler_state: reset_turn_state(hs)}}
      end
    end

    defp handle_notification(_method, _params, state), do: {:noreply, state}

    # --- Server-initiated Approval Requests ---

    defp handle_server_request(rpc_id, method, params, state)
         when method in [
                "item/commandExecution/requestApproval",
                "item/fileChange/requestApproval",
                "execCommandApproval",
                "applyPatchApproval"
              ] do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          send_rpc_response(state, rpc_id, %{"decision" => "cancel"})
          {:noreply, state}

        turn ->
          policy = Map.get(turn, :runtime_policy) || hs.runtime_policy || RuntimePolicy.new()

          if policy.runtime_mode == :full_access do
            send_rpc_response(state, rpc_id, %{"decision" => "accept"})
            {:noreply, state}
          else
            now = DateTime.utc_now()

            req_id =
              Ids.derive_runtime_request_id(hs.driver, turn.provider_thread.id, "codex:#{rpc_id}")

            kind =
              case method do
                m when m in ["item/commandExecution/requestApproval", "execCommandApproval"] ->
                  :command

                _ ->
                  :file_change
              end

            prompt =
              Map.get(params, "reason") ||
                Map.get(params, "command") ||
                "Approval requested (#{method})"

            req = %RuntimeRequest{
              id: req_id,
              node_id: turn.root_node_id,
              provider_turn_id: turn.provider_turn_id,
              native_request_ref: %ProviderRef{native_id: to_string(rpc_id), strength: :ephemeral},
              kind: kind,
              status: :pending,
              response_capability: {:live, hs.provider_session_id, [supports_feedback: false]},
              prompt: prompt,
              options: [
                %{option_id: "accept", label: "Approve", decision: :accept},
                %{
                  option_id: "acceptForSession",
                  label: "Approve for session",
                  decision: :accept_for_session
                },
                %{option_id: "decline", label: "Decline", decision: :decline}
              ],
              created_at: now
            }

            emit(hs, %{
              type: :"runtime_request.updated",
              driver: hs.driver,
              thread_id: turn.thread_id,
              runtime_request: req
            })

            pending = Map.put(hs.pending_approvals, req_id, %{rpc_id: rpc_id})
            {:noreply, %{state | handler_state: %{hs | pending_approvals: pending}}}
          end
      end
    end

    defp handle_server_request(rpc_id, method, _params, state) do
      send_rpc_error(state, rpc_id, -32_601, "Unsupported client method: #{method}")
      {:noreply, state}
    end

    # --- Helpers ---

    defp append_assistant_delta(hs, _turn, ""), do: hs

    defp append_assistant_delta(hs, turn, chunk) do
      now = DateTime.utc_now()

      msg =
        case hs.assistant_msg do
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

      emit(hs, %{type: :"message.updated", driver: hs.driver, message: msg})
      %{hs | assistant_msg: msg}
    end

    defp append_reasoning_delta(hs, _turn, ""), do: hs

    defp append_reasoning_delta(hs, turn, chunk) do
      now = DateTime.utc_now()

      {item, next_ord} =
        case hs.reasoning_item do
          nil ->
            {%TurnItem{
               id: Ids.turn_item_id(),
               thread_id: turn.thread_id,
               run_id: turn.run_id,
               node_id: turn.root_node_id,
               provider_thread_id: turn.provider_thread.id,
               provider_turn_id: turn.provider_turn_id,
               type: :reasoning,
               ordinal: hs.next_item_ordinal,
               status: :running,
               title: "Reasoning",
               payload: %{text: chunk},
               started_at: now,
               updated_at: now
             }, hs.next_item_ordinal + 1}

          existing ->
            {%{
               existing
               | payload: %{text: (existing.payload[:text] || "") <> chunk},
                 updated_at: now
             }, hs.next_item_ordinal}
        end

      emit(hs, %{type: :"turn_item.updated", driver: hs.driver, turn_item: item})
      %{hs | reasoning_item: item, next_item_ordinal: next_ord}
    end

    defp handle_codex_item(hs, turn, item, terminal?) do
      now = DateTime.utc_now()
      native_id = Map.get(item, "id") || Ids.new("item")
      item_type = Map.get(item, "type")

      case item_type do
        "agentMessage" ->
          text = Map.get(item, "text", "")

          if terminal? and is_binary(text) and text != "" and is_nil(hs.assistant_msg) do
            msg = %ConversationMessage{
              id: Ids.message_id(),
              thread_id: turn.thread_id,
              run_id: turn.run_id,
              node_id: turn.root_node_id,
              role: :assistant,
              text: text,
              streaming: false,
              created_at: now,
              updated_at: now
            }

            emit(hs, %{type: :"message.updated", driver: hs.driver, message: msg})
            %{hs | assistant_msg: msg}
          else
            hs
          end

        _ ->
          {ordinal, ordinals, next_ord} =
            case Map.get(hs.tool_ordinals, native_id) do
              nil ->
                {hs.next_item_ordinal, Map.put(hs.tool_ordinals, native_id, hs.next_item_ordinal),
                 hs.next_item_ordinal + 1}

              existing ->
                {existing, hs.tool_ordinals, hs.next_item_ordinal}
            end

          mapped_type =
            case item_type do
              "commandExecution" -> :command_execution
              "fileChange" -> :file_change
              "reasoning" -> :reasoning
              _ -> :dynamic_tool
            end

          status =
            if terminal? do
              case Map.get(item, "status") do
                "failed" -> :failed
                _ -> :completed
              end
            else
              :running
            end

          turn_item = %TurnItem{
            id: Ids.derive_turn_item_id(hs.driver, "#{turn.provider_turn_id}:#{native_id}"),
            thread_id: turn.thread_id,
            run_id: turn.run_id,
            node_id: turn.root_node_id,
            provider_thread_id: turn.provider_thread.id,
            provider_turn_id: turn.provider_turn_id,
            native_item_ref: %ProviderRef{native_id: native_id, strength: :stable},
            type: mapped_type,
            ordinal: ordinal,
            status: status,
            title: Map.get(item, "command") || Map.get(item, "tool") || to_string(mapped_type),
            payload: item,
            started_at: now,
            completed_at: if(status in [:completed, :failed], do: now, else: nil),
            updated_at: now
          }

          emit(hs, %{type: :"turn_item.updated", driver: hs.driver, turn_item: turn_item})
          %{hs | tool_ordinals: ordinals, next_item_ordinal: next_ord}
      end
    end

    defp finalize_streaming_message(%{assistant_msg: nil}), do: :ok

    defp finalize_streaming_message(%{assistant_msg: msg} = hs) do
      emit(hs, %{
        type: :"message.updated",
        driver: hs.driver,
        message: %{msg | streaming: false, updated_at: DateTime.utc_now()}
      })
    end

    defp reset_turn_state(hs) do
      %{
        hs
        | active_turn: nil,
          native_turn_id: nil,
          assistant_msg: nil,
          reasoning_item: nil,
          tool_ordinals: %{},
          pending_approvals: %{}
      }
    end

    defp send_rpc_request(state, method, params, pending_tag) do
      {id, state} = StdioJsonLineSession.allocate_request_id(state)
      frame = %{"jsonrpc" => "2.0", "id" => id, "method" => method, "params" => params}

      case StdioJsonLineSession.send_json(state, frame) do
        :ok ->
          {:noreply, StdioJsonLineSession.put_pending_request(state, id, pending_tag)}

        {:error, reason} ->
          reply_pending_error(pending_tag, reason)
          {:noreply, state}
      end
    end

    defp send_rpc_notification(state, method, params) do
      StdioJsonLineSession.send_json(state, %{
        "jsonrpc" => "2.0",
        "method" => method,
        "params" => params
      })
    end

    defp send_rpc_response(state, id, result) do
      StdioJsonLineSession.send_json(state, %{"jsonrpc" => "2.0", "id" => id, "result" => result})
    end

    defp send_rpc_error(state, id, code, message) do
      StdioJsonLineSession.send_json(state, %{
        "jsonrpc" => "2.0",
        "id" => id,
        "error" => %{"code" => code, "message" => message}
      })
    end

    defp emit(hs, event) do
      send(hs.event_sink_pid, {:provider_event, hs.provider_session_id, event})
    end

    defp reply_pending_exit({:initialize, from}, status),
      do: GenServer.reply(from, {:error, {:codex_exited, status}})

    defp reply_pending_exit({:interrupt_turn, from}, status),
      do: GenServer.reply(from, {:error, {:codex_exited, status}})

    defp reply_pending_exit({_tag, from, _input}, status),
      do: GenServer.reply(from, {:error, {:codex_exited, status}})

    defp reply_pending_exit(_other, _status), do: :ok

    defp reply_pending_error({:initialize, from}, reason),
      do: GenServer.reply(from, {:error, reason})

    defp reply_pending_error({:interrupt_turn, from}, reason),
      do: GenServer.reply(from, {:error, reason})

    defp reply_pending_error({_tag, from, _input}, reason),
      do: GenServer.reply(from, {:error, reason})

    defp reply_pending_error(_other, _reason), do: :ok

    defp map_unavailable_thread_error(%{"code" => code}) when code in [-32_601, -32_602, -32_002],
      do: :native_thread_unavailable

    defp map_unavailable_thread_error(%{"message" => msg}) when is_binary(msg) do
      lower = String.downcase(msg)

      if String.contains?(lower, "not found") or String.contains?(lower, "unavailable") or
           String.contains?(lower, "unknown") do
        :native_thread_unavailable
      else
        msg
      end
    end

    defp map_unavailable_thread_error(err), do: err

    defp failure_from_error(nil) do
      Failure.new(class: :provider_error, message: "Codex turn failed.")
    end

    defp failure_from_error(err) when is_map(err) do
      msg = Map.get(err, "message") || inspect(err)
      code = Map.get(err, "code")
      code_str = if(is_integer(code), do: Integer.to_string(code), else: code)
      Failure.classify(to_string(msg), code: code_str)
    end

    defp failure_from_error(err), do: Failure.classify(inspect(err))

    defp map_approval_decision(:accept), do: "accept"
    defp map_approval_decision(:accept_for_session), do: "acceptForSession"
    defp map_approval_decision(:accept_always), do: "acceptForSession"
    defp map_approval_decision(:decline), do: "decline"
    defp map_approval_decision(:cancel), do: "cancel"
    defp map_approval_decision(_), do: "decline"

    defp map_plan_status("completed"), do: :completed
    defp map_plan_status("inProgress"), do: :running
    defp map_plan_status("in_progress"), do: :running
    defp map_plan_status(_), do: :pending

    defp format_prompt_text(input) do
      case input.handoff_context do
        %{summary: summary} when is_binary(summary) and summary != "" ->
          "Conversation context:\n#{summary}\n\nUser request:\n#{input.message.text}"

        _ ->
          input.message.text
      end
    end

    defp model_id(%ModelSelection{} = sel), do: ModelSelection.provider_model_id(sel)
    defp model_id(_), do: nil

    defp approval_policy(%RuntimePolicy{runtime_mode: :full_access}), do: "never"
    defp approval_policy(%RuntimePolicy{runtime_mode: :auto}), do: "on-failure"
    defp approval_policy(%RuntimePolicy{runtime_mode: :auto_accept_edits}), do: "on-request"
    defp approval_policy(%RuntimePolicy{runtime_mode: :approval_required}), do: "untrusted"
    defp approval_policy(_), do: nil

    defp sandbox_mode(%RuntimePolicy{runtime_mode: :full_access}), do: "danger-full-access"
    defp sandbox_mode(%RuntimePolicy{runtime_mode: :approval_required}), do: "read-only"
    defp sandbox_mode(%RuntimePolicy{}), do: "workspace-write"
    defp sandbox_mode(_), do: nil

    defp maybe_put(map, _k, nil), do: map
    defp maybe_put(map, k, v), do: Map.put(map, k, v)
  end

  # --- Provider.Adapter Callbacks ---

  @impl true
  def driver(config), do: Map.get(config, :driver, :codex)

  @impl true
  def instance_id(config), do: Map.fetch!(config, :instance_id)

  @impl true
  def get_capabilities(config), do: {:ok, Map.get(config, :capabilities, capabilities())}

  @impl true
  def plan_selection_transition(_config, input) do
    {:ok, SelectionTransition.turn_scoped(input)}
  end

  @impl true
  def open_session(config, input) do
    now = DateTime.utc_now()
    {:ok, caps} = get_capabilities(config)
    command = Map.get(config, :command) || default_command()
    args = Map.get(config, :args, default_args())
    cwd = input.cwd || Map.get(config, :cwd)

    session_opts = [
      handler: Session,
      command: command,
      args: args,
      cwd: cwd,
      env: Map.get(config, :env, %{}),
      runtime_policy: input.runtime_policy,
      config: config,
      provider_session_id: input.provider_session_id,
      instance_id: instance_id(config),
      driver: driver(config),
      event_sink_pid: input.event_sink_pid,
      child_id: {Session, input.provider_session_id}
    ]

    with {:ok, pid} <- StdioJsonLineSession.open(input.supervisor, session_opts),
         {:ok, _init} <- call_initialize(pid) do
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
  def rollback_thread(session_pid, input),
    do: GenServer.call(session_pid, {:rollback_thread, input}, 10_000)

  @impl true
  def start_turn(session_pid, input),
    do: GenServer.call(session_pid, {:start_turn, input}, 10_000)

  @impl true
  def steer_turn(session_pid, input),
    do: GenServer.call(session_pid, {:steer_turn, input}, 10_000)

  @impl true
  def interrupt_turn(session_pid, input),
    do: GenServer.call(session_pid, {:interrupt_turn, input}, 10_000)

  @impl true
  def respond_to_runtime_request(session_pid, input),
    do: GenServer.call(session_pid, {:respond_to_runtime_request, input}, 10_000)

  @doc "Returns live Codex session metadata including OS PID and active thread IDs."
  @spec session_info(pid()) :: {:ok, map()} | {:error, term()}
  def session_info(session_pid), do: GenServer.call(session_pid, :session_info, 10_000)

  @impl true
  def close_session(session_pid), do: StdioJsonLineSession.close(session_pid)

  defp call_initialize(pid) do
    case GenServer.call(pid, :initialize, 10_000) do
      {:ok, _} = ok ->
        ok

      {:error, _} = err ->
        StdioJsonLineSession.close(pid)
        err
    end
  catch
    :exit, reason ->
      StdioJsonLineSession.close(pid)
      {:error, reason}
  end
end
