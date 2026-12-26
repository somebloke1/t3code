defmodule T3Code.Provider.PiAdapter do
  @moduledoc """
  Native external-process adapter for `pi --mode rpc` speaking JSON-lines RPC
  via `T3Code.Provider.StdioJsonLineSession`.

  Protocol surface:
  - Outbound RPC commands: `session.new`, `session.resume`, `prompt`, `steer`,
    `abort`, `fork`, `rollback`, `extension_ui_response`
  - Inbound frames: `response` frames (`id`, `command`, `success`, `data`, `error`)
    and `event` frames (`message_update`, `tool_execution_start`,
    `tool_execution_end`, `extension_ui_request`, `agent_end`, `turn_end`)
  """

  @behaviour T3Code.Provider.Adapter

  alias T3Code.Contracts.{Capabilities, Failure, Ids, RuntimePolicy}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection

  alias T3Code.Contracts.Domain.{
    ConversationMessage,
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
    System.find_executable("pi") || "pi"
  end

  @spec default_args() :: [String.t()]
  def default_args, do: ["--mode", "rpc"]

  @spec capabilities() :: Capabilities.t()
  def capabilities do
    Capabilities.new(
      sessions: [
        supports_multiple_provider_threads_per_session: false,
        supports_model_switch_in_session: true,
        supports_provider_switching_via_handoff: true,
        supports_runtime_mode_switch_in_session: false,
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
        exposes_native_turn_id: false,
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
        approvals_have_native_request_ids: true,
        approval_callbacks_are_live_only: true,
        approvals_can_originate_from_subagents: false
      ],
      planning: [
        emits_plan_updated: false,
        emits_todo_list: false,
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
        supports_nested_checkpoint_scopes: false,
        provider_can_rollback_conversation: true,
        provider_rollback_returns_snapshot: false,
        provider_can_read_conversation_snapshot: false
      ],
      identity: [
        native_thread_ids: :stable,
        native_turn_ids: :synthetic,
        native_item_ids: :ephemeral,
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
      active_session_id: nil,
      active_turn: nil,
      assistant_msg: nil,
      reasoning_item: nil,
      tool_ordinals: %{},
      next_item_ordinal: 1,
      pending_ui_requests: %{},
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
    def handle_call({:ensure_thread, input}, from, state) do
      hs = state.handler_state
      policy = input[:runtime_policy] || hs.runtime_policy
      cwd = (policy && policy.cwd) || hs.cwd || File.cwd!()

      payload =
        %{"type" => "session.new", "cwd" => cwd}
        |> maybe_put("model", model_id(input[:model_selection]))

      send_pi_request(state, payload, {:ensure_thread, from, input})
    end

    def handle_call({:resume_thread, input}, from, state) do
      hs = state.handler_state

      native_id =
        input.provider_thread.native_thread_ref &&
          input.provider_thread.native_thread_ref.native_id

      if is_binary(native_id) and native_id != "" do
        policy = input[:runtime_policy] || hs.runtime_policy
        cwd = (policy && policy.cwd) || hs.cwd || File.cwd!()

        payload = %{
          "type" => "session.resume",
          "sessionId" => native_id,
          "cwd" => cwd
        }

        send_pi_request(state, payload, {:resume_thread, from, input})
      else
        {:reply, {:error, :native_thread_unavailable}, state}
      end
    end

    def handle_call({:fork_thread, input}, from, state) do
      source_native_id =
        input.source_provider_thread.native_thread_ref &&
          input.source_provider_thread.native_thread_ref.native_id

      if is_binary(source_native_id) and source_native_id != "" do
        payload =
          %{"type" => "fork", "sessionId" => source_native_id}
          |> maybe_put("fromTurnId", input[:from_provider_turn_id])

        send_pi_request(state, payload, {:fork_thread, from, input})
      else
        {:reply, {:error, :native_thread_unavailable}, state}
      end
    end

    def handle_call({:rollback_thread, input}, from, state) do
      native_id =
        input.provider_thread.native_thread_ref &&
          input.provider_thread.native_thread_ref.native_id

      if is_binary(native_id) and native_id != "" do
        payload = %{
          "type" => "rollback",
          "sessionId" => native_id,
          "targetTurnOrdinal" => input.target_turn_ordinal
        }

        send_pi_request(state, payload, {:rollback_thread, from, input})
      else
        {:reply, {:error, :missing_native_thread_id}, state}
      end
    end

    def handle_call({:start_turn, input}, _from, state) do
      hs = state.handler_state
      now = DateTime.utc_now()
      native_session_id = input.provider_thread.native_thread_ref.native_id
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

      payload =
        %{
          "type" => "prompt",
          "sessionId" => native_session_id,
          "message" => prompt_text
        }
        |> maybe_put("model", model_id(input[:model_selection]))

      {:noreply, next_state} = send_pi_request(state, payload, {:prompt_turn, input})

      next_hs = %{
        next_state.handler_state
        | active_session_id: native_session_id,
          active_turn: input,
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

      native_session_id =
        (input.provider_thread.native_thread_ref &&
           input.provider_thread.native_thread_ref.native_id) || hs.active_session_id

      payload = %{
        "type" => "steer",
        "sessionId" => native_session_id,
        "message" => input.message.text
      }

      send_pi_request(state, payload, {:steer_turn, from, input})
    end

    def handle_call({:interrupt_turn, input}, from, state) do
      hs = state.handler_state

      native_session_id =
        (input.provider_thread.native_thread_ref &&
           input.provider_thread.native_thread_ref.native_id) || hs.active_session_id

      if is_binary(native_session_id) do
        send_pi_request(
          state,
          %{"type" => "abort", "sessionId" => native_session_id},
          {:interrupt_turn, from}
        )
      else
        {:reply, :ok, state}
      end
    end

    def handle_call({:respond_to_runtime_request, input}, _from, state) do
      hs = state.handler_state

      case Map.pop(hs.pending_ui_requests, input.request_id) do
        {nil, _} ->
          {:reply, :ok, state}

        {%{native_req_id: native_req_id}, rest} ->
          _ =
            StdioJsonLineSession.send_json(state, %{
              "type" => "extension_ui_response",
              "requestId" => native_req_id,
              "decision" => Atom.to_string(input.decision || :decline)
            })

          {:reply, :ok, %{state | handler_state: %{hs | pending_ui_requests: rest}}}
      end
    end

    def handle_call(:session_info, _from, state) do
      hs = state.handler_state

      {:reply,
       {:ok,
        %{
          os_pid: state.os_pid,
          driver: hs.driver,
          active_session_id: hs.active_session_id,
          thread_ids: Map.keys(hs.threads)
        }}, state}
    end

    @impl true
    def handle_json(%{"type" => "response", "id" => id} = msg, state) do
      {pending, state} = StdioJsonLineSession.pop_pending_request(state, id)

      case pending do
        nil ->
          {:noreply, state}

        tag ->
          if Map.get(msg, "success", true) do
            handle_rpc_ok(tag, Map.get(msg, "data", %{}), state)
          else
            handle_rpc_error(tag, Map.get(msg, "error") || "Pi RPC command failed", state)
          end
      end
    end

    def handle_json(%{"type" => "event", "event" => event}, state) when is_map(event) do
      handle_pi_event(event, state)
    end

    def handle_json(%{"type" => type} = event, state) when is_binary(type) do
      handle_pi_event(event, state)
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
            message: "Pi RPC process exited unexpectedly with status #{status}",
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
        {:stop, {:pi_process_exited, status}, state}
      end
    end

    # --- RPC Response Handlers ---

    defp handle_rpc_ok({:ensure_thread, from, input}, data, state) do
      hs = state.handler_state
      now = DateTime.utc_now()
      native_id = Map.get(data, "sessionId") || Ids.new("pi_ses")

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
        | active_session_id: native_id,
          threads: Map.put(hs.threads, native_id, pt)
      }

      {:noreply, %{state | handler_state: next_hs}}
    end

    defp handle_rpc_ok({:resume_thread, from, input}, data, state) do
      hs = state.handler_state

      native_id =
        Map.get(data, "sessionId") ||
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
          %{hs | active_session_id: native_id, threads: Map.put(hs.threads, native_id, pt)}
        else
          hs
        end

      {:noreply, %{state | handler_state: next_hs}}
    end

    defp handle_rpc_ok({:fork_thread, from, input}, data, state) do
      hs = state.handler_state
      now = DateTime.utc_now()
      native_id = Map.get(data, "sessionId") || Ids.new("pi_ses")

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
        | active_session_id: native_id,
          threads: Map.put(hs.threads, native_id, pt)
      }

      {:noreply, %{state | handler_state: next_hs}}
    end

    defp handle_rpc_ok({:rollback_thread, from, input}, data, state) do
      GenServer.reply(
        from,
        {:ok, %{rolled_back_to_ordinal: input.target_turn_ordinal, raw: data}}
      )

      {:noreply, state}
    end

    defp handle_rpc_ok({:prompt_turn, _input}, _data, state), do: {:noreply, state}

    defp handle_rpc_ok({:steer_turn, from, input}, _data, state) do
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

    defp handle_rpc_ok({:interrupt_turn, from}, _data, state) do
      GenServer.reply(from, :ok)
      {:noreply, state}
    end

    defp handle_rpc_error({tag, from, _input}, err, state)
         when tag in [:resume_thread, :fork_thread] do
      GenServer.reply(from, {:error, map_unavailable_thread_error(err)})
      {:noreply, state}
    end

    defp handle_rpc_error({:interrupt_turn, from}, err, state) do
      GenServer.reply(from, {:error, err})
      {:noreply, state}
    end

    defp handle_rpc_error({_tag, from, _input}, err, state) do
      GenServer.reply(from, {:error, err})
      {:noreply, state}
    end

    defp handle_rpc_error({:prompt_turn, turn_input}, err, state) do
      hs = state.handler_state

      emit(hs, %{
        type: :"turn.terminal",
        driver: hs.driver,
        thread_id: turn_input.thread_id,
        provider_thread_id: turn_input.provider_thread.id,
        provider_turn_id: turn_input.provider_turn_id,
        run_ordinal: turn_input.run_ordinal,
        status: :failed,
        failure: Failure.classify(to_string(err)),
        thread_disposition: :reusable
      })

      {:noreply, %{state | handler_state: reset_turn_state(hs)}}
    end

    # --- Inbound Event Stream Handlers ---

    defp handle_pi_event(%{"type" => "message_update"} = ev, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          ame = Map.get(ev, "assistantMessageEvent", ev)

          next_hs =
            case Map.get(ame, "type") do
              "thinking_delta" ->
                append_reasoning_delta(hs, turn, Map.get(ame, "delta", ""))

              _ ->
                append_assistant_delta(hs, turn, Map.get(ame, "delta", ""))
            end

          {:noreply, %{state | handler_state: next_hs}}
      end
    end

    defp handle_pi_event(%{"type" => "tool_execution_start"} = ev, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          {:noreply, %{state | handler_state: emit_tool_item(hs, turn, ev, :running)}}
      end
    end

    defp handle_pi_event(%{"type" => "tool_execution_end"} = ev, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          status = if(Map.get(ev, "isError", false) == true, do: :failed, else: :completed)
          {:noreply, %{state | handler_state: emit_tool_item(hs, turn, ev, status)}}
      end
    end

    defp handle_pi_event(%{"type" => "extension_ui_request"} = ev, state) do
      hs = state.handler_state
      native_req_id = Map.get(ev, "requestId") || Map.get(ev, "id") || Ids.new("pi_ui")

      case hs.active_turn do
        nil ->
          _ =
            StdioJsonLineSession.send_json(state, %{
              "type" => "extension_ui_response",
              "requestId" => native_req_id,
              "decision" => "cancel"
            })

          {:noreply, state}

        turn ->
          policy = Map.get(turn, :runtime_policy) || hs.runtime_policy || RuntimePolicy.new()

          if policy.runtime_mode == :full_access do
            _ =
              StdioJsonLineSession.send_json(state, %{
                "type" => "extension_ui_response",
                "requestId" => native_req_id,
                "decision" => "accept"
              })

            {:noreply, state}
          else
            now = DateTime.utc_now()

            req_id =
              Ids.derive_runtime_request_id(
                hs.driver,
                turn.provider_thread.id,
                "pi:#{native_req_id}"
              )

            req = %RuntimeRequest{
              id: req_id,
              node_id: turn.root_node_id,
              provider_turn_id: turn.provider_turn_id,
              native_request_ref: %ProviderRef{
                native_id: to_string(native_req_id),
                strength: :ephemeral
              },
              kind: :permission,
              status: :pending,
              response_capability: {:live, hs.provider_session_id, [supports_feedback: false]},
              prompt: Map.get(ev, "title") || "Pi confirmation requested",
              options: [
                %{option_id: "accept", label: "Approve", decision: :accept},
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

            pending = Map.put(hs.pending_ui_requests, req_id, %{native_req_id: native_req_id})
            {:noreply, %{state | handler_state: %{hs | pending_ui_requests: pending}}}
          end
      end
    end

    defp handle_pi_event(%{"type" => type} = ev, state)
         when type in ["agent_end", "turn_end", "turn.completed"] do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          aborted? = Map.get(ev, "aborted", false) == true
          stop_reason = Map.get(ev, "stopReason")
          err = Map.get(ev, "error")

          {status, failure, reason} =
            cond do
              aborted? or stop_reason in ["aborted", "interrupted", "cancelled"] ->
                {:interrupted, nil, "Stopped by user."}

              not is_nil(err) or stop_reason == "error" ->
                {:failed, Failure.classify(to_string(err || "Pi turn failed.")), nil}

              true ->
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

    defp handle_pi_event(_ev, state), do: {:noreply, state}

    # --- Helpers ---

    defp send_pi_request(state, payload, pending_tag) do
      {num_id, state} = StdioJsonLineSession.allocate_request_id(state)
      req_id = "pi_req_#{num_id}"
      frame = Map.put(payload, "id", req_id)

      case StdioJsonLineSession.send_json(state, frame) do
        :ok ->
          {:noreply, StdioJsonLineSession.put_pending_request(state, req_id, pending_tag)}

        {:error, reason} ->
          reply_pending_error(pending_tag, reason)
          {:noreply, state}
      end
    end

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

    defp emit_tool_item(hs, turn, ev, status) do
      now = DateTime.utc_now()
      tool_id = Map.get(ev, "toolCallId") || Ids.new("pi_tc")
      tool_name = Map.get(ev, "toolName") || "tool"

      {ordinal, ordinals, next_ord} =
        case Map.get(hs.tool_ordinals, tool_id) do
          nil ->
            {hs.next_item_ordinal, Map.put(hs.tool_ordinals, tool_id, hs.next_item_ordinal),
             hs.next_item_ordinal + 1}

          existing ->
            {existing, hs.tool_ordinals, hs.next_item_ordinal}
        end

      mapped_type =
        case tool_name do
          "bash" -> :command_execution
          "edit" -> :file_change
          "write" -> :file_change
          _ -> :dynamic_tool
        end

      turn_item = %TurnItem{
        id: Ids.derive_turn_item_id(hs.driver, "#{turn.provider_turn_id}:#{tool_id}"),
        thread_id: turn.thread_id,
        run_id: turn.run_id,
        node_id: turn.root_node_id,
        provider_thread_id: turn.provider_thread.id,
        provider_turn_id: turn.provider_turn_id,
        native_item_ref: %ProviderRef{native_id: tool_id, strength: :ephemeral},
        type: mapped_type,
        ordinal: ordinal,
        status: status,
        title: tool_name,
        payload: %{args: Map.get(ev, "args"), result: Map.get(ev, "result")},
        started_at: now,
        completed_at: if(status in [:completed, :failed], do: now, else: nil),
        updated_at: now
      }

      emit(hs, %{type: :"turn_item.updated", driver: hs.driver, turn_item: turn_item})
      %{hs | tool_ordinals: ordinals, next_item_ordinal: next_ord}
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
          assistant_msg: nil,
          reasoning_item: nil,
          tool_ordinals: %{},
          pending_ui_requests: %{}
      }
    end

    defp emit(hs, event) do
      send(hs.event_sink_pid, {:provider_event, hs.provider_session_id, event})
    end

    defp reply_pending_exit({:interrupt_turn, from}, status),
      do: GenServer.reply(from, {:error, {:pi_exited, status}})

    defp reply_pending_exit({_tag, from, _input}, status),
      do: GenServer.reply(from, {:error, {:pi_exited, status}})

    defp reply_pending_exit(_other, _status), do: :ok

    defp reply_pending_error({:interrupt_turn, from}, reason),
      do: GenServer.reply(from, {:error, reason})

    defp reply_pending_error({_tag, from, _input}, reason),
      do: GenServer.reply(from, {:error, reason})

    defp reply_pending_error(_other, _reason), do: :ok

    defp map_unavailable_thread_error(err) when is_binary(err) do
      lower = String.downcase(err)

      if String.contains?(lower, "not found") or String.contains?(lower, "not_found") or
           String.contains?(lower, "unavailable") or String.contains?(lower, "unknown") or
           String.contains?(lower, "missing") do
        :native_thread_unavailable
      else
        err
      end
    end

    defp map_unavailable_thread_error(err), do: err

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

    defp maybe_put(map, _k, nil), do: map
    defp maybe_put(map, k, v), do: Map.put(map, k, v)
  end

  # --- Provider.Adapter Callbacks ---

  @impl true
  def driver(config), do: Map.get(config, :driver, :pi)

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

    with {:ok, pid} <- StdioJsonLineSession.open(input.supervisor, session_opts) do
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

  @doc "Returns live Pi session metadata including OS PID and active thread IDs."
  @spec session_info(pid()) :: {:ok, map()} | {:error, term()}
  def session_info(session_pid), do: GenServer.call(session_pid, :session_info, 10_000)

  @impl true
  def close_session(session_pid), do: StdioJsonLineSession.close(session_pid)
end
