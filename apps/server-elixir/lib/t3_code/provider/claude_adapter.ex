defmodule T3Code.Provider.ClaudeAdapter do
  @moduledoc """
  Native external-process adapter for `claude --output-format stream-json --input-format stream-json`
  speaking NDJSON over stdio via `T3Code.Provider.StdioJsonLineSession`.

  Protocol surface:
  - Outbound NDJSON: `session.init`, `session.resume`, `user`, `interrupt`, `permission_response`
  - Inbound NDJSON: `session.init` / `system` (`subtype: "init"`), `session.resume`,
    `stream_event` / `content_block_delta` (`text_delta`, `thinking_delta`),
    `assistant`, `tool_result`, `permission_request`, `result`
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
    System.find_executable("claude") || "claude"
  end

  @spec default_args() :: [String.t()]
  def default_args do
    ["--output-format", "stream-json", "--input-format", "stream-json", "--verbose"]
  end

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
        can_rollback_thread: false,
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
        supports_native_resume: true,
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
        accepts_system_context: true,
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
        provider_can_rollback_conversation: false,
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
      streamed_text?: false,
      reasoning_item: nil,
      streamed_reasoning?: false,
      tool_ordinals: %{},
      next_item_ordinal: 1,
      pending_permissions: %{},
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
      {req_id, state} = StdioJsonLineSession.allocate_request_id(state)
      req_key = "claude_init_#{req_id}"

      payload =
        %{
          "type" => "session.init",
          "request_id" => req_key,
          "cwd" => cwd
        }
        |> maybe_put("model", model_id(input[:model_selection]))

      case StdioJsonLineSession.send_json(state, payload) do
        :ok ->
          {:noreply,
           StdioJsonLineSession.put_pending_request(state, req_key, {:ensure_thread, from, input})}

        {:error, reason} ->
          {:reply, {:error, reason}, state}
      end
    end

    def handle_call({:resume_thread, input}, from, state) do
      hs = state.handler_state

      native_id =
        input.provider_thread.native_thread_ref &&
          input.provider_thread.native_thread_ref.native_id

      if is_binary(native_id) and native_id != "" do
        policy = input[:runtime_policy] || hs.runtime_policy
        cwd = (policy && policy.cwd) || hs.cwd || File.cwd!()
        {req_id, state} = StdioJsonLineSession.allocate_request_id(state)
        req_key = "claude_resume_#{req_id}"

        payload = %{
          "type" => "session.resume",
          "request_id" => req_key,
          "session_id" => native_id,
          "cwd" => cwd
        }

        case StdioJsonLineSession.send_json(state, payload) do
          :ok ->
            {:noreply,
             StdioJsonLineSession.put_pending_request(
               state,
               req_key,
               {:resume_thread, from, input}
             )}

          {:error, reason} ->
            {:reply, {:error, reason}, state}
        end
      else
        {:reply, {:error, :native_thread_unavailable}, state}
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
          "type" => "user",
          "session_id" => native_session_id,
          "message" => %{
            "role" => "user",
            "content" => [%{"type" => "text", "text" => prompt_text}]
          }
        }
        |> maybe_put("model", model_id(input[:model_selection]))

      case StdioJsonLineSession.send_json(state, payload) do
        :ok ->
          next_hs = %{
            hs
            | active_session_id: native_session_id,
              active_turn: input,
              runtime_policy: Map.get(input, :runtime_policy) || hs.runtime_policy,
              assistant_msg: nil,
              streamed_text?: false,
              reasoning_item: nil,
              streamed_reasoning?: false,
              tool_ordinals: %{},
              next_item_ordinal: 1
          }

          {:reply, :ok, %{state | handler_state: next_hs}}

        {:error, reason} ->
          failure =
            Failure.new(
              class: :transport_error,
              code: "stdio_write_failed",
              message: "Failed to write Claude user turn: #{inspect(reason)}",
              retryable: true
            )

          emit(hs, %{
            type: :"turn.terminal",
            driver: hs.driver,
            thread_id: input.thread_id,
            provider_thread_id: input.provider_thread.id,
            provider_turn_id: input.provider_turn_id,
            run_ordinal: input.run_ordinal,
            status: :failed,
            failure: failure,
            thread_disposition: :broken
          })

          {:reply, {:error, reason}, state}
      end
    end

    def handle_call({:interrupt_turn, input}, _from, state) do
      hs = state.handler_state

      native_session_id =
        (input.provider_thread.native_thread_ref &&
           input.provider_thread.native_thread_ref.native_id) || hs.active_session_id

      if is_binary(native_session_id) do
        {req_id, state} = StdioJsonLineSession.allocate_request_id(state)

        _ =
          StdioJsonLineSession.send_json(state, %{
            "type" => "interrupt",
            "request_id" => "claude_int_#{req_id}",
            "session_id" => native_session_id
          })

        {:reply, :ok, state}
      else
        {:reply, :ok, state}
      end
    end

    def handle_call({:respond_to_runtime_request, input}, _from, state) do
      hs = state.handler_state

      case Map.pop(hs.pending_permissions, input.request_id) do
        {nil, _} ->
          {:reply, :ok, state}

        {%{native_req_id: native_req_id}, rest} ->
          behavior =
            if input.decision in [:accept, :accept_for_session, :accept_always] do
              "allow"
            else
              "deny"
            end

          _ =
            StdioJsonLineSession.send_json(state, %{
              "type" => "permission_response",
              "request_id" => native_req_id,
              "behavior" => behavior,
              "decision" => Atom.to_string(input.decision || :decline)
            })

          {:reply, :ok, %{state | handler_state: %{hs | pending_permissions: rest}}}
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
    def handle_json(%{"type" => "session.init", "request_id" => req_id} = msg, state) do
      case StdioJsonLineSession.pop_pending_request(state, req_id) do
        {{:ensure_thread, from, input}, state} ->
          handle_ensure_thread_ok(from, input, msg, state)

        {nil, state} ->
          {:noreply, state}
      end
    end

    def handle_json(%{"type" => "system", "subtype" => "init"} = msg, state) do
      case find_pending_ensure_thread(state) do
        {req_id, {:ensure_thread, from, input}} ->
          {_, state} = StdioJsonLineSession.pop_pending_request(state, req_id)
          handle_ensure_thread_ok(from, input, msg, state)

        nil ->
          {:noreply, state}
      end
    end

    def handle_json(%{"type" => "session.resume", "request_id" => req_id} = msg, state) do
      case StdioJsonLineSession.pop_pending_request(state, req_id) do
        {{:resume_thread, from, input}, state} ->
          if Map.get(msg, "ok", true) == false or is_binary(Map.get(msg, "error")) do
            GenServer.reply(from, {:error, :native_thread_unavailable})
            {:noreply, state}
          else
            hs = state.handler_state

            native_id =
              Map.get(msg, "session_id") || input.provider_thread.native_thread_ref.native_id

            pt = %{
              input.provider_thread
              | provider_session_id: hs.provider_session_id,
                updated_at: DateTime.utc_now()
            }

            GenServer.reply(from, {:ok, pt})

            next_hs = %{
              hs
              | active_session_id: native_id,
                threads: Map.put(hs.threads, native_id, pt)
            }

            {:noreply, %{state | handler_state: next_hs}}
          end

        {nil, state} ->
          {:noreply, state}
      end
    end

    def handle_json(%{"type" => "stream_event", "event" => event}, state) when is_map(event) do
      handle_json(event, state)
    end

    def handle_json(%{"type" => "content_block_delta", "delta" => delta}, state)
        when is_map(delta) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          next_hs =
            case Map.get(delta, "type") do
              "text_delta" ->
                append_assistant_delta(hs, turn, Map.get(delta, "text", ""), true)

              "thinking_delta" ->
                append_reasoning_delta(hs, turn, Map.get(delta, "thinking", ""), true)

              _ ->
                if is_binary(delta["text"]) do
                  append_assistant_delta(hs, turn, delta["text"], true)
                else
                  hs
                end
            end

          {:noreply, %{state | handler_state: next_hs}}
      end
    end

    def handle_json(%{"type" => "assistant", "message" => %{"content" => blocks}}, state)
        when is_list(blocks) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          next_hs =
            Enum.reduce(blocks, hs, fn block, acc ->
              case Map.get(block, "type") do
                "text" ->
                  if acc.streamed_text? do
                    acc
                  else
                    append_assistant_delta(acc, turn, Map.get(block, "text", ""), false)
                  end

                "thinking" ->
                  if acc.streamed_reasoning? do
                    acc
                  else
                    append_reasoning_delta(acc, turn, Map.get(block, "thinking", ""), false)
                  end

                "tool_use" ->
                  emit_tool_use_block(acc, turn, block)

                _ ->
                  acc
              end
            end)

          {:noreply, %{state | handler_state: next_hs}}
      end
    end

    def handle_json(%{"type" => "tool_result"} = msg, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          {:noreply, %{state | handler_state: emit_tool_result(hs, turn, msg)}}
      end
    end

    def handle_json(%{"type" => "permission_request"} = msg, state) do
      hs = state.handler_state
      native_req_id = Map.get(msg, "request_id") || Ids.new("claude_perm")

      case hs.active_turn do
        nil ->
          _ =
            StdioJsonLineSession.send_json(state, %{
              "type" => "permission_response",
              "request_id" => native_req_id,
              "behavior" => "deny",
              "decision" => "cancel"
            })

          {:noreply, state}

        turn ->
          policy = Map.get(turn, :runtime_policy) || hs.runtime_policy || RuntimePolicy.new()

          if policy.runtime_mode == :full_access do
            _ =
              StdioJsonLineSession.send_json(state, %{
                "type" => "permission_response",
                "request_id" => native_req_id,
                "behavior" => "allow",
                "decision" => "accept"
              })

            {:noreply, state}
          else
            now = DateTime.utc_now()

            req_id =
              Ids.derive_runtime_request_id(
                hs.driver,
                turn.provider_thread.id,
                "claude:#{native_req_id}"
              )

            tool_name = Map.get(msg, "tool_name") || "Tool"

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
              prompt: "Approve #{tool_name}",
              options: [
                %{option_id: "allow", label: "Allow", decision: :accept},
                %{
                  option_id: "allow_session",
                  label: "Allow for session",
                  decision: :accept_for_session
                },
                %{option_id: "deny", label: "Deny", decision: :decline}
              ],
              created_at: now
            }

            emit(hs, %{
              type: :"runtime_request.updated",
              driver: hs.driver,
              thread_id: turn.thread_id,
              runtime_request: req
            })

            pending = Map.put(hs.pending_permissions, req_id, %{native_req_id: native_req_id})
            {:noreply, %{state | handler_state: %{hs | pending_permissions: pending}}}
          end
      end
    end

    def handle_json(%{"type" => "result"} = msg, state) do
      hs = state.handler_state

      case hs.active_turn do
        nil ->
          {:noreply, state}

        turn ->
          subtype = Map.get(msg, "subtype", "success")
          stop_reason = Map.get(msg, "stop_reason")
          is_error = Map.get(msg, "is_error", false) == true

          hs =
            if is_nil(hs.assistant_msg) and is_binary(msg["result"]) and msg["result"] != "" and
                 subtype == "success" and not is_error do
              append_assistant_delta(hs, turn, msg["result"], false)
            else
              hs
            end

          {status, failure, reason} =
            cond do
              subtype in ["interrupted", "cancelled"] or
                  stop_reason in ["interrupted", "cancelled"] ->
                {:interrupted, nil, "Stopped by user."}

              is_error or subtype in ["error", "error_during_execution", "error_max_turns"] ->
                err_text =
                  Map.get(msg, "error") || Map.get(msg, "result") || "Claude turn failed."

                {:failed, Failure.classify(to_string(err_text)), nil}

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

    def handle_json(_frame, state), do: {:noreply, state}

    @impl true
    def handle_exit(status, state) do
      hs = state.handler_state

      state =
        StdioJsonLineSession.fail_pending_requests(state, fn _id, {_tag, from, _input} ->
          GenServer.reply(from, {:error, {:claude_exited, status}})
        end)

      if turn = hs.active_turn do
        finalize_streaming_message(hs)

        failure =
          Failure.new(
            class: :transport_error,
            code: "provider_process_exited",
            message: "Claude CLI process exited unexpectedly with status #{status}",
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
        {:stop, {:claude_process_exited, status}, state}
      end
    end

    # --- Helpers ---

    defp handle_ensure_thread_ok(from, input, msg, state) do
      hs = state.handler_state
      now = DateTime.utc_now()
      native_id = Map.get(msg, "session_id") || Ids.new("claude_ses")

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

    defp find_pending_ensure_thread(state) do
      Enum.find(state.pending_requests, fn
        {_id, {:ensure_thread, _from, _input}} -> true
        _ -> false
      end)
    end

    defp append_assistant_delta(hs, _turn, "", _streamed?), do: hs

    defp append_assistant_delta(hs, turn, chunk, streamed?) do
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
      %{hs | assistant_msg: msg, streamed_text?: hs.streamed_text? or streamed?}
    end

    defp append_reasoning_delta(hs, _turn, "", _streamed?), do: hs

    defp append_reasoning_delta(hs, turn, chunk, streamed?) do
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

      %{
        hs
        | reasoning_item: item,
          streamed_reasoning?: hs.streamed_reasoning? or streamed?,
          next_item_ordinal: next_ord
      }
    end

    defp emit_tool_use_block(hs, turn, block) do
      now = DateTime.utc_now()
      tool_id = Map.get(block, "id") || Ids.new("claude_tc")
      name = Map.get(block, "name") || "Tool"

      {ordinal, ordinals, next_ord} =
        case Map.get(hs.tool_ordinals, tool_id) do
          nil ->
            {hs.next_item_ordinal, Map.put(hs.tool_ordinals, tool_id, hs.next_item_ordinal),
             hs.next_item_ordinal + 1}

          existing ->
            {existing, hs.tool_ordinals, hs.next_item_ordinal}
        end

      turn_item = %TurnItem{
        id: Ids.derive_turn_item_id(hs.driver, "#{turn.provider_turn_id}:#{tool_id}"),
        thread_id: turn.thread_id,
        run_id: turn.run_id,
        node_id: turn.root_node_id,
        provider_thread_id: turn.provider_thread.id,
        provider_turn_id: turn.provider_turn_id,
        native_item_ref: %ProviderRef{native_id: tool_id, strength: :ephemeral},
        type: map_tool_type(name),
        ordinal: ordinal,
        status: :running,
        title: name,
        payload: %{input: Map.get(block, "input")},
        started_at: now,
        updated_at: now
      }

      emit(hs, %{type: :"turn_item.updated", driver: hs.driver, turn_item: turn_item})
      %{hs | tool_ordinals: ordinals, next_item_ordinal: next_ord}
    end

    defp emit_tool_result(hs, turn, msg) do
      now = DateTime.utc_now()
      tool_id = Map.get(msg, "tool_use_id") || Ids.new("claude_tc")
      is_error = Map.get(msg, "is_error", false) == true

      {ordinal, ordinals, next_ord} =
        case Map.get(hs.tool_ordinals, tool_id) do
          nil ->
            {hs.next_item_ordinal, Map.put(hs.tool_ordinals, tool_id, hs.next_item_ordinal),
             hs.next_item_ordinal + 1}

          existing ->
            {existing, hs.tool_ordinals, hs.next_item_ordinal}
        end

      status = if(is_error, do: :failed, else: :completed)

      turn_item = %TurnItem{
        id: Ids.derive_turn_item_id(hs.driver, "#{turn.provider_turn_id}:#{tool_id}"),
        thread_id: turn.thread_id,
        run_id: turn.run_id,
        node_id: turn.root_node_id,
        provider_thread_id: turn.provider_thread.id,
        provider_turn_id: turn.provider_turn_id,
        native_item_ref: %ProviderRef{native_id: tool_id, strength: :ephemeral},
        type: :dynamic_tool,
        ordinal: ordinal,
        status: status,
        title: "Tool result",
        payload: %{output: Map.get(msg, "content")},
        started_at: now,
        completed_at: now,
        updated_at: now
      }

      emit(hs, %{type: :"turn_item.updated", driver: hs.driver, turn_item: turn_item})
      %{hs | tool_ordinals: ordinals, next_item_ordinal: next_ord}
    end

    defp map_tool_type("Bash"), do: :command_execution
    defp map_tool_type("Edit"), do: :file_change
    defp map_tool_type("Write"), do: :file_change
    defp map_tool_type("Grep"), do: :file_search
    defp map_tool_type("Glob"), do: :file_search
    defp map_tool_type(_), do: :dynamic_tool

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
          streamed_text?: false,
          reasoning_item: nil,
          streamed_reasoning?: false,
          tool_ordinals: %{},
          pending_permissions: %{}
      }
    end

    defp emit(hs, event) do
      send(hs.event_sink_pid, {:provider_event, hs.provider_session_id, event})
    end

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
  def driver(config), do: Map.get(config, :driver, :claude)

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
  def start_turn(session_pid, input),
    do: GenServer.call(session_pid, {:start_turn, input}, 10_000)

  @impl true
  def interrupt_turn(session_pid, input),
    do: GenServer.call(session_pid, {:interrupt_turn, input}, 10_000)

  @impl true
  def respond_to_runtime_request(session_pid, input),
    do: GenServer.call(session_pid, {:respond_to_runtime_request, input}, 10_000)

  @doc "Returns live Claude session metadata including OS PID and active thread IDs."
  @spec session_info(pid()) :: {:ok, map()} | {:error, term()}
  def session_info(session_pid), do: GenServer.call(session_pid, :session_info, 10_000)

  @impl true
  def close_session(session_pid), do: StdioJsonLineSession.close(session_pid)
end
