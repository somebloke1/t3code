defmodule T3Code.Provider.OpenAiCompatibleAdapter do
  @moduledoc """
  Zero-dependency OpenAI-compatible HTTP Chat Completions provider adapter
  built on Erlang/OTP `:httpc` and Elixir 1.18 `JSON`, implementing
  `T3Code.Provider.Adapter`.

  Configuration resolution (never hardcodes target URLs, models, or secrets):
  - `:base_url` (or `System.get_env("QWEN_BASE_URL")`) — e.g. `http://host:port/v1`
  - `:default_model` (or `System.get_env("QWEN_MODEL")`) — used when `model_selection.model` is `"Default"` or nil
  - `:api_key` (or `System.get_env("QWEN_API_KEY")`) — sent as an HTTP Authorization header when non-empty
  - `:stream` (boolean, default `false`) — enables SSE streaming (`stream: true`)
  - `:tools` (list of OpenAI tool definitions, default `[]`) — forwarded with `tool_choice: "auto"`
  - `:tool_executor` (`(tool_name, args_map -> {:ok, term()} | {:error, term()}) | nil`) —
    executes declared functions with JSON object arguments. Supervised mode requests
    approval for each call, and Full access executes them automatically. Stored Auto
    and Auto-accept edits settings fall back to Supervised. The loop continues with
    tool results up to `:max_tool_rounds` (default 8).
  - `:request_timeout_ms` (integer, default `60_000`)
  """

  @behaviour T3Code.Provider.Adapter

  alias T3Code.Contracts.{Capabilities, Failure, Ids, RuntimePolicy}

  alias T3Code.Contracts.Domain.{
    ConversationMessage,
    ProviderRef,
    ProviderSession,
    ProviderThread,
    ProviderTurn,
    RuntimeRequest,
    TurnItem
  }

  alias T3Code.Provider.SelectionTransition

  @spec capabilities() :: Capabilities.t()
  def capabilities do
    Capabilities.new(
      sessions: [
        supports_multiple_provider_threads_per_session: true,
        supports_model_switch_in_session: true,
        supports_provider_switching_via_handoff: true,
        supports_runtime_mode_switch_in_session: true,
        pending_requests_survive_restart: false
      ],
      threads: [
        can_create_empty_thread: true,
        can_read_thread_snapshot: true,
        can_rollback_thread: true,
        can_fork_thread: true,
        can_fork_from_turn: true,
        can_fork_from_subagent_thread: false,
        exposes_native_thread_id: false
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
        streams_tool_output: false,
        streams_plan_text: false,
        emits_message_completed: true
      ],
      tools: [
        exposes_tool_item_ids: true,
        emits_tool_started: true,
        emits_tool_completed: true,
        emits_tool_output: true,
        supports_mcp_tools: false,
        supports_dynamic_tool_callbacks: true
      ],
      approvals: [
        supports_command_approval: false,
        supports_file_read_approval: false,
        supports_file_change_approval: false,
        supports_apply_patch_approval: false,
        approvals_have_native_request_ids: false,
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
        provider_can_rollback_conversation: true,
        app_can_capture_git_checkpoints: true,
        app_can_restore_git_checkpoints: true
      ],
      runtime_policy: [
        enforcement: :client_boundary,
        supports_approval_required: true,
        supports_auto_accept_edits: false,
        supports_auto: false,
        supports_full_access: true
      ],
      extensions: [
        supports_native_title_generation: false,
        supports_prompt_suggestions: false,
        supports_structured_output: true,
        supports_usage_accounting: true
      ]
    )
  end

  defmodule Session do
    @moduledoc false
    use GenServer

    @default_request_timeout_ms 60_000
    @default_max_tool_rounds 8
    @runtime_modes [:approval_required, :full_access]

    defstruct [
      :config,
      :provider_session_id,
      :instance_id,
      :driver,
      :event_sink_pid,
      :runtime_policy,
      threads: %{},
      histories: %{},
      active_workers: %{}
    ]

    def start_link(opts) do
      GenServer.start_link(__MODULE__, opts)
    end

    @impl true
    def init(opts) do
      Process.flag(:trap_exit, true)
      cfg = Keyword.fetch!(opts, :config)

      {:ok,
       %__MODULE__{
         config: cfg,
         provider_session_id: Keyword.fetch!(opts, :provider_session_id),
         instance_id: Map.fetch!(cfg, :instance_id),
         driver: Map.get(cfg, :driver, :openai_compatible),
         event_sink_pid: Keyword.fetch!(opts, :event_sink_pid),
         runtime_policy: Keyword.fetch!(opts, :runtime_policy)
       }}
    end

    @impl true
    def handle_call({:ensure_thread, input}, _from, state) do
      now = DateTime.utc_now()

      pt = %ProviderThread{
        id: input.provider_thread_id,
        provider_instance_id: state.instance_id,
        driver: state.driver,
        app_thread_id: input.app_thread_id,
        provider_session_id: state.provider_session_id,
        native_thread_ref: %ProviderRef{native_id: input.provider_thread_id, strength: :weak},
        status: :active,
        created_at: now,
        updated_at: now
      }

      next_state = %{
        state
        | threads: Map.put(state.threads, pt.id, pt),
          histories: Map.put_new(state.histories, pt.id, [])
      }

      {:reply, {:ok, pt}, next_state}
    end

    def handle_call({:resume_thread, input}, _from, state) do
      pt = %{
        input.provider_thread
        | provider_session_id: state.provider_session_id,
          updated_at: DateTime.utc_now()
      }

      histories =
        if Map.has_key?(state.threads, pt.id) do
          state.histories
        else
          restored =
            restore_history_entries(Map.get(input, :conversation_history, []), state.config)

          Map.put(state.histories, pt.id, restored)
        end

      {:reply, {:ok, pt},
       %{state | threads: Map.put(state.threads, pt.id, pt), histories: histories}}
    end

    def handle_call({:fork_thread, input}, _from, state) do
      now = DateTime.utc_now()
      source_id = input.source_provider_thread.id
      from_ordinal = Map.get(input, :from_run_ordinal)
      fallback_history = Map.get(input, :conversation_history, [])

      source_history =
        resolve_fork_history(
          Map.fetch(state.histories, source_id),
          from_ordinal,
          fallback_history,
          state.config
        )

      forked = %ProviderThread{
        id: input.target_provider_thread_id,
        provider_instance_id: state.instance_id,
        driver: state.driver,
        app_thread_id: input.target_app_thread_id,
        provider_session_id: state.provider_session_id,
        native_thread_ref: %ProviderRef{
          native_id: input.target_provider_thread_id,
          strength: :weak
        },
        status: :active,
        created_at: now,
        updated_at: now
      }

      next_state = %{
        state
        | threads: Map.put(state.threads, forked.id, forked),
          histories: Map.put(state.histories, forked.id, source_history)
      }

      {:reply, {:ok, forked}, next_state}
    end

    def handle_call({:rollback_thread, input}, _from, state) do
      pt_id = input.provider_thread.id
      target_ord = input.target_turn_ordinal

      trimmed =
        state.histories
        |> Map.get(pt_id, [])
        |> Enum.filter(fn entry -> entry.run_ordinal <= target_ord end)

      next_state = %{state | histories: Map.put(state.histories, pt_id, trimmed)}
      {:reply, {:ok, %{rolled_back_to_ordinal: target_ord}}, next_state}
    end

    def handle_call({:start_turn, input}, _from, state) do
      thread_id = input.thread_id
      pt_id = input.provider_thread.id
      pturn_id = input.provider_turn_id

      with %ProviderThread{app_thread_id: ^thread_id} <- Map.get(state.threads, pt_id),
           :error <- Map.fetch(state.active_workers, pturn_id),
           {:ok, endpoint} <- resolve_endpoint_config(state.config, input) do
        emit(state, %{
          type: :"provider_turn.updated",
          driver: state.driver,
          thread_id: thread_id,
          provider_turn: %ProviderTurn{
            id: pturn_id,
            provider_thread_id: pt_id,
            node_id: input.root_node_id,
            run_attempt_id: input.attempt_id,
            ordinal: input.run_ordinal,
            status: :running,
            started_at: DateTime.utc_now(),
            model: endpoint.model
          }
        })

        prior_messages =
          state.histories
          |> Map.fetch!(pt_id)
          |> Enum.flat_map(& &1.messages)

        user_messages = build_turn_input_messages(input, state.config)
        turn = %{session: self(), driver: state.driver, input: input, endpoint: endpoint}

        {pid, ref} =
          :erlang.spawn_opt(
            fn -> do_round(turn, prior_messages ++ user_messages, user_messages, 1, 1) end,
            [:link, :monitor]
          )

        worker = %{pid: pid, ref: ref, input: input, pending_approval: nil}
        {:reply, :ok, put_worker(state, pturn_id, worker)}
      else
        {:ok, _worker} -> {:reply, {:error, :turn_already_active}, state}
        {:error, reason} -> {:reply, {:error, reason}, state}
        _ -> {:reply, {:error, :provider_thread_not_found}, state}
      end
    end

    def handle_call({:interrupt_turn, %{provider_turn_id: pturn_id}}, _from, state) do
      case Map.pop(state.active_workers, pturn_id) do
        {nil, _} ->
          {:reply, {:error, :turn_not_active}, state}

        {worker, rest} ->
          interrupt_worker(state, worker, "Stopped by user.")
          {:reply, :ok, %{state | active_workers: rest}}
      end
    end

    def handle_call({:detach_thread, thread_id}, _from, state) do
      {detaching, remaining} =
        Enum.split_with(state.active_workers, fn {_turn_id, worker} ->
          worker.input.thread_id == thread_id
        end)

      for {_turn_id, worker} <- detaching do
        interrupt_worker(state, worker, "Provider session detached.")
      end

      thread_ids = for {id, thread} <- state.threads, thread.app_thread_id == thread_id, do: id

      {:reply, :ok,
       %{
         state
         | active_workers: Map.new(remaining),
           threads: Map.drop(state.threads, thread_ids),
           histories: Map.drop(state.histories, thread_ids)
       }}
    end

    def handle_call({:authorize_tool, pturn_id, call}, {pid, _tag} = from, state) do
      case state.active_workers do
        %{^pturn_id => %{pid: ^pid, pending_approval: nil} = worker} ->
          authorize_tool(state, pturn_id, worker, call, from)

        _ ->
          {:reply, :turn_inactive, state}
      end
    end

    def handle_call({:respond_to_runtime_request, input}, _from, state) do
      %{request_id: request_id, thread_id: thread_id, decision: decision} = input

      pending =
        Enum.find(state.active_workers, fn {_turn_id, worker} ->
          worker.input.thread_id == thread_id and
            match?(%{request: %{id: ^request_id}}, worker.pending_approval)
        end)

      case pending do
        {pturn_id, %{pending_approval: %{request: request, from: from}} = worker} ->
          if turn_active?(worker.input) do
            emit_runtime_request(state, thread_id, %{
              request
              | status: :resolved,
                decision: decision,
                feedback: Map.get(input, :feedback),
                answers: Map.get(input, :answers),
                resolved_at: DateTime.utc_now()
            })

            authorization =
              if decision == :accept, do: :allow, else: {:deny, "Tool call was declined."}

            GenServer.reply(from, authorization)
          else
            GenServer.reply(from, :turn_inactive)
          end

          {:reply, :ok, put_worker(state, pturn_id, %{worker | pending_approval: nil})}

        nil ->
          {:reply, {:error, :runtime_request_not_pending}, state}
      end
    end

    @impl true
    def handle_info({:worker_event, pid, pturn_id, event}, state) do
      if match?(%{^pturn_id => %{pid: ^pid}}, state.active_workers), do: emit(state, event)
      {:noreply, state}
    end

    def handle_info({:worker_finished, pid, pturn_id, result}, state) do
      case state.active_workers do
        %{^pturn_id => %{pid: ^pid, ref: ref, input: input}} ->
          next_state = finish_worker(state, input, result)
          Process.demonitor(ref, [:flush])
          {:noreply, remove_worker(next_state, pturn_id)}

        _ ->
          {:noreply, state}
      end
    end

    def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
      case Enum.find(state.active_workers, fn {_id, info} -> info.ref == ref end) do
        nil ->
          {:noreply, state}

        {pturn_id, %{input: input}} ->
          emit_terminal(state, input, :failed, %{
            failure: Failure.classify("OpenAI-compatible worker exited: #{inspect(reason)}")
          })

          {:noreply, remove_worker(state, pturn_id)}
      end
    end

    def handle_info(_msg, state), do: {:noreply, state}

    @impl true
    def terminate(_reason, state) do
      for {_id, worker} <- state.active_workers, do: Process.exit(worker.pid, :kill)
      for {_id, worker} <- state.active_workers, do: await_worker_exit(worker)
      :ok
    end

    defp put_worker(state, pturn_id, worker) do
      %{state | active_workers: Map.put(state.active_workers, pturn_id, worker)}
    end

    defp remove_worker(state, pturn_id) do
      %{state | active_workers: Map.delete(state.active_workers, pturn_id)}
    end

    defp finish_worker(state, input, {:ok, messages}) do
      entry = %{run_ordinal: input.run_ordinal, messages: messages}
      histories = Map.update!(state.histories, input.provider_thread.id, &(&1 ++ [entry]))
      emit_terminal(state, input, :completed)
      %{state | histories: histories}
    end

    defp finish_worker(state, input, {:error, failure}) do
      emit_terminal(state, input, :failed, %{failure: failure})
      state
    end

    defp finish_worker(state, _input, :turn_inactive), do: state

    defp resolve_fork_history({:ok, live_history}, from_ordinal, fallback_history, cfg)
         when is_integer(from_ordinal) do
      if Enum.any?(live_history, &(&1.run_ordinal == from_ordinal)) do
        live_history
        |> Enum.filter(&(&1.run_ordinal <= from_ordinal))
        |> Enum.map(&%{&1 | run_ordinal: 0})
      else
        restore_history_entries(fallback_history, cfg, force_ordinal: 0)
      end
    end

    defp resolve_fork_history(
           {:ok, [_ | _] = live_history},
           _from_ordinal,
           _fallback_history,
           _cfg
         ) do
      Enum.map(live_history, &%{&1 | run_ordinal: 0})
    end

    defp resolve_fork_history(_missing_or_empty, _from_ordinal, fallback_history, cfg) do
      restore_history_entries(fallback_history, cfg, force_ordinal: 0)
    end

    defp restore_history_entries(entries, cfg, opts \\ []) do
      system = system_messages(cfg)
      force_ordinal = Keyword.get(opts, :force_ordinal)

      Enum.map(entries, fn entry ->
        ordinal = force_ordinal || entry.run_ordinal

        messages =
          Enum.map(entry.messages, fn message ->
            %{"role" => Atom.to_string(message.role), "content" => message.text}
          end)

        prefix = if ordinal == 0, do: [], else: system
        %{run_ordinal: ordinal, messages: prefix ++ messages}
      end)
    end

    defp interrupt_worker(state, worker, reason) do
      Process.exit(worker.pid, :kill)
      await_worker_exit(worker)
      emit_terminal(state, worker.input, :interrupted, %{reason: reason})
    end

    defp await_worker_exit(%{pid: pid, ref: ref}) do
      receive do
        {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
      end
    end

    defp emit_terminal(state, input, status, extra \\ %{}) do
      emit(
        state,
        Map.merge(
          %{
            type: :"turn.terminal",
            driver: state.driver,
            thread_id: input.thread_id,
            provider_thread_id: input.provider_thread.id,
            provider_turn_id: input.provider_turn_id,
            run_ordinal: input.run_ordinal,
            status: status,
            failure: nil,
            thread_disposition: :reusable
          },
          extra
        )
      )
    end

    defp authorize_tool(state, pturn_id, worker, call, from) do
      policy = Map.get(worker.input, :runtime_policy) || state.runtime_policy

      cond do
        not turn_active?(worker.input) ->
          {:reply, :turn_inactive, state}

        not call.function? or not declared_tool?(Map.get(state.config, :tools, []), call.name) ->
          {:reply, {:deny, "Tool is not a declared function."}, state}

        not is_map(call.parsed_arguments) ->
          {:reply, {:deny, "Tool arguments must be a JSON object."}, state}

        true ->
          case tool_disposition(policy) do
            :allow ->
              {:reply, :allow, state}

            :deny ->
              {:reply, {:deny, "Runtime policy blocked the tool call."}, state}

            :ask ->
              request_tool_approval(state, pturn_id, worker, call, from)
          end
      end
    end

    defp declared_tool?(tools, name) when is_list(tools) and is_binary(name) and name != "" do
      Enum.any?(tools, fn
        definition when is_map(definition) ->
          type = Map.get(definition, "type", definition[:type])
          function = Map.get(definition, "function", definition[:function])

          type == "function" and is_map(function) and
            Map.get(function, "name", function[:name]) == name

        _ ->
          false
      end)
    end

    defp declared_tool?(_tools, _name), do: false

    # Function schemas describe arguments. The callback can perform any operation.
    defp tool_disposition(%RuntimePolicy{} = policy) do
      mode = RuntimePolicy.resolve_offered_runtime_mode(policy.runtime_mode, @runtime_modes)

      cond do
        RuntimePolicy.runtime_mode_above?(mode, policy.max_runtime_mode) ->
          :deny

        not unrestricted_sandbox?(policy.sandbox_policy) ->
          :deny

        policy.approval_policy not in [nil, :never, "never"] ->
          :ask

        mode == :full_access ->
          :allow

        is_nil(policy.approval_policy) ->
          :ask

        true ->
          :deny
      end
    end

    defp tool_disposition(_policy), do: :deny

    defp unrestricted_sandbox?(nil), do: true
    defp unrestricted_sandbox?(%{"type" => "dangerFullAccess"}), do: true
    defp unrestricted_sandbox?(%{type: :danger_full_access}), do: true
    defp unrestricted_sandbox?(_), do: false

    defp request_tool_approval(state, pturn_id, worker, call, from) do
      request = %RuntimeRequest{
        id: Ids.runtime_request_id(),
        node_id: worker.input.root_node_id,
        provider_turn_id: pturn_id,
        native_request_ref: %ProviderRef{native_id: call.id, strength: :ephemeral},
        kind: :permission,
        response_capability: {:live, state.provider_session_id, [supports_feedback: false]},
        prompt: "Run #{call.name} with arguments #{JSON.encode!(call.parsed_arguments)}?",
        options: [
          %{decision: :accept, label: "Allow once"},
          %{decision: :decline, label: "Decline"}
        ],
        created_at: DateTime.utc_now()
      }

      emit_runtime_request(state, worker.input.thread_id, request)

      worker = %{worker | pending_approval: %{request: request, from: from}}
      {:noreply, put_worker(state, pturn_id, worker)}
    end

    defp emit_runtime_request(state, thread_id, request) do
      emit(state, %{
        type: :"runtime_request.updated",
        driver: state.driver,
        thread_id: thread_id,
        runtime_request: request
      })
    end

    defp turn_active?(input) do
      case Map.get(input, :turn_active?) do
        check when is_function(check, 0) -> check.()
        nil -> true
      end
    end

    # --- Endpoint Config Resolution (ENV-driven, zero hardcoded URLs/models/keys) ---

    defp resolve_endpoint_config(cfg, input) do
      base_url =
        non_empty(Map.get(cfg, :base_url)) ||
          non_empty(System.get_env("QWEN_BASE_URL"))

      requested_model =
        case input[:model_selection] do
          %{model: m} when is_binary(m) ->
            if m == RuntimePolicy.default_model_sentinel(), do: nil, else: non_empty(m)

          _ ->
            nil
        end

      model =
        requested_model ||
          non_empty(Map.get(cfg, :default_model)) ||
          non_empty(System.get_env("QWEN_MODEL"))

      credential =
        non_empty(Map.get(cfg, :api_key)) ||
          non_empty(System.get_env("QWEN_API_KEY"))

      cond do
        is_nil(base_url) ->
          {:error, :missing_openai_compatible_base_url}

        is_nil(model) ->
          {:error, :missing_openai_compatible_model}

        true ->
          url = String.trim_trailing(base_url, "/") <> "/chat/completions"

          {:ok,
           %{
             url: url,
             model: model,
             credential: credential,
             stream: Map.get(cfg, :stream, false) == true,
             tools: Map.get(cfg, :tools, []),
             tool_choice: Map.get(cfg, :tool_choice, "auto"),
             tool_executor: Map.get(cfg, :tool_executor),
             max_tool_rounds: Map.get(cfg, :max_tool_rounds, @default_max_tool_rounds),
             temperature: Map.get(cfg, :temperature),
             max_tokens: Map.get(cfg, :max_tokens),
             timeout_ms: Map.get(cfg, :request_timeout_ms, @default_request_timeout_ms)
           }}
      end
    end

    defp build_turn_input_messages(input, cfg) do
      user_text =
        case input[:handoff_context] do
          %{summary: summary} when is_binary(summary) and summary != "" ->
            "Context handoff from previous provider:\n#{summary}\n\nUser request:\n#{input.message.text}"

          _ ->
            input.message.text
        end

      system_messages(cfg) ++ [%{"role" => "user", "content" => user_text}]
    end

    defp system_messages(cfg) do
      case non_empty(Map.get(cfg, :system_prompt)) do
        nil -> []
        prompt -> [%{"role" => "system", "content" => prompt}]
      end
    end

    # --- HTTP Turn Execution & Tool Loop ---

    defp do_round(turn, all_messages, turn_messages, round, next_item_ordinal) do
      ensure_turn_active(turn)
      endpoint = turn.endpoint

      body_map =
        %{
          "model" => endpoint.model,
          "messages" => all_messages,
          "stream" => endpoint.stream
        }
        |> maybe_put("tools", if(endpoint.tools != [], do: endpoint.tools, else: nil))
        |> maybe_put(
          "tool_choice",
          if(endpoint.tools != [], do: endpoint.tool_choice, else: nil)
        )
        |> maybe_put("temperature", endpoint.temperature)
        |> maybe_put("max_tokens", endpoint.max_tokens)

      result =
        if endpoint.stream do
          http_post_sse(endpoint, body_map, fn delta ->
            handle_stream_delta(turn, delta)
          end)
        else
          http_post_json(endpoint, body_map)
        end

      case result do
        {:ok, completion} ->
          handle_completion(
            turn,
            all_messages,
            turn_messages,
            round,
            next_item_ordinal,
            completion
          )

        {:error, failure} ->
          worker_finished(turn, {:error, failure})
      end
    end

    defp handle_completion(
           %{driver: driver, endpoint: endpoint, input: input} = turn,
           all_messages,
           turn_messages,
           round,
           next_item_ordinal,
           %{
             content: content,
             reasoning: reasoning,
             tool_calls: tool_calls,
             finish_reason: _finish_reason,
             message_id: streamed_msg_id
           }
         ) do
      now = DateTime.utc_now()

      next_item_ordinal =
        if is_binary(reasoning) and reasoning != "" do
          worker_event(turn, %{
            type: :"turn_item.updated",
            driver: driver,
            turn_item: %TurnItem{
              id: Ids.derive_turn_item_id(driver, "#{input.provider_turn_id}:reasoning:#{round}"),
              thread_id: input.thread_id,
              run_id: input.run_id,
              node_id: input.root_node_id,
              provider_thread_id: input.provider_thread.id,
              provider_turn_id: input.provider_turn_id,
              type: :reasoning,
              ordinal: next_item_ordinal,
              status: :completed,
              title: "Reasoning",
              payload: %{text: reasoning},
              started_at: now,
              completed_at: now,
              updated_at: now
            }
          })

          next_item_ordinal + 1
        else
          next_item_ordinal
        end

      if is_binary(content) and content != "" do
        msg_id = streamed_msg_id || Ids.message_id()

        worker_event(turn, %{
          type: :"message.updated",
          driver: driver,
          message: %ConversationMessage{
            id: msg_id,
            thread_id: input.thread_id,
            run_id: input.run_id,
            node_id: input.root_node_id,
            role: :assistant,
            text: content,
            streaming: false,
            created_at: now,
            updated_at: now
          }
        })
      end

      assistant_wire_msg =
        %{"role" => "assistant", "content" => content || ""}
        |> then(fn m ->
          if tool_calls != [] do
            Map.put(
              m,
              "tool_calls",
              Enum.map(tool_calls, fn tc ->
                %{
                  "id" => tc.id,
                  "type" => "function",
                  "function" => %{"name" => tc.name, "arguments" => tc.raw_arguments}
                }
              end)
            )
          else
            m
          end
        end)

      {tool_result_msgs, next_item_ordinal} =
        Enum.reduce(tool_calls, {[], next_item_ordinal}, fn tc, {msgs_acc, ord} ->
          item_id = Ids.derive_turn_item_id(driver, "#{input.provider_turn_id}:#{tc.id}")

          base_item = %TurnItem{
            id: item_id,
            thread_id: input.thread_id,
            run_id: input.run_id,
            node_id: input.root_node_id,
            provider_thread_id: input.provider_thread.id,
            provider_turn_id: input.provider_turn_id,
            native_item_ref: %ProviderRef{native_id: tc.id, strength: :ephemeral},
            type: :dynamic_tool,
            ordinal: ord,
            status: :running,
            title: tc.name,
            payload: %{
              tool_call_id: tc.id,
              name: tc.name,
              arguments: tc.parsed_arguments,
              raw_arguments: tc.raw_arguments
            },
            started_at: now,
            updated_at: now
          }

          worker_event(turn, %{
            type: :"turn_item.updated",
            driver: driver,
            turn_item: base_item
          })

          if is_function(endpoint.tool_executor, 2) do
            {item_status, output_val} = execute_tool_call(turn, tc)

            done_at = DateTime.utc_now()

            worker_event(turn, %{
              type: :"turn_item.updated",
              driver: driver,
              turn_item: %{
                base_item
                | status: item_status,
                  payload: Map.put(base_item.payload, :output, output_val),
                  completed_at: done_at,
                  updated_at: done_at
              }
            })

            tool_content =
              if is_binary(output_val), do: output_val, else: JSON.encode!(output_val)

            tool_msg = %{
              "role" => "tool",
              "tool_call_id" => tc.id,
              "content" => tool_content
            }

            {msgs_acc ++ [tool_msg], ord + 1}
          else
            worker_event(turn, %{
              type: :"turn_item.updated",
              driver: driver,
              turn_item: %{base_item | status: :completed, completed_at: now, updated_at: now}
            })

            {msgs_acc, ord + 1}
          end
        end)

      updated_turn_msgs = turn_messages ++ [assistant_wire_msg] ++ tool_result_msgs

      if tool_calls != [] and is_function(endpoint.tool_executor, 2) and
           round < endpoint.max_tool_rounds do
        do_round(
          turn,
          all_messages ++ [assistant_wire_msg] ++ tool_result_msgs,
          updated_turn_msgs,
          round + 1,
          next_item_ordinal
        )
      else
        worker_finished(turn, {:ok, updated_turn_msgs})
      end
    end

    defp execute_tool_call(turn, call) do
      case GenServer.call(
             turn.session,
             {:authorize_tool, turn.input.provider_turn_id, call},
             :infinity
           ) do
        :allow ->
          ensure_turn_active(turn)
          invoke_tool(turn.endpoint.tool_executor, call)

        {:deny, reason} ->
          {:failed, %{error: reason}}

        :turn_inactive ->
          abandon_turn(turn)
      end
    end

    defp ensure_turn_active(turn) do
      unless Process.alive?(turn.session) and turn_active?(turn.input), do: abandon_turn(turn)
    end

    defp abandon_turn(turn) do
      worker_finished(turn, :turn_inactive)
      exit(:normal)
    end

    defp invoke_tool(executor, call) do
      case executor.(call.name, call.parsed_arguments) do
        {:ok, output} -> {:completed, output}
        {:error, error} -> {:failed, %{error: inspect(error)}}
        other -> {:completed, other}
      end
    rescue
      error -> {:failed, %{error: Exception.message(error)}}
    end

    defp worker_event(turn, event) do
      send(turn.session, {:worker_event, self(), turn.input.provider_turn_id, event})
    end

    defp worker_finished(turn, result) do
      send(turn.session, {:worker_finished, self(), turn.input.provider_turn_id, result})
    end

    defp handle_stream_delta(%{driver: driver, input: input} = turn, %{
           message_id: msg_id,
           accumulated_text: text
         }) do
      now = DateTime.utc_now()

      worker_event(turn, %{
        type: :"message.updated",
        driver: driver,
        message: %ConversationMessage{
          id: msg_id,
          thread_id: input.thread_id,
          run_id: input.run_id,
          node_id: input.root_node_id,
          role: :assistant,
          text: text,
          streaming: true,
          created_at: now,
          updated_at: now
        }
      })
    end

    # --- HTTP Client (:httpc) ---

    defp http_headers(endpoint) do
      base = [{~c"accept", ~c"application/json"}]

      if is_binary(endpoint.credential) and endpoint.credential != "" do
        [{~c"authorization", String.to_charlist("Bearer" <> " " <> endpoint.credential)} | base]
      else
        base
      end
    end

    defp http_post_json(endpoint, body_map) do
      url = String.to_charlist(endpoint.url)
      headers = http_headers(endpoint)
      payload = JSON.encode!(body_map)

      http_opts = [
        timeout: endpoint.timeout_ms,
        connect_timeout: min(endpoint.timeout_ms, 10_000)
      ]

      case :httpc.request(
             :post,
             {url, headers, ~c"application/json", payload},
             http_opts,
             body_format: :binary
           ) do
        {:ok, {{_ver, status, _reason}, resp_headers, body}} when status in 200..299 ->
          parse_non_stream_response(body, resp_headers)

        {:ok, {{_ver, status, _reason}, resp_headers, body}} ->
          {:error, classify_http_error(status, body, resp_headers)}

        {:error, reason} ->
          {:error, Failure.classify("Transport error: #{inspect(reason)}")}
      end
    end

    defp http_post_sse(endpoint, body_map, on_text_delta) do
      url = String.to_charlist(endpoint.url)
      headers = [{~c"accept", ~c"text/event-stream"} | http_headers(endpoint)]
      payload = JSON.encode!(body_map)

      http_opts = [
        timeout: endpoint.timeout_ms,
        connect_timeout: min(endpoint.timeout_ms, 10_000)
      ]

      case :httpc.request(
             :post,
             {url, headers, ~c"application/json", payload},
             http_opts,
             sync: false,
             stream: :self,
             body_format: :binary
           ) do
        {:ok, req_id} ->
          acc = %{
            buffer: "",
            content: "",
            reasoning: "",
            tool_calls: %{},
            finish_reason: nil,
            message_id: Ids.message_id(),
            status: nil,
            resp_headers: [],
            error_body: ""
          }

          receive_sse_loop(req_id, endpoint.timeout_ms, acc, on_text_delta)

        {:error, reason} ->
          {:error, Failure.classify("Transport error: #{inspect(reason)}")}
      end
    end

    defp receive_sse_loop(req_id, timeout_ms, acc, on_text_delta) do
      receive do
        {:http, {^req_id, :stream_start, headers}} ->
          receive_sse_loop(
            req_id,
            timeout_ms,
            %{acc | status: 200, resp_headers: headers},
            on_text_delta
          )

        {:http, {^req_id, :stream, chunk}} ->
          acc = process_sse_chunk(acc, chunk, on_text_delta)
          receive_sse_loop(req_id, timeout_ms, acc, on_text_delta)

        {:http, {^req_id, :stream_end, _headers}} ->
          tool_calls =
            acc.tool_calls
            |> Enum.sort_by(fn {idx, _} -> idx end)
            |> Enum.map(fn {_idx, tc} -> finalize_tool_call(tc) end)

          {:ok,
           %{
             content: acc.content,
             reasoning: acc.reasoning,
             tool_calls: tool_calls,
             finish_reason: acc.finish_reason || "stop",
             message_id: acc.message_id
           }}

        {:http, {^req_id, {{_ver, status, _reason}, headers, body}}} ->
          if status in 200..299 do
            parse_non_stream_response(body, headers)
          else
            {:error, classify_http_error(status, body, headers)}
          end

        {:http, {^req_id, {:error, reason}}} ->
          {:error, Failure.classify("Transport stream error: #{inspect(reason)}")}
      after
        timeout_ms ->
          :httpc.cancel_request(req_id)
          {:error, Failure.classify("HTTP stream request timed out")}
      end
    end

    defp process_sse_chunk(acc, chunk, on_text_delta) do
      combined = acc.buffer <> chunk
      lines = String.split(combined, ~r/\r?\n/)
      {complete_lines, [remainder]} = Enum.split(lines, -1)

      acc = %{acc | buffer: remainder}

      Enum.reduce(complete_lines, acc, fn line, state ->
        trimmed = String.trim(line)

        case trimmed do
          "data: [DONE]" ->
            state

          "data: " <> json_str ->
            case JSON.decode(json_str) do
              {:ok, %{"choices" => [choice | _]}} ->
                apply_sse_choice(state, choice, on_text_delta)

              _ ->
                state
            end

          _ ->
            state
        end
      end)
    end

    defp apply_sse_choice(state, choice, on_text_delta) do
      delta = Map.get(choice, "delta") || %{}
      finish = Map.get(choice, "finish_reason") || state.finish_reason

      state =
        case Map.get(delta, "content") do
          piece when is_binary(piece) and piece != "" ->
            new_content = state.content <> piece
            on_text_delta.(%{message_id: state.message_id, accumulated_text: new_content})
            %{state | content: new_content}

          _ ->
            state
        end

      state =
        case Map.get(delta, "reasoning_content") || Map.get(delta, "reasoning") do
          piece when is_binary(piece) and piece != "" ->
            %{state | reasoning: state.reasoning <> piece}

          _ ->
            state
        end

      state =
        case Map.get(delta, "tool_calls") do
          list when is_list(list) ->
            merged =
              Enum.reduce(list, state.tool_calls, fn tc_delta, tcs ->
                idx = Map.get(tc_delta, "index", 0)

                existing =
                  Map.get(tcs, idx, %{id: nil, name: "", raw_arguments: "", function?: true})

                func = Map.get(tc_delta, "function") || %{}

                updated = %{
                  id: Map.get(tc_delta, "id") || existing.id || "call_#{idx}",
                  name: existing.name <> (Map.get(func, "name") || ""),
                  raw_arguments: existing.raw_arguments <> (Map.get(func, "arguments") || ""),
                  function?:
                    existing.function? and Map.get(tc_delta, "type", "function") == "function"
                }

                Map.put(tcs, idx, updated)
              end)

            %{state | tool_calls: merged}

          _ ->
            state
        end

      %{state | finish_reason: finish}
    end

    defp parse_non_stream_response(body, _headers) do
      case JSON.decode(body) do
        {:ok, %{"choices" => [choice | _]}} ->
          msg = Map.get(choice, "message") || %{}
          content = Map.get(msg, "content") || ""
          reasoning = Map.get(msg, "reasoning_content") || Map.get(msg, "reasoning") || ""
          finish_reason = Map.get(choice, "finish_reason") || "stop"

          tool_calls =
            (Map.get(msg, "tool_calls") || [])
            |> Enum.with_index()
            |> Enum.map(fn {tc, idx} ->
              func = Map.get(tc, "function") || %{}

              finalize_tool_call(%{
                id: Map.get(tc, "id") || "call_#{idx}",
                name: Map.get(func, "name") || "",
                raw_arguments: Map.get(func, "arguments"),
                function?: Map.get(tc, "type", "function") == "function"
              })
            end)

          {:ok,
           %{
             content: content,
             reasoning: reasoning,
             tool_calls: tool_calls,
             finish_reason: finish_reason,
             message_id: nil
           }}

        {:ok, %{"error" => err}} ->
          msg = if is_map(err), do: Map.get(err, "message") || inspect(err), else: inspect(err)
          {:error, Failure.classify(msg)}

        _ ->
          {:error,
           Failure.classify("Invalid OpenAI-compatible response: #{String.slice(body, 0, 200)}")}
      end
    end

    defp finalize_tool_call(call) do
      raw_args = if is_binary(call.raw_arguments), do: call.raw_arguments, else: ""

      parsed =
        case JSON.decode(raw_args) do
          {:ok, decoded} when is_map(decoded) -> decoded
          _ -> nil
        end

      %{call | raw_arguments: raw_args}
      |> Map.put(:parsed_arguments, parsed)
    end

    defp classify_http_error(status, body, resp_headers) do
      message =
        case JSON.decode(body) do
          {:ok, %{"error" => %{"message" => m}}} when is_binary(m) -> "HTTP #{status}: #{m}"
          _ -> "HTTP #{status}: #{String.slice(body, 0, 200)}"
        end

      reset_at = parse_retry_after(resp_headers)

      cond do
        status == 429 ->
          Failure.new(class: :usage_limit, message: message, code: "429", reset_at: reset_at)

        status in [401, 403] ->
          Failure.new(class: :permission_error, message: message, code: Integer.to_string(status))

        status in [400, 422] ->
          Failure.new(class: :validation_error, message: message, code: Integer.to_string(status))

        status >= 500 ->
          Failure.new(class: :provider_error, message: message, code: Integer.to_string(status))

        true ->
          Failure.classify(message, code: Integer.to_string(status), reset_at: reset_at)
      end
    end

    defp parse_retry_after(headers) when is_list(headers) do
      Enum.find_value(headers, fn {k, v} ->
        if String.downcase(to_string(k)) == "retry-after" do
          case Integer.parse(String.trim(to_string(v))) do
            {secs, ""} when secs >= 0 -> DateTime.add(DateTime.utc_now(), secs, :second)
            _ -> nil
          end
        end
      end)
    end

    defp parse_retry_after(_), do: nil

    defp non_empty(v) when is_binary(v) do
      trimmed = String.trim(v)
      if trimmed == "", do: nil, else: trimmed
    end

    defp non_empty(_), do: nil

    defp maybe_put(map, _key, nil), do: map
    defp maybe_put(map, key, val), do: Map.put(map, key, val)

    defp emit(state, event) do
      send_provider_event(state.event_sink_pid, state.provider_session_id, event)
    end

    defp send_provider_event(sink_pid, ps_id, event) do
      send(sink_pid, {:provider_event, ps_id, event})
    end
  end

  # --- Provider.Adapter Callbacks ---

  @impl true
  def driver(config), do: Map.get(config, :driver, :openai_compatible)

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

    child_spec = %{
      id: {Session, input.provider_session_id},
      start:
        {Session, :start_link,
         [
           [
             config: config,
             provider_session_id: input.provider_session_id,
             event_sink_pid: input.event_sink_pid,
             runtime_policy: input.runtime_policy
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
            runtime_policy: input.runtime_policy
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
  def interrupt_turn(session_pid, input),
    do: GenServer.call(session_pid, {:interrupt_turn, input}, 10_000)

  @impl true
  def detach_thread(session_pid, thread_id),
    do: GenServer.call(session_pid, {:detach_thread, thread_id}, 10_000)

  @impl true
  def respond_to_runtime_request(session_pid, input),
    do: GenServer.call(session_pid, {:respond_to_runtime_request, input}, 10_000)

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
