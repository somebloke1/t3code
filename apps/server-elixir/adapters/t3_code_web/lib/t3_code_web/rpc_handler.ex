defmodule T3CodeWeb.RpcHandler do
  @moduledoc """
  Shared JSON-RPC dispatcher for both `POST /api/v2/rpc` and WebSocket `GET /ws`.
  """

  alias T3Code.Contracts.Domain.ThreadProjection
  alias T3Code.Orchestration.Runtime
  alias T3CodeWeb.{CommandDecoder, WireProjection}

  @type context :: %{
          required(:runtime) => Runtime.t(),
          optional(:command_output_hub) => GenServer.server()
        }

  @spec handle_http(context(), map()) :: {200 | 400, map()}
  def handle_http(ctx, %{"method" => method} = req) when is_binary(method) do
    id = Map.get(req, "id")
    params = Map.get(req, "params", %{})

    case dispatch_sync(ctx, method, params) do
      {:ok, result} ->
        {200, %{id: id, result: result}}

      {:error, error} ->
        {200, %{id: id, error: error}}
    end
  end

  def handle_http(_ctx, req) do
    {400, %{id: Map.get(req, "id"), error: %{code: -32_600, message: "Invalid Request"}}}
  end

  @spec dispatch_sync(context(), String.t(), map()) :: {:ok, term()} | {:error, map()}
  def dispatch_sync(ctx, method, params) when is_map(params) do
    case method do
      "orchestration.v2.getShellSnapshot" ->
        {:ok, WireProjection.shell_snapshot(ctx.runtime)}

      "orchestration.v2.getThreadProjection" ->
        handle_get_thread_projection(ctx.runtime, params)

      "orchestration.v2.dispatchCommand" ->
        handle_dispatch_command(ctx.runtime, params)

      "orchestration.v2.dispatchCohort" ->
        handle_dispatch_cohort(ctx.runtime, params)

      "orchestration.v2.getCohort" ->
        handle_get_cohort(ctx.runtime, params)

      "orchestration.v2.listCohorts" ->
        handle_list_cohorts(ctx.runtime, params)

      "orchestration.v2.compactionStatus" ->
        {:ok, WireProjection.encode_value(Runtime.compaction_status(ctx.runtime))}

      "orchestration.v2.runCompactionSweep" ->
        handle_run_compaction_sweep(ctx.runtime, params)

      method
      when method in [
             "orchestration.v2.subscribeThread",
             "orchestration.v2.subscribeCommandOutput"
           ] ->
        {:error, %{code: -32_601, message: "Method requires WebSocket transport: #{method}"}}

      _ ->
        {:error, %{code: -32_601, message: "Method not found: #{method}"}}
    end
  end

  def dispatch_sync(_ctx, _method, _params) do
    {:error, %{code: -32_602, message: "Invalid params: expected JSON object"}}
  end

  defp handle_get_thread_projection(runtime, params) do
    thread_id = Map.get(params, "threadId") || Map.get(params, "thread_id")

    if is_binary(thread_id) and byte_size(thread_id) > 0 do
      case Runtime.get_projection(runtime, thread_id) do
        %ThreadProjection{} = proj ->
          {:ok, WireProjection.thread_projection(proj)}

        nil ->
          {:error, %{code: -32_004, message: "Thread not found: #{thread_id}"}}
      end
    else
      {:error, %{code: -32_602, message: "Invalid params: threadId is required"}}
    end
  end

  defp handle_dispatch_command(runtime, params) do
    raw_cmd = Map.get(params, "command")

    with true <- is_map(raw_cmd) || {:error, %{code: -32_602, message: "command is required"}},
         {:ok, cmd} <- decode_command(raw_cmd),
         {:ok, result} <- dispatch_to_runtime(runtime, cmd) do
      {:ok, WireProjection.encode_value(result)}
    else
      {:error, %{code: _, message: _} = err} -> {:error, err}
    end
  end

  defp handle_dispatch_cohort(runtime, params) do
    raw_cmd =
      case Map.get(params, "command") do
        cmd when is_map(cmd) -> cmd
        _ -> params
      end

    with {:ok, cmd} <- decode_cohort_command(raw_cmd),
         {:ok, res} <- dispatch_cohort_to_runtime(runtime, cmd) do
      {:ok, WireProjection.encode_value(res)}
    else
      {:error, msg} when is_binary(msg) -> {:error, %{code: -32_602, message: msg}}
      {:error, %{code: _, message: _} = err} -> {:error, err}
    end
  end

  defp handle_get_cohort(runtime, params) do
    cohort_id = Map.get(params, "cohortId") || Map.get(params, "cohort_id")

    if is_binary(cohort_id) and cohort_id != "" do
      case Runtime.get_cohort(runtime, cohort_id) do
        nil -> {:error, %{code: -32_004, message: "Cohort not found: #{cohort_id}"}}
        cohort -> {:ok, WireProjection.encode_value(cohort)}
      end
    else
      {:error, %{code: -32_602, message: "Invalid params: cohortId is required"}}
    end
  end

  defp handle_list_cohorts(runtime, params) do
    parent_id = Map.get(params, "parentThreadId") || Map.get(params, "parent_thread_id")

    opts =
      if is_binary(parent_id) and parent_id != "", do: [parent_thread_id: parent_id], else: []

    {:ok, WireProjection.encode_value(Runtime.list_cohorts(runtime, opts))}
  end

  defp handle_run_compaction_sweep(runtime, params) do
    now_ms = Map.get(params, "nowMs") || Map.get(params, "now_ms") || DateTime.utc_now()
    {:ok, plans} = Runtime.run_compaction_sweep(runtime, now_ms)

    {:ok,
     WireProjection.encode_value(%{plans: plans, status: Runtime.compaction_status(runtime)})}
  end

  @doc """
  Decodes a JSON cohort command map into a safe atom-keyed map for
  `T3Code.Orchestration.Runtime.dispatch_cohort/2` without dynamic atom creation.
  """
  @spec decode_cohort_command(map()) :: {:ok, map()} | {:error, String.t()}
  def decode_cohort_command(raw) when is_map(raw) do
    raw_type = Map.get(raw, "type") || Map.get(raw, :type)

    case decode_cohort_type(raw_type) do
      {:ok, :create_cohort} ->
        with {:ok, cohort_id} <- fetch_req_str(raw, ["cohortId", "cohort_id"], "cohortId"),
             {:ok, parent_id} <-
               fetch_req_str(raw, ["parentThreadId", "parent_thread_id"], "parentThreadId"),
             {:ok, child_ids} <- fetch_child_ids(raw),
             {:ok, wake_policy} <- decode_optional_wake_policy(raw),
             {:ok, parent_mode} <-
               decode_optional_runtime_mode(
                 raw,
                 ["parentRuntimeMode", "parent_runtime_mode"],
                 nil
               ),
             {:ok, child_mode} <-
               decode_optional_runtime_mode(
                 raw,
                 ["childRuntimeMode", "child_runtime_mode"],
                 :inherit
               ),
             {:ok, supported} <- decode_optional_supported_modes(raw) do
          cmd =
            %{
              type: :create_cohort,
              cohort_id: cohort_id,
              parent_thread_id: parent_id,
              child_ids: child_ids,
              wake_policy: wake_policy,
              child_runtime_mode: child_mode
            }
            |> maybe_put(:parent_runtime_mode, parent_mode)
            |> maybe_put(:supported_runtime_modes, supported)

          {:ok, cmd}
        end

      {:ok, :record_child_started} ->
        with {:ok, cohort_id} <- fetch_req_str(raw, ["cohortId", "cohort_id"], "cohortId"),
             {:ok, child_id} <- fetch_req_str(raw, ["childId", "child_id"], "childId") do
          {:ok, %{type: :record_child_started, cohort_id: cohort_id, child_id: child_id}}
        end

      {:ok, :record_child_terminal} ->
        with {:ok, cohort_id} <- fetch_req_str(raw, ["cohortId", "cohort_id"], "cohortId"),
             {:ok, child_id} <- fetch_req_str(raw, ["childId", "child_id"], "childId"),
             {:ok, status} <-
               decode_terminal_status(Map.get(raw, "status") || Map.get(raw, :status)) do
          {:ok,
           %{
             type: :record_child_terminal,
             cohort_id: cohort_id,
             child_id: child_id,
             status: status,
             result: Map.get(raw, "result") || Map.get(raw, :result),
             error: Map.get(raw, "error") || Map.get(raw, :error)
           }}
        end

      {:error, _} = err ->
        err
    end
  end

  defp dispatch_cohort_to_runtime(runtime, cmd) do
    case Runtime.dispatch_cohort(runtime, cmd) do
      {:ok, res} -> {:ok, res}
      {:error, reason} -> {:error, %{code: -32_000, message: format_reason(reason)}}
    end
  end

  defp decode_cohort_type(type)
       when type in [:create_cohort, "create_cohort", "createCohort", "cohort.create"],
       do: {:ok, :create_cohort}

  defp decode_cohort_type(type)
       when type in [
              :record_child_started,
              "record_child_started",
              "recordChildStarted",
              "child.started"
            ],
       do: {:ok, :record_child_started}

  defp decode_cohort_type(type)
       when type in [
              :record_child_terminal,
              "record_child_terminal",
              "recordChildTerminal",
              "child.terminal"
            ],
       do: {:ok, :record_child_terminal}

  defp decode_cohort_type(other),
    do: {:error, "Unsupported cohort command type: #{inspect(other)}"}

  defp decode_optional_wake_policy(raw) do
    case Map.get(raw, "wakePolicy") || Map.get(raw, "wake_policy") || Map.get(raw, :wake_policy) do
      nil ->
        {:ok, :all_settled}

      v when v in [:all_settled, "all_settled", "all-settled"] ->
        {:ok, :all_settled}

      v when v in [:each_completed, "each_completed", "each-completed"] ->
        {:ok, :each_completed}

      v when v in [:first_completed, "first_completed", "first-completed"] ->
        {:ok, :first_completed}

      v
      when v in [
             :on_failure_or_all_settled,
             "on_failure_or_all_settled",
             "on-failure-or-all-settled"
           ] ->
        {:ok, :on_failure_or_all_settled}

      v when v in [:manual, "manual"] ->
        {:ok, :manual}

      other ->
        {:error, "Invalid wakePolicy: #{inspect(other)}"}
    end
  end

  defp decode_optional_runtime_mode(raw, keys, default) do
    value =
      Enum.find_value(keys, fn k ->
        Map.get(raw, k)
      end)

    case value do
      nil -> {:ok, default}
      v -> decode_runtime_mode(v)
    end
  end

  defp decode_runtime_mode(v) when v in [:inherit, "inherit"], do: {:ok, :inherit}

  defp decode_runtime_mode(v)
       when v in [:approval_required, "approval_required", "approval-required"],
       do: {:ok, :approval_required}

  defp decode_runtime_mode(v)
       when v in [:auto_accept_edits, "auto_accept_edits", "auto-accept-edits"],
       do: {:ok, :auto_accept_edits}

  defp decode_runtime_mode(v) when v in [:auto, "auto"], do: {:ok, :auto}

  defp decode_runtime_mode(v) when v in [:full_access, "full_access", "full-access"],
    do: {:ok, :full_access}

  defp decode_runtime_mode(other), do: {:error, "Invalid runtime mode: #{inspect(other)}"}

  defp decode_optional_supported_modes(raw) do
    case Map.get(raw, "supportedRuntimeModes") || Map.get(raw, "supported_runtime_modes") ||
           Map.get(raw, :supported_runtime_modes) do
      nil ->
        {:ok, nil}

      list when is_list(list) ->
        Enum.reduce_while(list, {:ok, []}, fn entry, {:ok, acc} ->
          case decode_runtime_mode(entry) do
            {:ok, :inherit} -> {:halt, {:error, "supportedRuntimeModes cannot contain inherit"}}
            {:ok, mode} -> {:cont, {:ok, [mode | acc]}}
            {:error, _} = err -> {:halt, err}
          end
        end)
        |> case do
          {:ok, modes} -> {:ok, Enum.reverse(modes)}
          err -> err
        end

      other ->
        {:error, "Invalid supportedRuntimeModes: #{inspect(other)}"}
    end
  end

  defp decode_terminal_status(v) when v in [:completed, "completed"], do: {:ok, :completed}
  defp decode_terminal_status(v) when v in [:failed, "failed"], do: {:ok, :failed}
  defp decode_terminal_status(v) when v in [:cancelled, "cancelled"], do: {:ok, :cancelled}
  defp decode_terminal_status(v) when v in [:interrupted, "interrupted"], do: {:ok, :interrupted}
  defp decode_terminal_status(other), do: {:error, "Invalid terminal status: #{inspect(other)}"}

  defp fetch_req_str(raw, keys, label) do
    case Enum.find_value(keys, &Map.get(raw, &1)) do
      val when is_binary(val) and byte_size(val) > 0 -> {:ok, val}
      _ -> {:error, "Invalid params: #{label} is required"}
    end
  end

  defp fetch_child_ids(raw) do
    case Map.get(raw, "childIds") || Map.get(raw, "child_ids") || Map.get(raw, :child_ids) do
      list when is_list(list) and list != [] ->
        if Enum.all?(list, &(is_binary(&1) and &1 != "")) do
          {:ok, list}
        else
          {:error, "Invalid params: childIds must contain non-empty strings"}
        end

      _ ->
        {:error, "Invalid params: childIds must be a non-empty list"}
    end
  end

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, val), do: Map.put(map, key, val)

  defp decode_command(raw_cmd) do
    case CommandDecoder.decode(raw_cmd) do
      {:ok, cmd} -> {:ok, cmd}
      {:error, msg} -> {:error, %{code: -32_602, message: msg}}
    end
  end

  defp dispatch_to_runtime(runtime, cmd) do
    case Runtime.dispatch(runtime, cmd) do
      {:ok, res} -> {:ok, res}
      {:error, reason} -> {:error, %{code: -32_000, message: format_reason(reason)}}
    end
  end

  defp format_reason(reason) when is_binary(reason), do: reason
  defp format_reason(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp format_reason(reason), do: inspect(reason)
end
