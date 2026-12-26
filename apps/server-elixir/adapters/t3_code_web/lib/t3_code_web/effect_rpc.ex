defmodule T3CodeWeb.EffectRpc do
  @moduledoc """
  Encodes Effect RPC JSON (`RpcSerialization.layerJson`) frames and dispatches
  upstream T3 Code `v0.1.17` unary RPC tags against the Elixir runtime.
  """

  alias T3Code.Contracts.Domain.ThreadProjection
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.{Runtime, Store}
  alias T3CodeWeb.{CommandDecoder, ProjectRegistry, RpcHandler, UpstreamCompat, WireProjection}

  @spec pong() :: map()
  def pong, do: %{"_tag" => "Pong"}

  @spec exit_success(term(), term()) :: map()
  def exit_success(request_id, value) do
    %{
      "_tag" => "Exit",
      "requestId" => request_id,
      "exit" => %{"_tag" => "Success", "value" => value}
    }
  end

  @spec exit_failure(term(), String.t(), String.t(), map()) :: map()
  def exit_failure(request_id, tag, message, extra \\ %{}) do
    error =
      extra
      |> Map.put("_tag", tag)
      |> Map.put("message", message)

    %{
      "_tag" => "Exit",
      "requestId" => request_id,
      "exit" => %{
        "_tag" => "Failure",
        "cause" => [
          %{
            "_tag" => "Fail",
            "error" => error
          }
        ]
      }
    }
  end

  @spec chunk(term(), [term()]) :: map()
  def chunk(request_id, values) when is_list(values) do
    %{
      "_tag" => "Chunk",
      "requestId" => request_id,
      "values" => values
    }
  end

  @doc """
  Dispatches a unary upstream Effect RPC tag.
  Returns `{:ok, value}` or `{:error, error_tag, message}`.
  """
  @spec dispatch_unary(map(), String.t(), map()) ::
          {:ok, term()} | {:error, String.t(), String.t()}
  def dispatch_unary(ctx, tag, payload) when is_map(payload) do
    case tag do
      "server.getConfig" ->
        {:ok, UpstreamCompat.server_config(ctx.runtime, ctx.server_meta)}

      "server.getProviderRuntimeModeLimits" ->
        {:ok, %{limits: []}}

      "server.refreshProviders" ->
        providers =
          if Map.get(payload, "omitProviders") == true do
            []
          else
            UpstreamCompat.providers_config(ctx.runtime)
          end

        {:ok, %{providers: providers}}

      "orchestration.launchThread" ->
        handle_launch_thread(ctx, payload)

      "orchestration.dispatchCommand" ->
        handle_dispatch_command(ctx.runtime, payload)

      "orchestration.dispatchCohort" ->
        handle_dispatch_cohort(ctx.runtime, payload)

      "orchestration.getCohort" ->
        handle_get_cohort(ctx.runtime, payload)

      "orchestration.listCohorts" ->
        handle_list_cohorts(ctx.runtime, payload)

      "orchestration.compactionStatus" ->
        {:ok, WireProjection.encode_value(Runtime.compaction_status(ctx.runtime))}

      "orchestration.getThreadProjection" ->
        handle_get_thread_projection(ctx.runtime, payload)

      "orchestration.getArchivedShellSnapshot" ->
        {:ok, UpstreamCompat.archived_shell_snapshot(ctx.runtime, ctx.project_registry)}

      "orchestration.getThreadTitles" ->
        handle_get_thread_titles(ctx.runtime, payload)

      "orchestration.getThreadLinkMetadata" ->
        handle_get_thread_link_metadata(ctx.runtime, payload)

      "orchestration.getWorktreeThreadIds" ->
        handle_get_worktree_thread_ids(ctx.runtime, payload)

      "orchestration.forceStopThread" ->
        handle_force_stop_thread(ctx.runtime, payload)

      "projects.mutate" ->
        handle_projects_mutate(ctx.project_registry, payload)

      "projects.readFile" ->
        handle_projects_read_file(payload)

      "server.probe" ->
        {:ok, %{serverTime: DateTime.utc_now() |> DateTime.to_iso8601()}}

      "server.reportClientActivity" ->
        {:ok, nil}

      "assets.createUrl" ->
        {:error, "AssetAccessError", "Asset not available"}

      _ ->
        {:error, "MethodNotFoundError", "Unsupported Effect RPC tag: #{tag}"}
    end
  end

  def dispatch_unary(_ctx, _tag, _payload) do
    {:error, "InvalidParamsError", "RPC payload must be a JSON object"}
  end

  defp handle_projects_read_file(payload) do
    rel = Map.get(payload, "relativePath") || ""
    allow_missing = Map.get(payload, "allowMissing") == true
    cwd = Map.get(payload, "cwd")

    cond do
      rel == "" ->
        {:error, "InvalidParamsError", "relativePath is required"}

      is_binary(cwd) and File.regular?(Path.join(cwd, rel)) ->
        expanded_cwd = Path.expand(cwd)
        expanded_target = Path.expand(rel, expanded_cwd)

        if String.starts_with?(expanded_target, expanded_cwd <> "/") do
          contents = File.read!(expanded_target)

          {:ok,
           %{
             relativePath: rel,
             contents: contents,
             byteLength: byte_size(contents),
             truncated: false,
             exists: true,
             readOnly: true
           }}
        else
          {:error, "ProjectFileError", "workspace_path_outside_root"}
        end

      allow_missing ->
        {:ok,
         %{
           relativePath: rel,
           contents: "",
           byteLength: 0,
           truncated: false,
           exists: false
         }}

      true ->
        {:error, "ProjectFileError", "file_not_found"}
    end
  end

  defp handle_launch_thread(ctx, payload) do
    runtime = ctx.runtime
    project_id = Map.get(payload, "projectId")
    title = Map.get(payload, "title") || "New thread"
    requested_tid = Map.get(payload, "threadId")
    ms_raw = Map.get(payload, "modelSelection") || %{}
    instance_id = Map.get(ms_raw, "instanceId")
    model = Map.get(ms_raw, "model") || "default"
    raw_opts = Map.get(ms_raw, "options")
    opts_map = if is_map(raw_opts), do: raw_opts, else: %{}

    runtime_mode = decode_launch_runtime_mode(Map.get(payload, "runtimeMode"))
    interaction_mode = decode_launch_interaction_mode(Map.get(payload, "interactionMode"))

    worktree_path =
      case Map.get(payload, "workspaceStrategy") do
        %{"worktreePath" => wp} when is_binary(wp) and wp != "" -> wp
        %{"cwd" => cwd} when is_binary(cwd) and cwd != "" -> cwd
        _ -> project_workspace_root(ctx.project_registry, runtime, project_id)
      end

    existing =
      if is_binary(requested_tid) and requested_tid != "" do
        Runtime.get_projection(runtime, requested_tid)
      else
        nil
      end

    {resumed?, thread_id_res} =
      case existing do
        %ThreadProjection{thread: %{id: tid}} ->
          {true, {:ok, tid}}

        nil ->
          cmd =
            %{
              type: :"thread.create",
              project_id: project_id,
              provider_instance_id: instance_id,
              title: title,
              runtime_mode: runtime_mode,
              interaction_mode: interaction_mode,
              model_selection: ModelSelection.new(instance_id, model, opts_map),
              created_by: :user,
              creation_source: :user
            }
            |> then(fn c ->
              if is_binary(requested_tid) and requested_tid != "",
                do: Map.put(c, :thread_id, requested_tid),
                else: c
            end)
            |> then(fn c ->
              if is_binary(worktree_path) and worktree_path != "",
                do: Map.put(c, :worktree_path, worktree_path),
                else: c
            end)

          case Runtime.dispatch(runtime, cmd) do
            {:ok, %{result: %{thread_id: tid}}} -> {false, {:ok, tid}}
            {:error, reason} -> {false, {:error, reason}}
          end
      end

    with {:ok, thread_id} <- thread_id_res,
         :ok <- maybe_dispatch_initial_message(runtime, thread_id, payload),
         %ThreadProjection{} = proj <- Runtime.get_projection(runtime, thread_id) do
      {:ok,
       %{
         threadId: thread_id,
         projection: UpstreamCompat.thread_projection(proj),
         resumed: resumed?,
         sequence: UpstreamCompat.latest_sequence(runtime)
       }}
    else
      {:error, reason} ->
        {:error, "OrchestrationV2ThreadLaunchError", format_reason(reason)}

      nil ->
        {:error, "OrchestrationV2ThreadLaunchError", "Thread projection missing after launch"}
    end
  end

  defp maybe_dispatch_initial_message(runtime, thread_id, payload) do
    case Map.get(payload, "initialMessage") do
      %{"text" => text} = msg when is_binary(text) and text != "" ->
        cmd =
          %{
            type: :"message.dispatch",
            thread_id: thread_id,
            text: text
          }
          |> then(fn c ->
            case Map.get(msg, "messageId") do
              mid when is_binary(mid) and mid != "" -> Map.put(c, :message_id, mid)
              _ -> c
            end
          end)

        case Runtime.dispatch(runtime, cmd) do
          {:ok, _} -> :ok
          {:error, reason} -> {:error, reason}
        end

      _ ->
        :ok
    end
  end

  defp project_workspace_root(registry, runtime, project_id) do
    ProjectRegistry.list(registry, runtime)
    |> Enum.find(&(&1.id == project_id))
    |> case do
      %{workspaceRoot: root} when is_binary(root) -> root
      _ -> nil
    end
  end

  defp decode_launch_runtime_mode("approval-required"), do: :approval_required
  defp decode_launch_runtime_mode("approval_required"), do: :approval_required
  defp decode_launch_runtime_mode("auto-accept-edits"), do: :auto_accept_edits
  defp decode_launch_runtime_mode("auto_accept_edits"), do: :auto_accept_edits
  defp decode_launch_runtime_mode("auto"), do: :auto
  defp decode_launch_runtime_mode(_), do: :full_access

  defp decode_launch_interaction_mode("plan"), do: :plan
  defp decode_launch_interaction_mode(_), do: :default

  @upstream_only_command_fields [
    "titleSeed",
    "context",
    "deliveryIntent",
    "sourcePlanRef",
    "notification",
    "guestMessageId",
    "linkedSender",
    "idleCompaction",
    "manualContinuationOfRunId",
    "steerFollowUpOfRunId",
    "steerFollowUpAfterRunOrdinal",
    "usageLimitRecoveryRequestId",
    "delegatedCompletion",
    "scheduledTaskId",
    "senderThreadId"
  ]

  defp handle_dispatch_command(runtime, payload) do
    raw_cmd =
      case Map.get(payload, "command") do
        cmd when is_map(cmd) -> cmd
        _ -> payload
      end

    normalized = normalize_upstream_command(raw_cmd)

    with {:ok, cmd} <- decode_command(normalized),
         {:ok, _res} <- dispatch_runtime(runtime, cmd) do
      {:ok, %{sequence: UpstreamCompat.latest_sequence(runtime)}}
    end
  end

  defp normalize_upstream_command(raw_cmd) do
    raw_cmd
    |> maybe_map_delivery_intent()
    |> Map.drop(@upstream_only_command_fields)
  end

  defp maybe_map_delivery_intent(cmd) do
    if Map.has_key?(cmd, "dispatchMode") or Map.has_key?(cmd, :dispatch_mode) do
      cmd
    else
      case Map.get(cmd, "deliveryIntent") do
        "steer" -> Map.put(cmd, "dispatchMode", %{"type" => "steer_active"})
        "restart" -> Map.put(cmd, "dispatchMode", %{"type" => "restart_active"})
        _ -> cmd
      end
    end
  end

  defp handle_dispatch_cohort(runtime, payload) do
    raw_cmd =
      case Map.get(payload, "command") do
        cmd when is_map(cmd) -> cmd
        _ -> payload
      end

    with {:ok, cmd} <- RpcHandler.decode_cohort_command(raw_cmd),
         {:ok, res} <- Runtime.dispatch_cohort(runtime, cmd) do
      {:ok, WireProjection.encode_value(res)}
    else
      {:error, reason} ->
        {:error, "OrchestrationV2DispatchCohortError", format_reason(reason)}
    end
  end

  defp handle_get_cohort(runtime, payload) do
    cohort_id = Map.get(payload, "cohortId") || Map.get(payload, "cohort_id")

    if is_binary(cohort_id) and cohort_id != "" do
      case Runtime.get_cohort(runtime, cohort_id) do
        nil -> {:error, "CohortNotFoundError", "Cohort not found: #{cohort_id}"}
        cohort -> {:ok, WireProjection.encode_value(cohort)}
      end
    else
      {:error, "InvalidParamsError", "cohortId is required"}
    end
  end

  defp handle_list_cohorts(runtime, payload) do
    parent_id = Map.get(payload, "parentThreadId") || Map.get(payload, "parent_thread_id")

    opts =
      if is_binary(parent_id) and parent_id != "", do: [parent_thread_id: parent_id], else: []

    {:ok, WireProjection.encode_value(Runtime.list_cohorts(runtime, opts))}
  end

  defp handle_get_thread_projection(runtime, payload) do
    thread_id = Map.get(payload, "threadId") || Map.get(payload, "thread_id")

    if is_binary(thread_id) and thread_id != "" do
      case Runtime.get_projection(runtime, thread_id) do
        %ThreadProjection{} = proj ->
          {:ok, WireProjection.thread_projection(proj)}

        nil ->
          {:error, "OrchestrationV2GetThreadProjectionError", "Thread not found: #{thread_id}"}
      end
    else
      {:error, "OrchestrationV2GetThreadProjectionError", "threadId is required"}
    end
  end

  defp handle_get_thread_titles(runtime, payload) do
    ids = Map.get(payload, "threadIds", [])

    titles =
      if is_list(ids) do
        Enum.reduce(ids, %{}, fn id, acc ->
          case is_binary(id) && Runtime.get_projection(runtime, id) do
            %ThreadProjection{thread: %{deleted_at: nil, title: title}} ->
              Map.put(acc, id, title)

            _ ->
              acc
          end
        end)
      else
        %{}
      end

    {:ok, titles}
  end

  defp handle_get_thread_link_metadata(runtime, payload) do
    thread_id = Map.get(payload, "threadId") || Map.get(payload, "thread_id")

    case is_binary(thread_id) && Runtime.get_projection(runtime, thread_id) do
      %ThreadProjection{thread: %{deleted_at: nil, title: title, project_id: pid}} ->
        {:ok, %{title: title, projectId: pid}}

      _ ->
        {:error, "ThreadNotFoundError", "Thread not found: #{inspect(thread_id)}"}
    end
  end

  defp handle_get_worktree_thread_ids(runtime, payload) do
    worktree_path = Map.get(payload, "worktreePath")

    ids =
      if is_binary(worktree_path) and worktree_path != "" do
        runtime.store
        |> Store.list_projections()
        |> Enum.filter(fn %ThreadProjection{thread: t} ->
          is_nil(t.deleted_at) and t.worktree_path == worktree_path
        end)
        |> Enum.map(& &1.thread.id)
        |> Enum.sort()
      else
        []
      end

    {:ok, ids}
  end

  defp handle_force_stop_thread(runtime, payload) do
    thread_id = Map.get(payload, "threadId")

    if is_binary(thread_id) and thread_id != "" do
      case Runtime.dispatch(runtime, %{type: :"thread.stop", thread_id: thread_id}) do
        {:ok, res} -> {:ok, WireProjection.encode_value(res)}
        {:error, reason} -> {:error, "OrchestrationV2ForceStopError", format_reason(reason)}
      end
    else
      {:error, "OrchestrationV2ForceStopError", "threadId is required"}
    end
  end

  defp handle_projects_mutate(registry, payload) do
    case ProjectRegistry.mutate(registry, payload) do
      {:ok, proj} -> {:ok, proj}
      {:error, reason} -> {:error, "ProjectMutationError", format_reason(reason)}
    end
  end

  defp decode_command(raw_cmd) do
    case CommandDecoder.decode(raw_cmd) do
      {:ok, cmd} -> {:ok, cmd}
      {:error, msg} -> {:error, "OrchestrationV2DispatchCommandError", msg}
    end
  end

  defp dispatch_runtime(runtime, cmd) do
    case Runtime.dispatch(runtime, cmd) do
      {:ok, res} -> {:ok, res}
      {:error, reason} -> {:error, "OrchestrationV2DispatchCommandError", format_reason(reason)}
    end
  end

  defp format_reason(reason) when is_binary(reason), do: reason
  defp format_reason(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp format_reason(reason), do: inspect(reason)
end
