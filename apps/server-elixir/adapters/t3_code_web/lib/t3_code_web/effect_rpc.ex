defmodule T3CodeWeb.EffectRpc do
  @moduledoc """
  Encodes Effect RPC JSON (`RpcSerialization.layerJson`) frames and dispatches
  upstream T3 Code `v0.1.17` unary RPC tags against the Elixir runtime.
  """

  alias T3Code.Contracts.Domain.ThreadProjection
  alias T3Code.Orchestration.{Runtime, Store}
  alias T3CodeWeb.{CommandDecoder, ProjectRegistry, UpstreamCompat, WireProjection}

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

  @spec exit_failure(term(), String.t(), String.t()) :: map()
  def exit_failure(request_id, tag, message) do
    %{
      "_tag" => "Exit",
      "requestId" => request_id,
      "exit" => %{
        "_tag" => "Failure",
        "cause" => %{
          "_tag" => "Fail",
          "error" => %{"_tag" => tag, "message" => message}
        }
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

      "orchestration.dispatchCommand" ->
        handle_dispatch_command(ctx.runtime, payload)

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

      _ ->
        {:error, "MethodNotFoundError", "Unsupported Effect RPC tag: #{tag}"}
    end
  end

  def dispatch_unary(_ctx, _tag, _payload) do
    {:error, "InvalidParamsError", "RPC payload must be a JSON object"}
  end

  defp handle_dispatch_command(runtime, payload) do
    raw_cmd =
      case Map.get(payload, "command") do
        cmd when is_map(cmd) -> cmd
        _ -> payload
      end

    with {:ok, cmd} <- decode_command(raw_cmd),
         {:ok, _res} <- dispatch_runtime(runtime, cmd) do
      {:ok, %{sequence: UpstreamCompat.latest_sequence(runtime)}}
    end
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
