defmodule T3CodeWeb.CommandDecoder do
  @moduledoc """
  Safely decodes JSON command maps into `T3Code.Orchestration.Orchestrator`
  command maps using explicit allowlists (never calling `String.to_atom/1`).
  """

  alias T3Code.Contracts.Failure
  alias T3Code.Contracts.RuntimePolicy.ModelSelection

  @command_types %{
    "thread.create" => :"thread.create",
    "thread.fork" => :"thread.fork",
    "thread.archive" => :"thread.archive",
    "thread.unarchive" => :"thread.unarchive",
    "thread.delete" => :"thread.delete",
    "thread.metadata.update" => :"thread.metadata.update",
    "thread.runtime-mode.set" => :"thread.runtime-mode.set",
    "thread.interaction-mode.set" => :"thread.interaction-mode.set",
    "thread.model-selection.set" => :"thread.model-selection.set",
    "provider.switch" => :"provider.switch",
    "message.dispatch" => :"message.dispatch",
    "prepared-run.release" => :"prepared-run.release",
    "prepared-run.fail" => :"prepared-run.fail",
    "queued-run.start" => :"queued-run.start",
    "queue.resume" => :"queue.resume",
    "queued-run.cancel" => :"queued-run.cancel",
    "queued-run.edit" => :"queued-run.edit",
    "queued-run.reorder" => :"queued-run.reorder",
    "queued-message.promote-to-steer" => :"queued-message.promote-to-steer",
    "run.interrupt" => :"run.interrupt",
    "thread.stop" => :"thread.stop",
    "subagent.stop" => :"subagent.stop",
    "runtime-request.respond" => :"runtime-request.respond",
    "provider-session.detach" => :"provider-session.detach",
    "checkpoint.rollback" => :"checkpoint.rollback"
  }

  @command_keys %{
    "type" => :type,
    "commandId" => :command_id,
    "command_id" => :command_id,
    "threadId" => :thread_id,
    "thread_id" => :thread_id,
    "sourceThreadId" => :source_thread_id,
    "source_thread_id" => :source_thread_id,
    "projectId" => :project_id,
    "project_id" => :project_id,
    "title" => :title,
    "providerInstanceId" => :provider_instance_id,
    "provider_instance_id" => :provider_instance_id,
    "targetProviderInstanceId" => :target_provider_instance_id,
    "target_provider_instance_id" => :target_provider_instance_id,
    "modelSelection" => :model_selection,
    "model_selection" => :model_selection,
    "runtimeMode" => :runtime_mode,
    "runtime_mode" => :runtime_mode,
    "interactionMode" => :interaction_mode,
    "interaction_mode" => :interaction_mode,
    "branch" => :branch,
    "worktreePath" => :worktree_path,
    "worktree_path" => :worktree_path,
    "tags" => :tags,
    "group" => :group,
    "lineage" => :lineage,
    "delegatedFrom" => :delegated_from,
    "delegated_from" => :delegated_from,
    "createdBy" => :created_by,
    "created_by" => :created_by,
    "creationSource" => :creation_source,
    "creation_source" => :creation_source,
    "fromRunId" => :from_run_id,
    "from_run_id" => :from_run_id,
    "fromCheckpointId" => :from_checkpoint_id,
    "from_checkpoint_id" => :from_checkpoint_id,
    "text" => :text,
    "attachments" => :attachments,
    "dispatchMode" => :dispatch_mode,
    "dispatch_mode" => :dispatch_mode,
    "freshContext" => :fresh_context,
    "fresh_context" => :fresh_context,
    "explicitQueue" => :explicit_queue,
    "explicit_queue" => :explicit_queue,
    "outputSchema" => :output_schema,
    "output_schema" => :output_schema,
    "runId" => :run_id,
    "run_id" => :run_id,
    "queuedRunId" => :queued_run_id,
    "queued_run_id" => :queued_run_id,
    "targetRunId" => :target_run_id,
    "target_run_id" => :target_run_id,
    "orderedRunIds" => :ordered_run_ids,
    "ordered_run_ids" => :ordered_run_ids,
    "reason" => :reason,
    "holdQueue" => :hold_queue,
    "hold_queue" => :hold_queue,
    "subagentId" => :subagent_id,
    "subagent_id" => :subagent_id,
    "requestId" => :request_id,
    "request_id" => :request_id,
    "decision" => :decision,
    "feedback" => :feedback,
    "answers" => :answers,
    "providerSessionId" => :provider_session_id,
    "provider_session_id" => :provider_session_id,
    "checkpointId" => :checkpoint_id,
    "checkpoint_id" => :checkpoint_id,
    "restoreFiles" => :restore_files,
    "restore_files" => :restore_files,
    "failure" => :failure,
    "messageId" => :message_id,
    "message_id" => :message_id
  }

  @runtime_modes %{
    "approval_required" => :approval_required,
    "approval-required" => :approval_required,
    "auto_accept_edits" => :auto_accept_edits,
    "auto-accept-edits" => :auto_accept_edits,
    "auto" => :auto,
    "full_access" => :full_access,
    "full-access" => :full_access
  }

  @interaction_modes %{
    "default" => :default,
    "plan" => :plan
  }

  @dispatch_mode_types %{
    "start_immediately" => :start_immediately,
    "queue_after_active" => :queue_after_active,
    "steer_active" => :steer_active,
    "restart_active" => :restart_active,
    "defer_start" => :defer_start
  }

  @approval_decisions %{
    "accept" => :accept,
    "accept_for_session" => :accept_for_session,
    "accept_always" => :accept_always,
    "decline" => :decline,
    "cancel" => :cancel
  }

  @actor_atoms %{
    "user" => :user,
    "system" => :system,
    "agent" => :agent,
    "subagent" => :subagent,
    "scheduler" => :scheduler
  }

  @creation_sources %{
    "user" => :user,
    "web" => :user,
    "mobile" => :user,
    "mcp" => :user,
    "provider" => :system,
    "server" => :system,
    "system" => :system,
    "fork" => :fork,
    "delegate" => :delegate,
    "scheduler" => :scheduler
  }

  @spec decode(map()) :: {:ok, map()} | {:error, String.t()}
  def decode(raw) when is_map(raw) do
    with {:ok, cmd_type} <- decode_command_type(raw),
         {:ok, mapped} <- map_known_keys(raw) do
      mapped
      |> Map.put(:type, cmd_type)
      |> normalize_nested_fields()
    end
  end

  def decode(_), do: {:error, "command must be a JSON object"}

  defp decode_command_type(raw) do
    raw_type = Map.get(raw, "type") || Map.get(raw, :type)

    case raw_type do
      atom when is_atom(atom) ->
        if atom in Map.values(@command_types),
          do: {:ok, atom},
          else: {:error, "unsupported command type: #{inspect(atom)}"}

      str when is_binary(str) ->
        case Map.fetch(@command_types, str) do
          {:ok, atom} -> {:ok, atom}
          :error -> {:error, "unsupported command type: #{str}"}
        end

      _ ->
        {:error, "missing command type"}
    end
  end

  defp map_known_keys(raw) do
    Enum.reduce_while(raw, {:ok, %{}}, fn {k, v}, {:ok, acc} ->
      case map_key(k) do
        {:ok, atom_key} -> {:cont, {:ok, Map.put(acc, atom_key, v)}}
        :error -> {:halt, {:error, "unknown command field: #{inspect(k)}"}}
      end
    end)
  end

  defp map_key(k) when is_atom(k) do
    if k in Map.values(@command_keys), do: {:ok, k}, else: :error
  end

  defp map_key(k) when is_binary(k), do: Map.fetch(@command_keys, k)
  defp map_key(_), do: :error

  defp normalize_nested_fields(cmd) do
    with {:ok, cmd} <- normalize_enum_field(cmd, :runtime_mode, @runtime_modes),
         {:ok, cmd} <- normalize_enum_field(cmd, :interaction_mode, @interaction_modes),
         {:ok, cmd} <- normalize_enum_field(cmd, :decision, @approval_decisions),
         {:ok, cmd} <- normalize_enum_field(cmd, :created_by, @actor_atoms),
         {:ok, cmd} <- normalize_enum_field(cmd, :creation_source, @creation_sources),
         {:ok, cmd} <- normalize_model_selection(cmd),
         {:ok, cmd} <- normalize_dispatch_mode(cmd),
         {:ok, cmd} <- normalize_failure(cmd) do
      {:ok, cmd}
    end
  end

  defp normalize_enum_field(cmd, field, allowlist) do
    case Map.fetch(cmd, field) do
      :error ->
        {:ok, cmd}

      {:ok, nil} ->
        {:ok, cmd}

      {:ok, atom} when is_atom(atom) ->
        if atom in Map.values(allowlist),
          do: {:ok, cmd},
          else: {:error, "invalid #{field}: #{inspect(atom)}"}

      {:ok, str} when is_binary(str) ->
        case Map.fetch(allowlist, str) do
          {:ok, atom} -> {:ok, Map.put(cmd, field, atom)}
          :error -> {:error, "invalid #{field}: #{str}"}
        end

      {:ok, other} ->
        {:error, "invalid #{field}: #{inspect(other)}"}
    end
  end

  defp normalize_model_selection(%{model_selection: nil} = cmd), do: {:ok, cmd}

  defp normalize_model_selection(%{model_selection: %ModelSelection{}} = cmd), do: {:ok, cmd}

  defp normalize_model_selection(%{model_selection: raw} = cmd) when is_map(raw) do
    instance_id =
      Map.get(raw, "instanceId") ||
        Map.get(raw, "instance_id") ||
        Map.get(raw, :instance_id) ||
        Map.get(cmd, :provider_instance_id)

    model = Map.get(raw, "model") || Map.get(raw, :model)
    raw_options = Map.get(raw, "options") || Map.get(raw, :options) || %{}

    options =
      cond do
        is_map(raw_options) ->
          {:ok, raw_options}

        is_list(raw_options) ->
          converted =
            Enum.reduce(raw_options, %{}, fn
              %{"id" => k, "value" => v}, acc when is_binary(k) -> Map.put(acc, k, v)
              %{id: k, value: v}, acc when is_binary(k) -> Map.put(acc, k, v)
              _other, acc -> acc
            end)

          {:ok, converted}

        true ->
          :error
      end

    case options do
      {:ok, opts_map} when is_binary(instance_id) and is_binary(model) ->
        {:ok, Map.put(cmd, :model_selection, ModelSelection.new(instance_id, model, opts_map))}

      _ ->
        {:error, "invalid modelSelection"}
    end
  end

  defp normalize_model_selection(%{model_selection: _}), do: {:error, "invalid modelSelection"}
  defp normalize_model_selection(cmd), do: {:ok, cmd}

  defp normalize_dispatch_mode(%{dispatch_mode: nil} = cmd), do: {:ok, cmd}

  defp normalize_dispatch_mode(%{dispatch_mode: raw} = cmd) when is_map(raw) do
    raw_type = Map.get(raw, "type") || Map.get(raw, :type)

    type_res =
      cond do
        is_atom(raw_type) and raw_type in Map.values(@dispatch_mode_types) -> {:ok, raw_type}
        is_binary(raw_type) -> Map.fetch(@dispatch_mode_types, raw_type)
        true -> :error
      end

    case type_res do
      {:ok, mode_type} ->
        mode = %{type: mode_type}

        target_run_id =
          Map.get(raw, "targetRunId") ||
            Map.get(raw, "target_run_id") ||
            Map.get(raw, :target_run_id)

        mode =
          if is_binary(target_run_id),
            do: Map.put(mode, :target_run_id, target_run_id),
            else: mode

        {:ok, Map.put(cmd, :dispatch_mode, mode)}

      :error ->
        {:error, "invalid dispatchMode"}
    end
  end

  defp normalize_dispatch_mode(%{dispatch_mode: _}), do: {:error, "invalid dispatchMode"}
  defp normalize_dispatch_mode(cmd), do: {:ok, cmd}

  defp normalize_failure(%{failure: nil} = cmd), do: {:ok, cmd}
  defp normalize_failure(%{failure: %Failure.ProviderFailure{}} = cmd), do: {:ok, cmd}

  defp normalize_failure(%{failure: raw} = cmd) when is_map(raw) do
    attrs =
      []
      |> maybe_put_kw(:message, Map.get(raw, "message") || Map.get(raw, :message))
      |> maybe_put_kw(:code, Map.get(raw, "code") || Map.get(raw, :code))
      |> maybe_put_kw(:retryable, Map.get(raw, "retryable") || Map.get(raw, :retryable))
      |> maybe_put_kw(:reset_at, Map.get(raw, "resetAt") || Map.get(raw, "reset_at"))

    {:ok, Map.put(cmd, :failure, Failure.new(attrs))}
  end

  defp normalize_failure(cmd), do: {:ok, cmd}

  defp maybe_put_kw(kw, _key, nil), do: kw
  defp maybe_put_kw(kw, key, val), do: Keyword.put(kw, key, val)
end
