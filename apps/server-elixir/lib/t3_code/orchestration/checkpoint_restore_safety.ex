defmodule T3Code.Orchestration.CheckpointRestoreSafety do
  @moduledoc """
  Workspace isolation guard for file-restoring checkpoint rollbacks.

  Mirrors `CheckpointRestoreSafety.ts` (`isCheckpointRestoreIsolated` and
  `SHARED_WORKSPACE_RESTORE_MESSAGE`) in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain
  alias T3Code.Contracts.Domain.{AppThread, ThreadProjection}

  @shared_workspace_restore_message "File restore requires an isolated worktree. This workspace may contain changes from another thread or a side chat. Rewind the conversation without restoring files instead, or delete side chats you no longer need."

  @max_symlink_hops 40

  @type safety_reason :: :missing_worktree_path | :scope_cwd_mismatch | :shared_worktree

  @doc """
  Returns the exact user-facing message shown when file restore is blocked for a
  non-isolated workspace.
  """
  @spec shared_workspace_restore_message() :: String.t()
  def shared_workspace_restore_message, do: @shared_workspace_restore_message

  @doc """
  Canonicalizes `path` by expanding relative segments and resolving symlinks,
  including when trailing path segments do not yet exist on disk.
  """
  @spec canonical_path(String.t() | nil) :: String.t() | nil
  def canonical_path(nil), do: nil
  def canonical_path(""), do: ""

  def canonical_path(path) when is_binary(path) do
    path
    |> Path.expand()
    |> resolve_symlinks(@max_symlink_hops)
  end

  @doc """
  Returns `true` if `path_a` and `path_b` refer to the same path or one is an
  ancestor directory of the other, using canonical path segments (preventing
  naive string-prefix collisions such as `/tmp/foo` vs `/tmp/foobar`).
  """
  @spec paths_overlap?(String.t() | nil, String.t() | nil) :: boolean()
  def paths_overlap?(nil, _), do: false
  def paths_overlap?(_, nil), do: false
  def paths_overlap?("", _), do: false
  def paths_overlap?(_, ""), do: false

  def paths_overlap?(path_a, path_b) when is_binary(path_a) and is_binary(path_b) do
    seg_a = path_a |> canonical_path() |> Path.split()
    seg_b = path_b |> canonical_path() |> Path.split()
    List.starts_with?(seg_a, seg_b) or List.starts_with?(seg_b, seg_a)
  end

  @doc """
  Verifies that `thread_or_proj` has an isolated worktree matching `scope_cwd`
  and does not overlap with any other active thread or session workspace.
  """
  @spec check_isolated(ThreadProjection.t() | AppThread.t() | map(), String.t() | nil, keyword()) ::
          :ok | {:error, {:unsafe_restore, safety_reason(), String.t()}}
  def check_isolated(thread_or_proj, scope_cwd, opts \\ []) do
    {thread, subagents} = extract_thread_and_subagents(thread_or_proj)
    worktree_path = Map.get(thread, :worktree_path)

    cond do
      blank?(worktree_path) ->
        {:error, {:unsafe_restore, :missing_worktree_path, @shared_workspace_restore_message}}

      blank?(scope_cwd) or canonical_path(scope_cwd) != canonical_path(worktree_path) ->
        {:error, {:unsafe_restore, :scope_cwd_mismatch, @shared_workspace_restore_message}}

      true ->
        others =
          Keyword.get(opts, :other_projections, []) ++ Keyword.get(opts, :other_threads, [])

        stopped_subagent_thread_ids = stopped_subagent_thread_ids(subagents)

        overlap? =
          Enum.any?(others, fn other ->
            other_conflicts?(other, thread.id, worktree_path, stopped_subagent_thread_ids)
          end)

        if overlap? do
          {:error, {:unsafe_restore, :shared_worktree, @shared_workspace_restore_message}}
        else
          :ok
        end
    end
  end

  # --- Helpers ---

  defp extract_thread_and_subagents(%ThreadProjection{thread: thread, subagents: subagents}) do
    {thread, subagents || []}
  end

  defp extract_thread_and_subagents(%{thread: thread} = proj) when is_map(thread) do
    {thread, Map.get(proj, :subagents, []) || []}
  end

  defp extract_thread_and_subagents(thread) when is_map(thread) do
    {thread, Map.get(thread, :subagents, []) || []}
  end

  defp stopped_subagent_thread_ids(subagents) do
    subagents
    |> Enum.filter(fn sa ->
      Map.get(sa, :status) in [:completed, :interrupted, :cancelled] and
        is_binary(Map.get(sa, :child_thread_id))
    end)
    |> MapSet.new(& &1.child_thread_id)
  end

  defp other_conflicts?(other, current_thread_id, worktree_path, stopped_subagent_thread_ids) do
    {other_thread, other_runs, other_sessions} = unpack_other(other)
    other_id = Map.get(other_thread, :id)

    cond do
      other_id == current_thread_id ->
        false

      not is_nil(Map.get(other_thread, :deleted_at)) ->
        false

      idle_side_chat?(other, other_thread, other_runs) ->
        false

      stopped_subagent?(
        other,
        other_thread,
        other_runs,
        other_id,
        stopped_subagent_thread_ids
      ) ->
        false

      true ->
        candidate_paths(other, other_thread, other_sessions)
        |> Enum.any?(&paths_overlap?(worktree_path, &1))
    end
  end

  defp unpack_other(%ThreadProjection{
         thread: thread,
         runs: runs,
         provider_sessions: sessions
       }) do
    {thread, runs || [], sessions || []}
  end

  defp unpack_other(%{thread: thread} = proj) when is_map(thread) do
    {thread, Map.get(proj, :runs, []) || [], Map.get(proj, :provider_sessions, []) || []}
  end

  defp unpack_other(thread) when is_map(thread) do
    {thread, Map.get(thread, :runs, []) || [], Map.get(thread, :provider_sessions, []) || []}
  end

  defp idle_side_chat?(other, other_thread, other_runs) do
    side_chat? =
      Map.get(other_thread, :side_chat) == true or
        Map.get(other, :side_chat) == true or
        "side_chat" in (Map.get(other_thread, :tags) || []) or
        nested_value(other_thread, [:group, :kind]) == :side_chat or
        nested_value(other_thread, [:lineage, :relationship_to_parent]) == :side_chat

    side_chat? and not has_unfinished_runs?(other_runs)
  end

  defp stopped_subagent?(
         other,
         other_thread,
         other_runs,
         other_id,
         stopped_subagent_thread_ids
       ) do
    stopped_statuses = [:completed, :interrupted, :cancelled]

    direct_stopped_status? =
      Map.get(other_thread, :status) in stopped_statuses or
        Map.get(other, :status) in stopped_statuses

    linked_stopped_subagent? =
      MapSet.member?(stopped_subagent_thread_ids, other_id) and
        not has_unfinished_runs?(other_runs)

    delegated_stopped_subagent? =
      (not is_nil(Map.get(other_thread, :delegated_from)) or
         nested_value(other_thread, [:lineage, :relationship_to_parent]) == :subagent) and
        other_runs != [] and
        Enum.all?(other_runs, fn r ->
          Map.get(r, :status) in stopped_statuses and Map.get(r, :checkpoint_pending) != true
        end)

    direct_stopped_status? or linked_stopped_subagent? or delegated_stopped_subagent?
  end

  defp has_unfinished_runs?(runs) do
    Enum.any?(runs, fn run ->
      status = Map.get(run, :status)
      not Domain.run_terminal?(status) or Map.get(run, :checkpoint_pending) == true
    end)
  end

  defp candidate_paths(other, other_thread, other_sessions) do
    thread_paths = [
      Map.get(other_thread, :worktree_path),
      Map.get(other_thread, :cwd),
      Map.get(other, :cwd)
    ]

    session_paths =
      other_sessions
      |> Enum.filter(&active_session?/1)
      |> Enum.flat_map(fn session ->
        [
          Map.get(session, :cwd),
          Map.get(session, :worktree_path),
          nested_value(session, [:runtime_policy, :cwd])
        ]
      end)

    (thread_paths ++ session_paths)
    |> Enum.reject(&blank?/1)
    |> Enum.uniq()
  end

  defp active_session?(session) do
    status = Map.get(session, :status)
    detached_at = Map.get(session, :detached_at)
    is_nil(detached_at) and status not in [:closed, :error]
  end

  defp nested_value(map, []), do: map

  defp nested_value(map, [key | rest]) when is_map(map) do
    nested_value(Map.get(map, key), rest)
  end

  defp nested_value(_, _), do: nil

  defp blank?(nil), do: true
  defp blank?(s) when is_binary(s), do: String.trim(s) == ""
  defp blank?(_), do: false

  defp resolve_symlinks(expanded_path, hops_left) when hops_left <= 0, do: expanded_path

  defp resolve_symlinks(expanded_path, hops_left) do
    case Path.split(expanded_path) do
      [root | segments] -> walk_segments(root, segments, hops_left)
      [] -> expanded_path
    end
  end

  defp walk_segments(current, [], _hops_left), do: current

  defp walk_segments(current, [seg | rest], hops_left) do
    candidate = Path.join(current, seg)

    case File.lstat(candidate) do
      {:ok, %File.Stat{type: :symlink}} when hops_left > 0 ->
        case File.read_link(candidate) do
          {:ok, target} ->
            resolved_target = Path.expand(target, current)
            rebuilt = join_segments(resolved_target, rest)
            resolve_symlinks(rebuilt, hops_left - 1)

          {:error, _} ->
            join_segments(candidate, rest)
        end

      {:ok, _stat} ->
        walk_segments(candidate, rest, hops_left)

      {:error, _} ->
        join_segments(candidate, rest)
    end
  end

  defp join_segments(base, []), do: base
  defp join_segments(base, segments), do: Path.join([base | segments])
end
