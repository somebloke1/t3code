defmodule T3Code.Orchestration.CheckpointRollbackService do
  @moduledoc """
  Coordinates checkpoint rollback modes (`:conversation_only` vs `:restore_files`)
  with `CheckpointRestoreSafety` isolation checks and `CheckpointService.restore/3`,
  mirroring `CheckpointRollbackService.ts` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain.{Checkpoint, CheckpointScope, ThreadProjection}
  alias T3Code.Orchestration.{CheckpointRestoreSafety, CheckpointService}

  @type restore_mode :: :conversation_only | :restore_files

  @type restore_result :: %{
          mode: restore_mode(),
          checkpoint_id: String.t(),
          git_ref: String.t() | nil
        }

  @doc """
  Restores a checkpoint for `proj`:
  - `mode: :conversation_only` (default): skips filesystem restore and returns
    `{:ok, %{mode: :conversation_only, checkpoint_id: cp.id, git_ref: cp.git_ref}}`.
  - `mode: :restore_files`: requires `cp.git_ref`, verifies workspace isolation
    via `CheckpointRestoreSafety.check_isolated/3` first, and only restores files
    if safe (returning the safety error untouched with zero file mutation otherwise).
  """
  @spec restore_checkpoint(ThreadProjection.t(), String.t(), keyword()) ::
          {:ok, restore_result()} | {:error, term()}
  def restore_checkpoint(%ThreadProjection{} = proj, checkpoint_id, opts \\ []) do
    case Enum.find(proj.checkpoints || [], &(&1.id == checkpoint_id)) do
      nil ->
        {:error, :checkpoint_not_found}

      %Checkpoint{} = cp ->
        case Keyword.get(opts, :mode, :conversation_only) do
          :conversation_only ->
            {:ok, %{mode: :conversation_only, checkpoint_id: cp.id, git_ref: cp.git_ref}}

          :restore_files ->
            restore_files(proj, cp, opts)

          other ->
            {:error, {:invalid_restore_mode, other}}
        end
    end
  end

  defp restore_files(%ThreadProjection{} = _proj, %Checkpoint{git_ref: git_ref}, _opts)
       when not is_binary(git_ref) or git_ref == "" do
    {:error, :missing_checkpoint_git_ref}
  end

  defp restore_files(%ThreadProjection{} = proj, %Checkpoint{} = cp, opts) do
    scope_cwd = resolve_scope_cwd(proj, cp, opts)
    repo_dir = Keyword.get(opts, :repo_dir) || proj.thread.worktree_path

    with :ok <- CheckpointRestoreSafety.check_isolated(proj, scope_cwd, opts),
         :ok <- CheckpointService.restore(repo_dir, cp.git_ref, opts) do
      {:ok, %{mode: :restore_files, checkpoint_id: cp.id, git_ref: cp.git_ref}}
    end
  end

  defp resolve_scope_cwd(%ThreadProjection{} = proj, %Checkpoint{} = cp, opts) do
    case Keyword.fetch(opts, :scope_cwd) do
      {:ok, explicit_cwd} ->
        explicit_cwd

      :error ->
        case Enum.find(proj.checkpoint_scopes || [], &(&1.id == cp.scope_id)) do
          %CheckpointScope{workspace_root: root} -> root
          nil -> proj.thread.worktree_path
        end
    end
  end
end
