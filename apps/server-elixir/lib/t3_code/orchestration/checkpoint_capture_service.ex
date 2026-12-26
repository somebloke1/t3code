defmodule T3Code.Orchestration.CheckpointCaptureService do
  @moduledoc """
  Bridges `EffectExecutor`'s `:checkpoint_handler` callback to
  `T3Code.Orchestration.CheckpointService`, mirroring
  `CheckpointCaptureService.ts` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain.{Checkpoint, Run, ThreadProjection}
  alias T3Code.Orchestration.CheckpointService

  @doc """
  Captures a hidden-ref Git checkpoint for `run` on `proj`, resolving `repo_dir`
  from `opts[:repo_dir]` or `proj.thread.worktree_path` and chaining `parent_ref`
  from the latest prior checkpoint on `proj.checkpoints`.
  """
  @spec capture(ThreadProjection.t(), Run.t(), String.t() | nil, keyword()) ::
          {:ok, CheckpointService.capture_result()} | {:error, term()}
  def capture(%ThreadProjection{thread: thread} = proj, %Run{} = run, scope_id, opts \\ []) do
    repo_dir = Keyword.get(opts, :repo_dir) || thread.worktree_path

    parent_ref =
      Keyword.get(opts, :parent_ref) || latest_prior_git_ref(proj.checkpoints, scope_id)

    capture_opts =
      if is_binary(parent_ref) and parent_ref != "" do
        Keyword.put(opts, :parent_ref, parent_ref)
      else
        opts
      end

    CheckpointService.capture(repo_dir, thread.id, run.ordinal, capture_opts)
  end

  @doc """
  Returns a 3-arity checkpoint handler function compatible with
  `T3Code.Orchestration.Runtime.start_link(checkpoint_handler: ...)`.
  """
  @spec handler(keyword()) ::
          (ThreadProjection.t(), Run.t(), String.t() | nil ->
             {:ok, CheckpointService.capture_result()} | {:error, term()})
  def handler(opts \\ []) do
    fn proj, run, scope_id ->
      capture(proj, run, scope_id, opts)
    end
  end

  defp latest_prior_git_ref(checkpoints, scope_id) when is_list(checkpoints) do
    checkpoints
    |> Enum.reverse()
    |> Enum.find_value(fn
      %Checkpoint{git_ref: git_ref, scope_id: cp_scope}
      when is_binary(git_ref) and git_ref != "" ->
        if is_nil(scope_id) or cp_scope == scope_id, do: git_ref, else: nil

      _ ->
        nil
    end)
  end

  defp latest_prior_git_ref(_, _), do: nil
end
