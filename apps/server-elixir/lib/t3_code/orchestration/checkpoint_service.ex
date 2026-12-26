defmodule T3Code.Orchestration.CheckpointService do
  @moduledoc """
  Zero-dependency Git hidden-ref checkpoint service.

  Captures and restores workspace snapshots under `refs/t3code/checkpoints/...`
  using a temporary `GIT_INDEX_FILE` so the repository's `.git/index`, `HEAD`,
  and `refs/heads/*` branch refs are never modified.
  """

  @ref_prefix "refs/t3code/checkpoints"

  @type file_change :: %{
          path: String.t(),
          additions: non_neg_integer() | nil,
          deletions: non_neg_integer() | nil
        }

  @type capture_result :: %{
          git_ref: String.t(),
          tree_sha: String.t(),
          commit_sha: String.t(),
          files_changed: [file_change()]
        }

  @doc """
  Returns the canonical hidden Git ref for `thread_id` and `ordinal`.
  """
  @spec checkpoint_ref(String.t(), non_neg_integer() | String.t()) :: String.t()
  def checkpoint_ref(thread_id, ordinal) do
    "#{@ref_prefix}/#{sanitize_ref_segment(thread_id)}/#{ordinal}"
  end

  @doc """
  Returns the hidden ref prefix for `thread_id`.
  """
  @spec ref_prefix(String.t()) :: String.t()
  def ref_prefix(thread_id) do
    "#{@ref_prefix}/#{sanitize_ref_segment(thread_id)}/"
  end

  @doc """
  Conservatively sanitizes a string for safe inclusion as a Git ref path segment.
  """
  @spec sanitize_ref_segment(String.t() | term()) :: String.t()
  def sanitize_ref_segment(segment) do
    sanitized =
      segment
      |> to_string()
      |> String.replace(~r/[^A-Za-z0-9._-]/, "_")
      |> collapse_double_dots()
      |> String.trim_leading(".")
      |> String.trim_trailing(".")
      |> replace_lock_suffix()

    if sanitized == "", do: "thread", else: sanitized
  end

  @doc """
  Captures the working tree of `repo_dir` into a hidden checkpoint commit under
  `refs/t3code/checkpoints/<sanitized_thread_id>/<ordinal>` without modifying
  `.git/index`, `HEAD`, or branch refs.
  """
  @spec capture(String.t() | nil, String.t(), non_neg_integer(), keyword()) ::
          {:ok, capture_result()} | {:error, term()}
  def capture(repo_dir, thread_id, ordinal, opts \\ []) do
    with :ok <- ensure_git_repo(repo_dir) do
      with_temp_index(fn index_path ->
        env = capture_env(index_path)
        head_sha = resolve_commit(repo_dir, "HEAD")

        with :ok <- maybe_read_head_tree(repo_dir, head_sha, env),
             {:ok, _} <- git_cmd(repo_dir, ["add", "-A"], env),
             {:ok, tree_out} <- git_cmd(repo_dir, ["write-tree"], env) do
          tree_sha = String.trim(tree_out)
          parent_sha = resolve_parent_sha(repo_dir, Keyword.get(opts, :parent_ref), head_sha)
          commit_args = build_commit_tree_args(tree_sha, parent_sha, thread_id, ordinal)
          git_ref = checkpoint_ref(thread_id, ordinal)

          with {:ok, commit_out} <- git_cmd(repo_dir, commit_args, env),
               commit_sha = String.trim(commit_out),
               {:ok, _} <- git_cmd(repo_dir, ["update-ref", git_ref, commit_sha], env),
               {:ok, files_changed} <- compute_files_changed(repo_dir, parent_sha, commit_sha) do
            {:ok,
             %{
               git_ref: git_ref,
               tree_sha: tree_sha,
               commit_sha: commit_sha,
               files_changed: files_changed
             }}
          end
        end
      end)
    end
  end

  @doc """
  Restores the working tree of `repo_dir` to the exact tree referenced by
  `git_ref` using a temporary `GIT_INDEX_FILE`, removing tracked/untracked
  non-ignored files added after the checkpoint while leaving `.git/index`,
  `HEAD`, and `refs/heads/*` untouched.
  """
  @spec restore(String.t() | nil, String.t(), keyword()) :: :ok | {:error, term()}
  def restore(repo_dir, git_ref, _opts \\ []) do
    with :ok <- ensure_git_repo(repo_dir),
         {:ok, _tree_sha} <- verify_tree_ref(repo_dir, git_ref),
         {:ok, target_files} <- list_tree_files(repo_dir, git_ref),
         {:ok, working_files} <- list_working_files(repo_dir),
         :ok <- remove_extra_files(repo_dir, working_files, target_files) do
      with_temp_index(fn index_path ->
        env = [{"GIT_INDEX_FILE", index_path}]

        with {:ok, _} <- git_cmd(repo_dir, ["read-tree", git_ref], env),
             {:ok, _} <- git_cmd(repo_dir, ["checkout-index", "--force", "--all"], env) do
          :ok
        end
      end)
    end
  end

  @doc """
  Lists all hidden checkpoint refs for `thread_id` in `repo_dir`.
  """
  @spec list_refs(String.t() | nil, String.t()) :: {:ok, [String.t()]} | {:error, term()}
  def list_refs(repo_dir, thread_id) do
    with :ok <- ensure_git_repo(repo_dir),
         {:ok, out} <-
           git_cmd(repo_dir, ["for-each-ref", "--format=%(refname)", ref_prefix(thread_id)], []) do
      refs =
        out
        |> String.split("\n", trim: true)
        |> Enum.reject(&(&1 == ""))

      {:ok, refs}
    end
  end

  @doc """
  Deletes all hidden checkpoint refs for `thread_id` in `repo_dir`, leaving
  `refs/heads/*` and other threads' refs intact.
  """
  @spec delete_refs(String.t() | nil, String.t()) :: {:ok, non_neg_integer()} | {:error, term()}
  def delete_refs(repo_dir, thread_id) do
    with {:ok, refs} <- list_refs(repo_dir, thread_id) do
      Enum.reduce_while(refs, {:ok, 0}, fn ref, {:ok, count} ->
        case git_cmd(repo_dir, ["update-ref", "-d", ref], []) do
          {:ok, _} -> {:cont, {:ok, count + 1}}
          {:error, _} = err -> {:halt, err}
        end
      end)
    end
  end

  # --- Helpers ---

  defp ensure_git_repo(repo_dir) when is_binary(repo_dir) and repo_dir != "" do
    if File.dir?(repo_dir) do
      case git_cmd(repo_dir, ["rev-parse", "--is-inside-work-tree"], []) do
        {:ok, out} ->
          if String.trim(out) == "true", do: :ok, else: {:error, :not_a_git_repo}

        {:error, _} ->
          {:error, :not_a_git_repo}
      end
    else
      {:error, :not_a_git_repo}
    end
  end

  defp ensure_git_repo(_), do: {:error, :not_a_git_repo}

  defp with_temp_index(fun) do
    unique =
      "t3code-git-index-#{System.unique_integer([:positive, :monotonic])}-#{:erlang.phash2(self())}-#{Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)}"

    index_path = Path.join(System.tmp_dir!(), unique)

    try do
      fun.(index_path)
    after
      _ = File.rm(index_path)
      _ = File.rm(index_path <> ".lock")
    end
  end

  defp capture_env(index_path) do
    [
      {"GIT_INDEX_FILE", index_path},
      {"GIT_AUTHOR_NAME", env_or_default("GIT_AUTHOR_NAME", "T3 Code")},
      {"GIT_AUTHOR_EMAIL", env_or_default("GIT_AUTHOR_EMAIL", "t3code@localhost")},
      {"GIT_COMMITTER_NAME", env_or_default("GIT_COMMITTER_NAME", "T3 Code")},
      {"GIT_COMMITTER_EMAIL", env_or_default("GIT_COMMITTER_EMAIL", "t3code@localhost")}
    ]
  end

  defp env_or_default(key, default) do
    case System.get_env(key) do
      val when is_binary(val) and val != "" -> val
      _ -> default
    end
  end

  defp resolve_commit(repo_dir, ref) when is_binary(ref) and ref != "" do
    case git_cmd(repo_dir, ["rev-parse", "--verify", "#{ref}^{commit}"], []) do
      {:ok, sha} -> {:ok, String.trim(sha)}
      {:error, _} -> :error
    end
  end

  defp resolve_commit(_repo_dir, _ref), do: :error

  defp verify_tree_ref(repo_dir, ref) when is_binary(ref) and ref != "" do
    case git_cmd(repo_dir, ["rev-parse", "--verify", "#{ref}^{tree}"], []) do
      {:ok, sha} -> {:ok, String.trim(sha)}
      {:error, _} -> {:error, {:invalid_git_ref, ref}}
    end
  end

  defp verify_tree_ref(_repo_dir, ref), do: {:error, {:invalid_git_ref, ref}}

  defp maybe_read_head_tree(repo_dir, {:ok, _head_sha}, env) do
    with {:ok, _} <- git_cmd(repo_dir, ["read-tree", "HEAD"], env), do: :ok
  end

  defp maybe_read_head_tree(_repo_dir, :error, _env), do: :ok

  defp resolve_parent_sha(repo_dir, parent_ref, head_sha) do
    case resolve_commit(repo_dir, parent_ref) do
      {:ok, sha} ->
        sha

      :error ->
        case head_sha do
          {:ok, sha} -> sha
          :error -> nil
        end
    end
  end

  defp build_commit_tree_args(tree_sha, parent_sha, thread_id, ordinal) do
    parent_args = if parent_sha, do: ["-p", parent_sha], else: []
    ["commit-tree", tree_sha] ++ parent_args ++ ["-m", "checkpoint #{thread_id} ##{ordinal}"]
  end

  defp compute_files_changed(repo_dir, parent_sha, commit_sha) do
    args =
      if parent_sha do
        [
          "-c",
          "diff.renames=false",
          "-c",
          "core.quotepath=false",
          "diff",
          "--numstat",
          "--no-renames",
          parent_sha,
          commit_sha
        ]
      else
        [
          "-c",
          "diff.renames=false",
          "-c",
          "core.quotepath=false",
          "diff-tree",
          "--no-commit-id",
          "--numstat",
          "--root",
          "--no-renames",
          "-r",
          commit_sha
        ]
      end

    with {:ok, out} <- git_cmd(repo_dir, args, []) do
      {:ok, parse_numstat(out)}
    end
  end

  defp parse_numstat(output) do
    output
    |> String.split("\n", trim: true)
    |> Enum.flat_map(fn line ->
      case String.split(line, "\t", parts: 3) do
        [add_raw, del_raw, path] when path != "" ->
          [
            %{
              path: path,
              additions: parse_stat_count(add_raw),
              deletions: parse_stat_count(del_raw)
            }
          ]

        _ ->
          []
      end
    end)
  end

  defp parse_stat_count("-"), do: nil

  defp parse_stat_count(raw) do
    case Integer.parse(raw) do
      {n, ""} -> n
      _ -> nil
    end
  end

  defp list_tree_files(repo_dir, git_ref) do
    with {:ok, out} <-
           git_cmd(
             repo_dir,
             ["-c", "core.quotepath=false", "ls-tree", "-r", "-z", "--name-only", git_ref],
             []
           ) do
      files =
        out
        |> split_nul()
        |> Enum.filter(&safe_relative_path?/1)
        |> MapSet.new()

      {:ok, files}
    end
  end

  defp list_working_files(repo_dir) do
    with {:ok, tracked} <-
           git_cmd(repo_dir, ["-c", "core.quotepath=false", "ls-files", "-z"], []),
         {:ok, untracked} <-
           git_cmd(
             repo_dir,
             [
               "-c",
               "core.quotepath=false",
               "ls-files",
               "--others",
               "--exclude-standard",
               "-z"
             ],
             []
           ) do
      files =
        (split_nul(tracked) ++ split_nul(untracked))
        |> Enum.filter(&safe_relative_path?/1)
        |> Enum.uniq()

      {:ok, files}
    end
  end

  defp remove_extra_files(repo_dir, working_files, target_files) do
    expanded_root = Path.expand(repo_dir)

    working_files
    |> Enum.reject(&MapSet.member?(target_files, &1))
    |> Enum.reduce_while(:ok, fn rel_path, :ok ->
      full_path = Path.join(expanded_root, rel_path)

      case rm_file_if_present(full_path) do
        :ok ->
          prune_empty_parents(Path.dirname(full_path), expanded_root)
          {:cont, :ok}

        {:error, reason} ->
          {:halt, {:error, {:restore_cleanup_failed, rel_path, reason}}}
      end
    end)
  end

  defp rm_file_if_present(path) do
    case File.rm(path) do
      :ok -> :ok
      {:error, :enoent} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp prune_empty_parents(dir, root) when dir == root, do: :ok

  defp prune_empty_parents(dir, root) do
    if String.starts_with?(dir, root <> "/") and Path.basename(dir) != ".git" do
      case File.rmdir(dir) do
        :ok -> prune_empty_parents(Path.dirname(dir), root)
        {:error, _} -> :ok
      end
    else
      :ok
    end
  end

  defp safe_relative_path?(path) when is_binary(path) and path != "" do
    Path.type(path) != :absolute and
      path != ".git" and
      not String.starts_with?(path, ".git/") and
      not Enum.any?(Path.split(path), &(&1 in ["..", ".git"]))
  end

  defp safe_relative_path?(_), do: false

  defp split_nul(""), do: []

  defp split_nul(bin) do
    bin
    |> String.split(<<0>>, trim: true)
  end

  defp collapse_double_dots(str) do
    if String.contains?(str, "..") do
      str
      |> String.replace("..", "_")
      |> collapse_double_dots()
    else
      str
    end
  end

  defp replace_lock_suffix(str) do
    if String.ends_with?(str, ".lock") do
      String.replace_suffix(str, ".lock", "_lock")
    else
      str
    end
  end

  defp git_cmd(repo_dir, args, env) do
    case System.cmd("git", args, cd: repo_dir, env: env, stderr_to_stdout: true) do
      {output, 0} -> {:ok, output}
      {output, status} -> {:error, {:git_failed, args, status, String.trim(output)}}
    end
  end
end
