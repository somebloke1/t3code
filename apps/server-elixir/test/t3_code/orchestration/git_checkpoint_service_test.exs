defmodule T3Code.Orchestration.GitCheckpointServiceTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias T3Code.Contracts.Capabilities
  alias T3Code.Contracts.Domain.{AppThread, Checkpoint, CheckpointScope, ThreadProjection}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection

  alias T3Code.Orchestration.{
    CheckpointCaptureService,
    CheckpointRestoreSafety,
    CheckpointRollbackService,
    CheckpointService,
    Runtime
  }

  alias T3Code.ProviderTesting.{AdapterHarness, ScriptedAdapter}

  defp rich_capabilities do
    Capabilities.new(
      turns: [
        supports_interrupt: true,
        supports_active_steering: true,
        supports_queued_messages: true
      ],
      checkpointing: [
        app_can_checkpoint_filesystem: true,
        provider_can_rollback_conversation: true
      ]
    )
  end

  defp make_temp_dir(prefix) do
    unique =
      "#{prefix}_#{System.unique_integer([:positive, :monotonic])}_#{Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)}"

    dir = Path.join(System.tmp_dir!(), unique)
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf(dir) end)
    dir
  end

  defp init_git_repo(prefix \\ "t3code_git_repo") do
    dir = make_temp_dir(prefix)
    git!(dir, ["init", "-b", "main"])
    git!(dir, ["config", "user.name", "Test User"])
    git!(dir, ["config", "user.email", "test@example.com"])
    File.write!(Path.join(dir, "README.md"), "initial\n")
    git!(dir, ["add", "README.md"])
    git!(dir, ["commit", "-m", "initial commit"])
    dir
  end

  defp git!(dir, args, env \\ []) do
    case System.cmd("git", args, cd: dir, env: env, stderr_to_stdout: true) do
      {out, 0} -> String.trim(out)
      {out, code} -> flunk("git #{Enum.join(args, " ")} failed (#{code}): #{out}")
    end
  end

  defp build_thread(id, worktree_path, overrides \\ []) do
    attrs =
      Keyword.merge(
        [
          id: id,
          project_id: "prj_test",
          title: "Thread #{id}",
          provider_instance_id: "prov-1",
          model_selection: ModelSelection.new("prov-1", "test-model"),
          worktree_path: worktree_path
        ],
        overrides
      )

    struct!(AppThread, attrs)
  end

  test "capture creates hidden checkpoint ref, computes files_changed, and leaves HEAD, branch ref, and .git/index untouched" do
    repo = init_git_repo()

    # Create a tracked file in an initial commit so we have staged, unstaged, and untracked states.
    File.write!(Path.join(repo, "tracked.txt"), "line1\nline2\n")
    git!(repo, ["add", "tracked.txt"])
    git!(repo, ["commit", "-m", "add tracked"])

    # Stage a new file in .git/index, modify a tracked file without staging, and add an untracked file.
    File.write!(Path.join(repo, "staged.txt"), "staged v1\n")
    git!(repo, ["add", "staged.txt"])
    # Also modify staged.txt in working tree after staging so index != worktree.
    File.write!(Path.join(repo, "staged.txt"), "staged v1\nworktree v2\n")
    File.write!(Path.join(repo, "tracked.txt"), "line1\nline2 modified\nline3\n")
    File.write!(Path.join(repo, "untracked.txt"), "brand new\n")

    head_before = git!(repo, ["rev-parse", "HEAD"])
    branch_before = git!(repo, ["rev-parse", "refs/heads/main"])
    index_bytes_before = File.read!(Path.join(repo, ".git/index"))
    status_before = git!(repo, ["status", "--porcelain"])

    # Even with local git config cleared, CheckpointService supplies fallback author/committer env vars.
    git!(repo, ["config", "--unset", "user.name"])
    git!(repo, ["config", "--unset", "user.email"])

    assert {:ok, result} = CheckpointService.capture(repo, "thr/special:1", 1)

    assert result.git_ref == "refs/t3code/checkpoints/thr_special_1/1"
    assert is_binary(result.tree_sha) and byte_size(result.tree_sha) == 40
    assert is_binary(result.commit_sha) and byte_size(result.commit_sha) == 40
    assert git!(repo, ["rev-parse", "--verify", result.git_ref]) == result.commit_sha

    assert Enum.sort_by(result.files_changed, & &1.path) == [
             %{path: "staged.txt", additions: 2, deletions: 0},
             %{path: "tracked.txt", additions: 2, deletions: 1},
             %{path: "untracked.txt", additions: 1, deletions: 0}
           ]

    # HEAD, branch ref, .git/index, and working-tree status are completely untouched.
    assert git!(repo, ["rev-parse", "HEAD"]) == head_before
    assert git!(repo, ["rev-parse", "refs/heads/main"]) == branch_before
    assert File.read!(Path.join(repo, ".git/index")) == index_bytes_before
    assert git!(repo, ["status", "--porcelain"]) == status_before

    # Hidden commit snapshot holds the working-tree contents.
    assert git!(repo, ["show", "#{result.git_ref}:staged.txt"]) == "staged v1\nworktree v2"
    assert git!(repo, ["show", "#{result.git_ref}:untracked.txt"]) == "brand new"

    assert {:ok, [result.git_ref]} == CheckpointService.list_refs(repo, "thr/special:1")

    assert {:error, :not_a_git_repo} =
             CheckpointService.capture(make_temp_dir("non_git"), "thr_1", 1)

    # Unborn HEAD + binary file diff returns additions: nil, deletions: nil.
    unborn_repo = make_temp_dir("unborn_git_repo")
    git!(unborn_repo, ["init", "-b", "main"])
    File.write!(Path.join(unborn_repo, "bin.dat"), <<0, 1, 2, 3, 255>>)
    File.write!(Path.join(unborn_repo, "note.txt"), "hello\n")

    assert {:ok, unborn_cp} = CheckpointService.capture(unborn_repo, "thr_unborn", 1)

    assert Enum.sort_by(unborn_cp.files_changed, & &1.path) == [
             %{path: "bin.dat", additions: nil, deletions: nil},
             %{path: "note.txt", additions: 1, deletions: 0}
           ]

    assert {:error, _} =
             System.cmd("git", ["rev-parse", "--verify", "HEAD"],
               cd: unborn_repo,
               stderr_to_stdout: true
             )
             |> then(fn {_, c} -> if c == 0, do: {:ok, :exists}, else: {:error, :no_head} end)
  end

  test "restore via CheckpointRollbackService reverts edits, recreates deleted files, and removes extra untracked files without touching HEAD or branch refs" do
    repo = init_git_repo()
    File.write!(Path.join(repo, ".gitignore"), "ignored.log\n")
    File.write!(Path.join(repo, "keep.txt"), "original keep\n")
    File.write!(Path.join(repo, "delete_me.txt"), "must survive\n")
    git!(repo, ["add", ".gitignore", "keep.txt", "delete_me.txt"])
    git!(repo, ["commit", "-m", "baseline"])

    # Capture checkpoint 1 (plus an untracked file present at checkpoint time).
    File.write!(Path.join(repo, "cp_untracked.txt"), "at checkpoint\n")
    assert {:ok, cp1} = CheckpointService.capture(repo, "thr_restore", 1)

    # Mutate workspace after checkpoint: modify existing, delete tracked, add extra untracked + nested dir, plus gitignored file.
    File.write!(Path.join(repo, "keep.txt"), "corrupted content\n")
    File.rm!(Path.join(repo, "delete_me.txt"))
    File.rm!(Path.join(repo, "cp_untracked.txt"))
    File.mkdir_p!(Path.join(repo, "extra/nested"))
    File.write!(Path.join(repo, "extra/nested/junk.txt"), "remove me\n")
    File.write!(Path.join(repo, "ignored.log"), "keep ignored\n")

    head_before = git!(repo, ["rev-parse", "HEAD"])
    branch_before = git!(repo, ["rev-parse", "refs/heads/main"])
    index_bytes_before = File.read!(Path.join(repo, ".git/index"))

    proj = %ThreadProjection{
      thread: build_thread("thr_restore", repo),
      checkpoint_scopes: [
        %CheckpointScope{id: "scp_1", thread_id: "thr_restore", workspace_root: repo}
      ],
      checkpoints: [
        %Checkpoint{
          id: "cp_1",
          thread_id: "thr_restore",
          scope_id: "scp_1",
          run_id: "run_1",
          git_ref: cp1.git_ref,
          tree_sha: cp1.tree_sha,
          files_changed: cp1.files_changed
        }
      ]
    }

    # Default conversation_only mode leaves files untouched.
    assert {:ok, %{mode: :conversation_only, checkpoint_id: "cp_1", git_ref: cp1.git_ref}} ==
             CheckpointRollbackService.restore_checkpoint(proj, "cp_1")

    assert File.read!(Path.join(repo, "keep.txt")) == "corrupted content\n"

    # File restore reverts modifications, restores deleted files, removes extra untracked files, preserves ignored files.
    assert {:ok, %{mode: :restore_files, checkpoint_id: "cp_1", git_ref: cp1.git_ref}} ==
             CheckpointRollbackService.restore_checkpoint(proj, "cp_1", mode: :restore_files)

    assert File.read!(Path.join(repo, "keep.txt")) == "original keep\n"
    assert File.read!(Path.join(repo, "delete_me.txt")) == "must survive\n"
    assert File.read!(Path.join(repo, "cp_untracked.txt")) == "at checkpoint\n"
    refute File.exists?(Path.join(repo, "extra/nested/junk.txt"))
    refute File.exists?(Path.join(repo, "extra"))
    assert File.read!(Path.join(repo, "ignored.log")) == "keep ignored\n"

    assert git!(repo, ["rev-parse", "HEAD"]) == head_before
    assert git!(repo, ["rev-parse", "refs/heads/main"]) == branch_before
    assert File.read!(Path.join(repo, ".git/index")) == index_bytes_before
  end

  test "CheckpointRestoreSafety enforces isolated worktree, path-segment overlap, and permits idle side chats / deleted threads without mutating files" do
    base = make_temp_dir("safety_base")
    wt_foo = Path.join(base, "foo")
    wt_foobar = Path.join(base, "foobar")
    wt_nested = Path.join(wt_foo, "nested")
    File.mkdir_p!(wt_foo)
    File.mkdir_p!(wt_foobar)
    File.mkdir_p!(wt_nested)

    # Canonical path resolves symlinks including trailing non-existent segments.
    real_target = Path.join(base, "real_dir")
    link_path = Path.join(base, "link_dir")
    File.mkdir_p!(real_target)
    File.ln_s!(real_target, link_path)

    assert CheckpointRestoreSafety.canonical_path(Path.join(link_path, "missing/leaf.txt")) ==
             Path.join(CheckpointRestoreSafety.canonical_path(real_target), "missing/leaf.txt")

    # Segment-aware overlap avoids /tmp/foo vs /tmp/foobar naive string prefix bug.
    refute CheckpointRestoreSafety.paths_overlap?(wt_foo, wt_foobar)
    assert CheckpointRestoreSafety.paths_overlap?(wt_foo, wt_nested)
    assert CheckpointRestoreSafety.paths_overlap?(wt_foo, wt_foo)

    msg = CheckpointRestoreSafety.shared_workspace_restore_message()

    assert msg ==
             "File restore requires an isolated worktree. This workspace may contain changes from another thread or a side chat. Rewind the conversation without restoring files instead, or delete side chats you no longer need."

    # 1. worktree_path: nil
    assert {:error, {:unsafe_restore, :missing_worktree_path, ^msg}} =
             CheckpointRestoreSafety.check_isolated(build_thread("t1", nil), wt_foo)

    # 2. scope_cwd mismatch
    assert {:error, {:unsafe_restore, :scope_cwd_mismatch, ^msg}} =
             CheckpointRestoreSafety.check_isolated(build_thread("t1", wt_foo), wt_foobar)

    # 3. overlapping / nested active thread rejected; /tmp/.../foobar permitted
    t1 = build_thread("t1", wt_foo)
    sibling_foobar = build_thread("t_foobar", wt_foobar)
    nested_active = build_thread("t_nested", wt_nested)
    deleted_same = build_thread("t_deleted", wt_foo, deleted_at: DateTime.utc_now())

    idle_side_chat = %{
      id: "t_side_idle",
      worktree_path: wt_foo,
      side_chat: true,
      runs: [%{status: :completed, checkpoint_pending: false}]
    }

    active_side_chat = %{
      id: "t_side_active",
      worktree_path: wt_foo,
      side_chat: true,
      runs: [%{status: :running, checkpoint_pending: false}]
    }

    stopped_subagent = %{
      id: "t_sub_done",
      worktree_path: wt_foo,
      status: :completed
    }

    assert :ok ==
             CheckpointRestoreSafety.check_isolated(t1, wt_foo,
               other_threads: [sibling_foobar, deleted_same, idle_side_chat, stopped_subagent]
             )

    assert {:error, {:unsafe_restore, :shared_worktree, ^msg}} =
             CheckpointRestoreSafety.check_isolated(t1, wt_foo, other_threads: [nested_active])

    assert {:error, {:unsafe_restore, :shared_worktree, ^msg}} =
             CheckpointRestoreSafety.check_isolated(t1, wt_foo, other_threads: [active_side_chat])

    active_session_proj = %ThreadProjection{
      thread: build_thread("t_session_only", nil),
      provider_sessions: [%{status: :running, detached_at: nil, cwd: wt_nested}]
    }

    assert {:error, {:unsafe_restore, :shared_worktree, ^msg}} =
             CheckpointRestoreSafety.check_isolated(t1, wt_foo,
               other_projections: [active_session_proj]
             )

    # Unsafe rollback via CheckpointRollbackService mutates zero files.
    repo = init_git_repo()
    File.write!(Path.join(repo, "file.txt"), "v1\n")
    git!(repo, ["add", "file.txt"])
    git!(repo, ["commit", "-m", "v1"])
    {:ok, cp1} = CheckpointService.capture(repo, "t_unsafe", 1)

    File.write!(Path.join(repo, "file.txt"), "v2_keep_me\n")
    File.write!(Path.join(repo, "extra.txt"), "keep_extra\n")

    unsafe_proj = %ThreadProjection{
      thread: build_thread("t_unsafe", repo),
      checkpoint_scopes: [
        %CheckpointScope{id: "scp_u", thread_id: "t_unsafe", workspace_root: repo}
      ],
      checkpoints: [
        %Checkpoint{
          id: "cp_u1",
          thread_id: "t_unsafe",
          scope_id: "scp_u",
          run_id: "run_u1",
          git_ref: cp1.git_ref,
          tree_sha: cp1.tree_sha
        }
      ]
    }

    assert {:error, {:unsafe_restore, :shared_worktree, ^msg}} =
             CheckpointRollbackService.restore_checkpoint(unsafe_proj, "cp_u1",
               mode: :restore_files,
               other_threads: [build_thread("t_other", repo)]
             )

    assert File.read!(Path.join(repo, "file.txt")) == "v2_keep_me\n"
    assert File.read!(Path.join(repo, "extra.txt")) == "keep_extra\n"
  end

  test "Runtime integration with CheckpointCaptureService.handler() captures chained Git checkpoints and failed capture advances queued turn" do
    # Part A: Real Git repo captures chained checkpoints on completed turns.
    repo = init_git_repo()

    turn_handler = fn input ->
      case input.message.text do
        "turn 1" ->
          File.write!(Path.join(repo, "turn1.txt"), "hello from turn 1\n")
          :echo

        "turn 2" ->
          File.write!(Path.join(repo, "turn2.txt"), "hello from turn 2\n")
          :echo
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [
          {ScriptedAdapter,
           %{
             instance_id: "prov-git-cp",
             driver: :codex,
             capabilities: rich_capabilities(),
             turn_handler: turn_handler
           }}
        ],
        checkpoint_handler: CheckpointCaptureService.handler(),
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "prov-git-cp",
        worktree_path: repo
      )

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "turn 1")

    proj1 =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending and
              not is_nil(&1.checkpoint_id))
        )
      end)

    assert [cp1] = proj1.checkpoints
    assert cp1.git_ref == "refs/t3code/checkpoints/#{thread_id}/1"
    assert Enum.any?(cp1.files_changed, &(&1.path == "turn1.txt"))
    cp1_sha = git!(repo, ["rev-parse", "--verify", cp1.git_ref])

    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, thread_id, "turn 2")

    proj2 =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending and
              not is_nil(&1.checkpoint_id))
        )
      end)

    assert [_, cp2] = proj2.checkpoints
    assert cp2.git_ref == "refs/t3code/checkpoints/#{thread_id}/2"
    assert Enum.any?(cp2.files_changed, &(&1.path == "turn2.txt"))
    # Turn 2's checkpoint commit chains from Turn 1's checkpoint commit.
    assert git!(repo, ["rev-parse", "#{cp2.git_ref}^"]) == cp1_sha

    # Part B: Failed capture on non-git directory exhausts retries cleanly without stranding queued follow-up turn.
    non_git_dir = make_temp_dir("non_git_runtime")
    test_pid = self()

    fail_turn_handler = fn input ->
      if input.message.text == "first" do
        send(test_pid, {:first_turn_running, input.run_id, self()})

        receive do
          :finish_first_turn -> :echo
        after
          5_000 -> :echo
        end
      else
        :echo
      end
    end

    {:ok, rt_fail} =
      AdapterHarness.start(
        adapters: [
          {ScriptedAdapter,
           %{
             instance_id: "prov-git-fail",
             driver: :codex,
             capabilities: rich_capabilities(),
             turn_handler: fail_turn_handler
           }}
        ],
        checkpoint_handler: CheckpointCaptureService.handler(),
        max_effect_attempts: 1,
        retry_base_ms: 1,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt_fail) end)

    {:ok, fail_tid} =
      AdapterHarness.create_thread(rt_fail,
        provider_instance_id: "prov-git-fail",
        worktree_path: non_git_dir
      )

    capture_log(fn ->
      {:ok, %{result: %{run_id: f1}}} = AdapterHarness.send_message(rt_fail, fail_tid, "first")
      assert_receive {:first_turn_running, ^f1, turn_pid}, 3_000

      {:ok, %{result: %{run_id: f2, status: :queued}}} =
        AdapterHarness.send_message(rt_fail, fail_tid, "second",
          dispatch_mode: %{type: :queue_after_active}
        )

      send(turn_pid, :finish_first_turn)

      done =
        AdapterHarness.wait_for_projection(rt_fail, fail_tid, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == f2 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert Enum.find(done.runs, &(&1.id == f1)).checkpoint_pending == false
      assert done.checkpoints == []

      assert Enum.any?(
               done.messages,
               &(&1.run_id == f2 and &1.role == :assistant and &1.text =~ "second")
             )
    end)
  end

  test "delete_refs/2 removes all hidden checkpoint refs for a thread while preserving refs/heads/* and other threads' refs" do
    repo = init_git_repo()
    branch_before = git!(repo, ["rev-parse", "refs/heads/main"])

    File.write!(Path.join(repo, "a.txt"), "a1\n")
    assert {:ok, _} = CheckpointService.capture(repo, "thr_alpha", 1)
    File.write!(Path.join(repo, "a.txt"), "a2\n")
    assert {:ok, _} = CheckpointService.capture(repo, "thr_alpha", 2)
    assert {:ok, _} = CheckpointService.capture(repo, "thr_beta", 1)

    assert {:ok, 2} == CheckpointService.delete_refs(repo, "thr_alpha")
    assert {:ok, []} == CheckpointService.list_refs(repo, "thr_alpha")

    assert {:ok, ["refs/t3code/checkpoints/thr_beta/1"]} ==
             CheckpointService.list_refs(repo, "thr_beta")

    assert git!(repo, ["rev-parse", "refs/heads/main"]) == branch_before
  end
end
