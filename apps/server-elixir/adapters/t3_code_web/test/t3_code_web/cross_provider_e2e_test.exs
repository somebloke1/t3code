defmodule T3CodeWeb.CrossProviderE2eTest do
  @moduledoc """
  Cross-provider end-to-end integration suite (`WU-QUAL-01`) exercising the
  full Option W1 stack:

  - Authenticated `T3CodeWeb.Server` (HTTP + RFC 6455 WebSocket)
  - Durable WAL `T3Code.SqliteStoreBackend` (`exqlite`)
  - `T3Code.Orchestration.Runtime` (4-lane outbox, recovery, handoff, resets)
  - Real Git hidden-ref `CheckpointCaptureService` + `CheckpointRollbackService`
  - `T3Code.Orchestration.DelegatedTaskCohorts`
  - Multiple provider adapters (`CodexAdapter`, `OpenCodeAdapter`, and opt-in
    live `OpenAiCompatibleAdapter` via LiteLLM)

  Every offline test is explicitly tagged `@tag :fixture`. The opt-in live test
  is tagged `@tag :live_litellm` and gated on `RUN_LIVE_LITELLM=1` using zero
  local GPU resources.
  """

  use ExUnit.Case, async: false

  alias T3Code.Orchestration.{
    CheckpointCaptureService,
    CheckpointRestoreSafety,
    CheckpointService,
    ProviderEventIngestor,
    Runtime
  }

  alias T3Code.Provider.{
    CodexAdapter,
    LiteLLMConfig,
    OpenAiCompatibleAdapter,
    OpenCodeAdapter
  }

  alias T3Code.SqliteStoreBackend
  alias T3CodeWeb.Server
  alias T3CodeWeb.TestSupport.{HttpClient, WsClient}

  @fake_native_script Path.expand("../../../../test/support/fake_native_providers.mjs", __DIR__)
  @fake_acp_script Path.expand("../../../../test/support/fake_acp_agent.mjs", __DIR__)

  @live_skip if System.get_env("RUN_LIVE_LITELLM") == "1",
               do: false,
               else: "Set RUN_LIVE_LITELLM=1 to run live LiteLLM E2E test"

  defp node_bin! do
    System.find_executable("node") || flunk("node executable is required for fixture E2E tests")
  end

  defp make_temp_dir(prefix) do
    unique =
      "#{prefix}_#{System.unique_integer([:positive, :monotonic])}_#{Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)}"

    dir = Path.join(System.tmp_dir!(), unique)
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf(dir) end)
    dir
  end

  defp git!(dir, args) do
    case System.cmd("git", args, cd: dir, stderr_to_stdout: true) do
      {out, 0} -> String.trim(out)
      {out, code} -> flunk("git #{Enum.join(args, " ")} failed (#{code}): #{out}")
    end
  end

  defp init_git_repo(prefix \\ "t3code_e2e_repo") do
    dir = make_temp_dir(prefix)
    git!(dir, ["init", "-b", "main"])
    git!(dir, ["config", "user.name", "E2E Tester"])
    git!(dir, ["config", "user.email", "e2e@example.com"])
    File.write!(Path.join(dir, "app.txt"), "v0\n")
    git!(dir, ["add", "app.txt"])
    git!(dir, ["commit", "-m", "initial commit"])
    dir
  end

  defp fixture_adapters do
    node = node_bin!()

    [
      {CodexAdapter,
       %{
         instance_id: "codex-e2e",
         driver: :codex,
         command: node,
         args: [@fake_native_script, "--mode", "codex"]
       }},
      {OpenCodeAdapter,
       %{
         instance_id: "opencode-e2e",
         driver: :opencode,
         command: node,
         args: [@fake_acp_script]
       }}
    ]
  end

  defp start_stack(db_path, adapters, opts \\ []) do
    token = Keyword.get(opts, :auth_token, "e2e-secret-token")
    capture_checkpoints = Keyword.get(opts, :capture_checkpoints, true)

    checkpoint_handler =
      if capture_checkpoints do
        Keyword.get(opts, :checkpoint_handler, CheckpointCaptureService.handler())
      else
        nil
      end

    rt_opts =
      [
        adapters: adapters,
        store_backend: SqliteStoreBackend,
        store_backend_opts: [path: db_path],
        capture_checkpoints: capture_checkpoints,
        checkpoint_handler: checkpoint_handler,
        auto_run_workers: Keyword.get(opts, :auto_run_workers, true)
      ]

    {:ok, rt} = Runtime.start_link(rt_opts)
    {:ok, server} = Server.start_link(runtime: rt, auth_token: token, coalesce_ms: 20)

    %{rt: rt, server: server, port: Server.port(server), token: token}
  end

  defp stop_stack(%{rt: rt, server: server}) do
    Server.stop(server)
    Runtime.stop(rt)
  end

  defp ws_rpc(ws, id, method, params) do
    :ok = WsClient.send_json(ws, %{id: id, method: method, params: params})
    {:ok, ack, _ignored_events, ws} = WsClient.recv_until_match(ws, &(&1["id"] == id))
    assert is_nil(ack["error"]), "RPC #{method} returned error: #{inspect(ack["error"])}"
    {ack["result"], ws}
  end

  defp wait_for_ws_projection(ws, id_counter, thread_id, predicate, timeout_ms \\ 8_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_for_ws_projection(ws, id_counter, thread_id, predicate, deadline)
  end

  defp do_wait_for_ws_projection(ws, id, thread_id, predicate, deadline) do
    {proj, ws} =
      ws_rpc(ws, id, "orchestration.v2.getThreadProjection", %{threadId: thread_id})

    if predicate.(proj) do
      {proj, id + 1, ws}
    else
      if System.monotonic_time(:millisecond) >= deadline do
        flunk("Timed out waiting for WS projection on #{thread_id}; last=#{inspect(proj)}")
      else
        Process.sleep(25)
        do_wait_for_ws_projection(ws, id + 1, thread_id, predicate, deadline)
      end
    end
  end

  defp wait_for_runtime_projection(rt, thread_id, predicate, timeout_ms \\ 8_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_for_runtime_projection(rt, thread_id, predicate, deadline)
  end

  defp do_wait_for_runtime_projection(rt, thread_id, predicate, deadline) do
    proj = Runtime.get_projection(rt, thread_id)

    if proj && predicate.(proj) do
      proj
    else
      if System.monotonic_time(:millisecond) >= deadline do
        flunk("Timed out waiting for runtime projection on #{thread_id}; last=#{inspect(proj)}")
      else
        Process.sleep(25)
        do_wait_for_runtime_projection(rt, thread_id, predicate, deadline)
      end
    end
  end

  defp find_run!(proj, run_id) do
    Enum.find(proj["runs"], &(&1["id"] == run_id)) || flunk("Missing run #{run_id}")
  end

  defp assistant_text_for_run(proj, run_id) do
    proj["messages"]
    |> Enum.filter(&(&1["runId"] == run_id and &1["role"] == "assistant" and not &1["streaming"]))
    |> Enum.map_join("", & &1["text"])
  end

  defp wait_for_run_completed!(ws, next_id, thread_id, run_id) do
    wait_for_ws_projection(ws, next_id, thread_id, fn p ->
      run = Enum.find(p["runs"], &(&1["id"] == run_id))
      run != nil and run["status"] == "completed" and run["checkpointPending"] == false
    end)
  end

  # ---------------------------------------------------------------------------
  # 1. Fixture E2E: Auth + SQLite + Git Checkpoints + Codex -> OpenCode Switch
  # ---------------------------------------------------------------------------

  @tag :fixture
  test "fixture E2E covers auth, approval, queue, Codex->OpenCode switch, fresh_context, Git checkpoint safety/restore, and command output" do
    repo_dir = init_git_repo()
    db_dir = make_temp_dir("t3code_e2e_db")
    db_path = Path.join(db_dir, "e2e.sqlite3")

    stack = start_stack(db_path, fixture_adapters())
    on_exit(fn -> stop_stack(stack) end)

    %{rt: rt, port: port, token: token} = stack

    # Confirm unauthenticated HTTP and WS upgrade return 401
    assert HttpClient.request(port, "GET", "/api/v2/shell").status == 401
    assert {:rejected, %{status: 401}} = WsClient.connect(port, "/ws")

    {:ok, ws} = WsClient.connect(port, "/ws?token=#{token}")

    head_before = git!(repo_dir, ["rev-parse", "HEAD"])
    branch_before = git!(repo_dir, ["rev-parse", "refs/heads/main"])
    index_before = File.read!(Path.join(repo_dir, ".git/index"))

    # Create thread over authenticated WS RPC
    {create_res, ws} =
      ws_rpc(ws, 1, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "thread.create",
          projectId: "proj-e2e",
          providerInstanceId: "codex-e2e",
          title: "Cross-provider E2E",
          worktreePath: repo_dir,
          runtimeMode: "approval-required"
        }
      })

    thread_id = create_res["result"]["threadId"]
    assert is_binary(thread_id)

    {sub_res, ws} =
      ws_rpc(ws, 2, "orchestration.v2.subscribeThread", %{
        threadId: thread_id,
        afterSequence: 0
      })

    assert sub_res["replayedCount"] >= 1
    next_id = 3

    # --- Approval + hidden Git checkpoint (Run 1 on Codex) ---
    app_path = Path.join(repo_dir, "app.txt")
    File.write!(app_path, "v1-codex\n")

    {r1_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "NEEDS_APPROVAL deploy"
        }
      })

    r1 = r1_res["result"]["runId"]
    next_id = next_id + 1

    {pending_proj, next_id, ws} =
      wait_for_ws_projection(ws, next_id, thread_id, fn p ->
        Enum.any?(p["runtimeRequests"], &(&1["status"] == "pending"))
      end)

    pending_req = Enum.find(pending_proj["runtimeRequests"], &(&1["status"] == "pending"))
    assert pending_req["kind"] == "command"

    {_resp_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "runtime-request.respond",
          threadId: thread_id,
          requestId: pending_req["id"],
          decision: "accept"
        }
      })

    next_id = next_id + 1

    {after_r1, next_id, ws} = wait_for_run_completed!(ws, next_id, thread_id, r1)
    assert assistant_text_for_run(after_r1, r1) =~ "Approved: accept"

    {:ok, refs_after_r1} = CheckpointService.list_refs(repo_dir, thread_id)
    assert length(refs_after_r1) == 1
    assert git!(repo_dir, ["rev-parse", "HEAD"]) == head_before
    assert git!(repo_dir, ["rev-parse", "refs/heads/main"]) == branch_before
    assert File.read!(Path.join(repo_dir, ".git/index")) == index_before

    cp1 = Enum.find(after_r1["checkpoints"], &(&1["runId"] == r1))
    assert cp1 != nil
    assert cp1["gitRef"] in refs_after_r1

    # --- Queued work during active run (Run 2 interrupted -> Run 3 completes) ---
    {r2_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "SLOW_TURN hold"
        }
      })

    r2 = r2_res["result"]["runId"]
    next_id = next_id + 1

    {_running_proj, next_id, ws} =
      wait_for_ws_projection(ws, next_id, thread_id, fn p ->
        find_run!(p, r2)["status"] == "running"
      end)

    {r3_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "queued follow-up",
          dispatchMode: %{type: "queue_after_active"}
        }
      })

    r3 = r3_res["result"]["runId"]
    next_id = next_id + 1

    {queued_proj, next_id, ws} =
      wait_for_ws_projection(ws, next_id, thread_id, fn p ->
        find_run!(p, r2)["status"] == "running" and find_run!(p, r3)["status"] == "queued"
      end)

    assert find_run!(queued_proj, r3)["status"] == "queued"

    {_int_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "run.interrupt",
          threadId: thread_id,
          runId: r2,
          holdQueue: false
        }
      })

    next_id = next_id + 1

    {after_r2, next_id, ws} =
      wait_for_ws_projection(ws, next_id, thread_id, fn p ->
        find_run!(p, r2)["status"] == "interrupted"
      end)

    # Interrupted turns intentionally do not auto-promote queued runs; operator resumes queue explicitly.
    assert find_run!(after_r2, r3)["status"] == "queued"

    {_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{type: "queue.resume", threadId: thread_id}
      })

    next_id = next_id + 1

    {after_r3, next_id, ws} = wait_for_run_completed!(ws, next_id, thread_id, r3)
    assert find_run!(after_r3, r2)["status"] == "interrupted"
    assert assistant_text_for_run(after_r3, r3) == "Codex(queued follow-up)"

    # --- Cross-provider switch (Codex -> OpenCode/ACP) + handoff continuity ---
    {_sw_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "provider.switch",
          threadId: thread_id,
          targetProviderInstanceId: "opencode-e2e",
          modelSelection: %{instanceId: "opencode-e2e", model: "Default"}
        }
      })

    next_id = next_id + 1
    File.write!(app_path, "v2-opencode\n")

    {r4_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "verify cross-provider handoff"
        }
      })

    r4 = r4_res["result"]["runId"]
    next_id = next_id + 1

    {after_r4, next_id, ws} = wait_for_run_completed!(ws, next_id, thread_id, r4)
    assert after_r4["thread"]["providerInstanceId"] == "opencode-e2e"
    r4_text = assistant_text_for_run(after_r4, r4)
    assert String.starts_with?(r4_text, "ACP(")
    assert r4_text =~ "queued follow-up"
    assert r4_text =~ "verify cross-provider handoff"

    {:ok, refs_after_r4} = CheckpointService.list_refs(repo_dir, thread_id)
    assert length(refs_after_r4) >= 2

    # --- fresh_context: true reset does not leak cleared history ---
    {r5_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "fresh context reset",
          freshContext: true
        }
      })

    r5 = r5_res["result"]["runId"]
    next_id = next_id + 1

    {after_r5, next_id, ws} = wait_for_run_completed!(ws, next_id, thread_id, r5)
    r5_text = assistant_text_for_run(after_r5, r5)
    assert r5_text == "ACP(fresh context reset)"
    refute r5_text =~ "queued follow-up"

    {r6_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "post-reset follow-up"
        }
      })

    r6 = r6_res["result"]["runId"]
    next_id = next_id + 1

    {after_r6, next_id, ws} = wait_for_run_completed!(ws, next_id, thread_id, r6)
    r6_text = assistant_text_for_run(after_r6, r6)
    assert r6_text == "ACP(post-reset follow-up)"
    refute r6_text =~ "queued follow-up"

    # --- Git checkpoint rollback safety & restore over authenticated WS RPC ---
    # 1. Golden T3 Code invariant: reject rollback on provider that cannot roll back conversation (opencode-e2e).
    :ok =
      WsClient.send_json(ws, %{
        id: next_id,
        method: "orchestration.v2.dispatchCommand",
        params: %{
          command: %{
            type: "checkpoint.rollback",
            threadId: thread_id,
            checkpointId: cp1["id"],
            restoreFiles: true
          }
        }
      })

    {:ok, opencode_rb_err, _ignored, ws} =
      WsClient.recv_until_match(ws, &(&1["id"] == next_id))

    assert opencode_rb_err["error"]["message"] =~ "provider_cannot_rollback_conversation"
    next_id = next_id + 1

    # 2. Switch back to codex-e2e and run r7 so an active Codex provider thread exists.
    {_sw_back_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "provider.switch",
          threadId: thread_id,
          targetProviderInstanceId: "codex-e2e",
          modelSelection: %{instanceId: "codex-e2e", model: "Default"}
        }
      })

    next_id = next_id + 1

    {r7_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "return to codex"
        }
      })

    r7 = r7_res["result"]["runId"]
    next_id = next_id + 1
    {_after_r7, next_id, ws} = wait_for_run_completed!(ws, next_id, thread_id, r7)

    # 3. Mutate workspace and create a conflicting sibling thread on the same worktree.
    extra_path = Path.join(repo_dir, "extra.txt")
    File.write!(app_path, "v3-dirty\n")
    File.write!(extra_path, "temp\n")

    {sib_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "thread.create",
          projectId: "proj-e2e",
          providerInstanceId: "codex-e2e",
          title: "Conflicting Sibling",
          worktreePath: repo_dir
        }
      })

    sibling_id = sib_res["result"]["threadId"]
    next_id = next_id + 1

    # Unsafe rollback over WS RPC must be refused before touching files or rolling back runs.
    {_unsafe_rb_ack, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "checkpoint.rollback",
          threadId: thread_id,
          checkpointId: cp1["id"],
          restoreFiles: true
        }
      })

    next_id = next_id + 1

    {refused_proj, next_id, ws} =
      wait_for_ws_projection(ws, next_id, thread_id, fn p ->
        p["thread"]["rollbackRequestId"] == nil and is_binary(p["thread"]["rollbackFailure"])
      end)

    assert refused_proj["thread"]["rollbackFailure"] ==
             CheckpointRestoreSafety.shared_workspace_restore_message()

    assert find_run!(refused_proj, r7)["status"] == "completed"
    assert File.read!(app_path) == "v3-dirty\n"
    assert File.exists?(extra_path)

    # 4. Delete conflicting sibling via WS RPC and execute clean isolated restore over WS RPC.
    {_del_res, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{type: "thread.delete", threadId: sibling_id}
      })

    next_id = next_id + 1

    {_clean_rb_ack, ws} =
      ws_rpc(ws, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "checkpoint.rollback",
          threadId: thread_id,
          checkpointId: cp1["id"],
          restoreFiles: true
        }
      })

    next_id = next_id + 1

    {restored_proj, next_id, ws} =
      wait_for_ws_projection(ws, next_id, thread_id, fn p ->
        find_run!(p, r7)["status"] == "rolled_back" and
          p["thread"]["rollbackRequestId"] == nil and
          is_nil(p["thread"]["rollbackFailure"])
      end)

    assert find_run!(restored_proj, r7)["status"] == "rolled_back"
    assert File.read!(app_path) == "v1-codex\n"
    refute File.exists?(extra_path)
    assert git!(repo_dir, ["rev-parse", "HEAD"]) == head_before
    assert git!(repo_dir, ["rev-parse", "refs/heads/main"]) == branch_before

    # --- Live ProviderEventIngestor -> CommandOutputHub -> authenticated WS bridge ---
    item_id = "e2e-cmd-item-1"
    {:ok, cmd_ws} = WsClient.connect(port, "/ws?token=#{token}")

    :ok =
      WsClient.send_json(cmd_ws, %{
        id: next_id,
        method: "orchestration.v2.subscribeCommandOutput",
        params: %{threadId: thread_id, itemId: item_id, afterSeq: 0}
      })

    {:ok, sub_cmd_ack, cmd_ws} = WsClient.recv_json(cmd_ws)
    assert sub_cmd_ack["id"] == next_id
    assert sub_cmd_ack["result"]["replayedCount"] == 0

    :ok =
      ProviderEventIngestor.ingest(rt.event_sink, "ps-e2e", %{
        type: :"command_output.delta",
        thread_id: thread_id,
        item_id: item_id,
        chunk: "step-1\n"
      })

    :ok =
      ProviderEventIngestor.ingest(rt.event_sink, "ps-e2e", %{
        type: :"command_output.delta",
        thread_id: thread_id,
        item_id: item_id,
        chunk: "step-2\n"
      })

    :ok =
      ProviderEventIngestor.ingest(rt.event_sink, "ps-e2e", %{
        type: :"command_output.delta",
        thread_id: thread_id,
        item_id: item_id,
        chunk: "",
        done: true,
        exit_code: 0
      })

    {[f1, f2, f3], cmd_ws} = WsClient.collect_json_frames(cmd_ws, 3)
    assert %{"type" => "command.output", "seq" => 1, "chunk" => "step-1\n", "done" => false} = f1
    assert %{"type" => "command.output", "seq" => 2, "chunk" => "step-2\n", "done" => false} = f2

    assert %{
             "type" => "command.output",
             "seq" => 3,
             "chunk" => "",
             "done" => true,
             "exitCode" => 0
           } = f3

    WsClient.close(cmd_ws)
    WsClient.close(ws)
  end

  # ---------------------------------------------------------------------------
  # 2. Live WS RPC: DelegatedTaskCohorts + CompactionScheduler
  # ---------------------------------------------------------------------------

  @tag :fixture
  test "fixture E2E verifies CohortManager non-escalation, :all_settled WS wake push, duplicate idempotency, and CompactionScheduler RPCs over authenticated WebSocket" do
    db_dir = make_temp_dir("t3code_e2e_deleg")
    db_path = Path.join(db_dir, "deleg.sqlite3")

    stack = start_stack(db_path, fixture_adapters(), capture_checkpoints: false)
    on_exit(fn -> stop_stack(stack) end)

    {:ok, ws} = WsClient.connect(stack.port, "/ws?token=#{stack.token}")

    {create_res, ws} =
      ws_rpc(ws, 1, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "thread.create",
          projectId: "proj-deleg",
          providerInstanceId: "codex-e2e",
          title: "Parent Delegator",
          runtimeMode: "auto-accept-edits"
        }
      })

    parent_id = create_res["result"]["threadId"]

    {_sub_res, ws} =
      ws_rpc(ws, 2, "orchestration.v2.subscribeThread", %{
        threadId: parent_id,
        afterSequence: 0
      })

    # Escalation beyond live parent mode ("auto-accept-edits") is denied over WS RPC
    :ok =
      WsClient.send_json(ws, %{
        id: 3,
        method: "orchestration.v2.dispatchCohort",
        params: %{
          command: %{
            type: "create_cohort",
            cohortId: "cohort-bad",
            parentThreadId: parent_id,
            childIds: ["c1"],
            childRuntimeMode: "full-access"
          }
        }
      })

    {:ok, esc_err, _ignored, ws} = WsClient.recv_until_match(ws, &(&1["id"] == 3))
    assert esc_err["error"]["message"] =~ "runtime_mode_escalation_denied"

    # Inherited mode steps down to supported child mode ("approval-required")
    {c_res, ws} =
      ws_rpc(ws, 4, "orchestration.v2.dispatchCohort", %{
        command: %{
          type: "create_cohort",
          cohortId: "cohort-1",
          parentThreadId: parent_id,
          childIds: ["c1", "c2"],
          wakePolicy: "all-settled",
          childRuntimeMode: "inherit",
          supportedRuntimeModes: ["approval-required"]
        }
      })

    assert c_res["cohort"]["children"]["c1"]["runtimeMode"] == "approval_required"
    assert c_res["cohort"]["children"]["c2"]["runtimeMode"] == "approval_required"

    # Confirm delegated_task.event pushed over subscribed WS for cohort.created
    {:ok, created_push, _ignored, ws} =
      WsClient.recv_until_match(
        ws,
        &(&1["type"] == "delegated_task.event" and
            &1["event"]["type"] == "delegated_task.cohort.created")
      )

    assert created_push["parentThreadId"] == parent_id

    {_s1, ws} =
      ws_rpc(ws, 5, "orchestration.v2.dispatchCohort", %{
        command: %{type: "record_child_started", cohortId: "cohort-1", childId: "c1"}
      })

    {_s2, ws} =
      ws_rpc(ws, 6, "orchestration.v2.dispatchCohort", %{
        command: %{type: "record_child_started", cohortId: "cohort-1", childId: "c2"}
      })

    # First terminal child does not wake :all_settled cohort yet
    {t1_res, ws} =
      ws_rpc(ws, 7, "orchestration.v2.dispatchCohort", %{
        command: %{
          type: "record_child_terminal",
          cohortId: "cohort-1",
          childId: "c1",
          status: "completed",
          result: "ok"
        }
      })

    assert [%{"type" => "delegated_task.child.completed"}] = t1_res["events"]

    # Second terminal child settles cohort and pushes parent wake over WS
    {t2_res, ws} =
      ws_rpc(ws, 8, "orchestration.v2.dispatchCohort", %{
        command: %{
          type: "record_child_terminal",
          cohortId: "cohort-1",
          childId: "c2",
          status: "cancelled"
        }
      })

    assert [
             %{"type" => "delegated_task.child.cancelled"},
             %{"type" => "delegated_task.parent.woken", "payload" => wake_payload}
           ] = t2_res["events"]

    assert wake_payload["parentThreadId"] == parent_id

    assert wake_payload["delegatedCompletion"]["summary"] == %{
             "total" => 2,
             "completed" => 1,
             "failed" => 0,
             "cancelled" => 1,
             "interrupted" => 0,
             "active" => 0
           }

    {:ok, wake_push, _ignored, ws} =
      WsClient.recv_until_match(
        ws,
        &(&1["type"] == "delegated_task.event" and
            &1["event"]["type"] == "delegated_task.parent.woken")
      )

    assert wake_push["parentThreadId"] == parent_id

    # Duplicate terminal submission is idempotent over WS RPC
    {dup_res, ws} =
      ws_rpc(ws, 9, "orchestration.v2.dispatchCohort", %{
        command: %{
          type: "record_child_terminal",
          cohortId: "cohort-1",
          childId: "c2",
          status: "completed"
        }
      })

    assert dup_res["events"] == []

    # Query cohort and listCohorts over WS RPC (verifies MapSet JSON encoding)
    {fetched, ws} = ws_rpc(ws, 10, "orchestration.v2.getCohort", %{cohortId: "cohort-1"})
    assert length(fetched["wakeHistory"]) == 1
    assert fetched["wokenReasons"] == ["all_settled"]

    {listed, ws} = ws_rpc(ws, 11, "orchestration.v2.listCohorts", %{parentThreadId: parent_id})
    assert [%{"cohortId" => "cohort-1"}] = listed

    # CompactionScheduler RPC endpoints
    {sweep_res, ws} = ws_rpc(ws, 12, "orchestration.v2.runCompactionSweep", %{})
    assert is_list(sweep_res["plans"])
    assert sweep_res["status"]["sweepCount"] >= 1

    {comp_status, ws} = ws_rpc(ws, 13, "orchestration.v2.compactionStatus", %{})
    assert comp_status["sweepCount"] >= 1

    WsClient.close(ws)
  end

  # ---------------------------------------------------------------------------
  # 3. Fixture E2E: Forced SQLite Restart + Recovery + WS afterSequence Replay
  # ---------------------------------------------------------------------------

  @tag :fixture
  test "fixture E2E recovers active+queued Codex runs after forced SQLite restart and catches up WS via afterSequence" do
    db_dir = make_temp_dir("t3code_e2e_restart")
    db_path = Path.join(db_dir, "restart.sqlite3")

    stack1 = start_stack(db_path, fixture_adapters(), capture_checkpoints: false)

    {:ok, ws1} = WsClient.connect(stack1.port, "/ws?token=#{stack1.token}")

    {create_res, ws1} =
      ws_rpc(ws1, 1, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "thread.create",
          projectId: "proj-restart",
          providerInstanceId: "codex-e2e",
          title: "Restart Durability"
        }
      })

    thread_id = create_res["result"]["threadId"]

    {_sub1, ws1} =
      ws_rpc(ws1, 2, "orchestration.v2.subscribeThread", %{
        threadId: thread_id,
        afterSequence: 0
      })

    {r1_res, ws1} =
      ws_rpc(ws1, 3, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "before restart"
        }
      })

    r1 = r1_res["result"]["runId"]

    {_after_r1, next_id, ws1} = wait_for_run_completed!(ws1, 4, thread_id, r1)

    # Record committed event cursor after run 1 completes
    {sub_cursor, ws1} =
      ws_rpc(ws1, next_id, "orchestration.v2.subscribeThread", %{
        threadId: thread_id,
        afterSequence: 0
      })

    seq_before_restart = sub_cursor["lastSequence"]
    assert seq_before_restart > 0
    next_id = next_id + 1

    # Start active SLOW_TURN (run 2) and queue follow-up (run 3)
    {r2_res, ws1} =
      ws_rpc(ws1, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "SLOW_TURN crash_victim"
        }
      })

    r2 = r2_res["result"]["runId"]
    next_id = next_id + 1

    {_r2_running, next_id, ws1} =
      wait_for_ws_projection(ws1, next_id, thread_id, fn p ->
        find_run!(p, r2)["status"] == "running"
      end)

    {r3_res, ws1} =
      ws_rpc(ws1, next_id, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "queued_survives_restart",
          dispatchMode: %{type: "queue_after_active"}
        }
      })

    r3 = r3_res["result"]["runId"]
    next_id = next_id + 1

    {_r3_queued, _next_id, ws1} =
      wait_for_ws_projection(ws1, next_id, thread_id, fn p ->
        find_run!(p, r2)["status"] == "running" and find_run!(p, r3)["status"] == "queued"
      end)

    # Simulate restart while run 2 is active and run 3 is queued in SQLite
    WsClient.close(ws1)
    stop_stack(stack1)

    stack2 =
      start_stack(db_path, fixture_adapters(),
        capture_checkpoints: false,
        auto_run_workers: true
      )

    on_exit(fn -> stop_stack(stack2) end)

    # Callers explicitly invoke Runtime.recover/2 on startup after restart
    # (stale :running lease recovery is also verified directly in sqlite_store_backend_test.exs).
    {:ok, recovery} = Runtime.recover(stack2.rt)
    assert thread_id in recovery.recovered_thread_ids
    assert thread_id in recovery.enqueued_continue_thread_ids

    recovered_proj =
      wait_for_runtime_projection(stack2.rt, thread_id, fn p ->
        r2_state = Enum.find(p.runs, &(&1.id == r2))
        r3_state = Enum.find(p.runs, &(&1.id == r3))

        r2_state != nil and r2_state.status == :interrupted and
          r3_state != nil and r3_state.status == :completed
      end)

    assert length(recovered_proj.runs) == 3

    assert Enum.any?(
             recovered_proj.messages,
             &(&1.run_id == r3 and &1.role == :assistant and not &1.streaming and
                 &1.text == "Codex(queued_survives_restart)")
           )

    # Reconnect WS client #2 with afterSequence: seq_before_restart
    {:ok, ws2} = WsClient.connect(stack2.port, "/ws?token=#{stack2.token}")

    :ok =
      WsClient.send_json(ws2, %{
        id: 100,
        method: "orchestration.v2.subscribeThread",
        params: %{threadId: thread_id, afterSequence: seq_before_restart}
      })

    {:ok, ack2, ws2} = WsClient.recv_json(ws2)
    assert ack2["id"] == 100
    replayed_count = ack2["result"]["replayedCount"]
    assert replayed_count > 0

    {replayed_frames, ws2} = WsClient.collect_json_frames(ws2, replayed_count)
    seqs = Enum.map(replayed_frames, & &1["sequence"])
    assert Enum.all?(seqs, &(&1 > seq_before_restart))
    assert seqs == Enum.sort(seqs)
    assert Enum.uniq(seqs) == seqs

    assert Enum.any?(replayed_frames, fn f ->
             f["event"]["type"] == "run.updated" and
               f["event"]["payload"]["id"] == r2 and
               f["event"]["payload"]["status"] == "interrupted"
           end)

    assert Enum.any?(replayed_frames, fn f ->
             f["event"]["type"] == "run.updated" and
               f["event"]["payload"]["id"] == r3 and
               f["event"]["payload"]["status"] == "completed"
           end)

    {ws_proj, ws2} =
      ws_rpc(ws2, 101, "orchestration.v2.getThreadProjection", %{threadId: thread_id})

    assert length(ws_proj["runs"]) == 3
    assert find_run!(ws_proj, r2)["status"] == "interrupted"
    assert find_run!(ws_proj, r3)["status"] == "completed"
    assert assistant_text_for_run(ws_proj, r3) == "Codex(queued_survives_restart)"

    WsClient.close(ws2)
  end

  # ---------------------------------------------------------------------------
  # 4. Live E2E (opt-in RUN_LIVE_LITELLM=1, zero local GPU): glm-5.3-flash
  # ---------------------------------------------------------------------------

  @tag :live_litellm
  @tag skip: @live_skip
  test "live E2E routes authenticated WS message through LiteLLM glm-5.3-flash and persists reply across SQLite restart" do
    base_url = System.get_env("LITELLM_BASE_URL") || "http://127.0.0.1:3333/v1"
    model = System.get_env("LITELLM_MODEL") || "glm-5.3-flash"
    api_key = System.get_env("LITELLM_API_KEY")

    assert {:ok, readiness} =
             LiteLLMConfig.verify_readiness(
               base_url: base_url,
               default_model: model,
               api_key: api_key
             )

    assert readiness.model == model

    {:ok, cfg} =
      LiteLLMConfig.resolve(
        base_url: base_url,
        default_model: model,
        api_key: api_key,
        stream: true,
        max_tokens: 512,
        request_timeout_ms: 60_000
      )

    db_dir = make_temp_dir("t3code_e2e_live")
    db_path = Path.join(db_dir, "live.sqlite3")
    adapters = [{OpenAiCompatibleAdapter, cfg}]

    stack1 = start_stack(db_path, adapters, capture_checkpoints: false)

    {:ok, ws} = WsClient.connect(stack1.port, "/ws?token=#{stack1.token}")

    {create_res, ws} =
      ws_rpc(ws, 1, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "thread.create",
          projectId: "proj-live",
          providerInstanceId: cfg.instance_id,
          title: "Live LiteLLM E2E",
          runtimeMode: "full-access"
        }
      })

    thread_id = create_res["result"]["threadId"]

    {_sub_res, ws} =
      ws_rpc(ws, 2, "orchestration.v2.subscribeThread", %{
        threadId: thread_id,
        afterSequence: 0
      })

    {msg_res, ws} =
      ws_rpc(ws, 3, "orchestration.v2.dispatchCommand", %{
        command: %{
          type: "message.dispatch",
          threadId: thread_id,
          text: "Reply with the exact token QUAL_E2E_LIVE_OK and nothing else."
        }
      })

    run_id = msg_res["result"]["runId"]

    {:ok, terminal_push, _seen, ws} =
      WsClient.recv_until_match(
        ws,
        fn frame ->
          frame["type"] == "orchestration.event" and
            frame["event"]["type"] == "run.updated" and
            frame["event"]["payload"]["id"] == run_id and
            frame["event"]["payload"]["status"] in ["completed", "failed"]
        end,
        [],
        60_000
      )

    assert terminal_push["event"]["payload"]["status"] == "completed"

    {proj1, ws} =
      ws_rpc(ws, 4, "orchestration.v2.getThreadProjection", %{threadId: thread_id})

    assert assistant_text_for_run(proj1, run_id) =~ "QUAL_E2E_LIVE_OK"

    WsClient.close(ws)
    stop_stack(stack1)

    # Restart against the exact same SQLite DB and verify authenticated HTTP readback
    stack2 = start_stack(db_path, adapters, capture_checkpoints: false)
    on_exit(fn -> stop_stack(stack2) end)

    resp =
      HttpClient.request(
        stack2.port,
        "GET",
        "/api/v2/threads/#{thread_id}",
        [{"authorization", "Bearer #{stack2.token}"}]
      )

    assert resp.status == 200
    proj2 = JSON.decode!(resp.body)
    assert find_run!(proj2, run_id)["status"] == "completed"
    assert assistant_text_for_run(proj2, run_id) =~ "QUAL_E2E_LIVE_OK"
  end
end
