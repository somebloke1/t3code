defmodule T3Code.Provider.AcpAdapterContractTest do
  use ExUnit.Case, async: true
  use T3Code.ProviderTesting.AdapterContract

  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.Runtime
  alias T3Code.Provider.{AcpAdapter, SessionManager}
  alias T3Code.ProviderTesting.{AdapterHarness, ScriptedAdapter}

  @fake_acp_script Path.expand("../../support/fake_acp_agent.mjs", __DIR__)

  @impl true
  def adapter_spec do
    {AcpAdapter,
     %{
       instance_id: "acp-local-1",
       driver: :acp,
       command: System.find_executable("node"),
       args: [@fake_acp_script]
     }}
  end

  test "streams reasoning, tool_call -> tool_call_update, plan, and chunked text over real stdio JSON-RPC Port",
       %{
         runtime: rt,
         instance_id: instance_id
       } do
    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    {:ok, %{result: %{run_id: run_id}}} =
      AdapterHarness.send_message(rt, thread_id, "Hello real ACP")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == run_id and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             proj.messages,
             &(&1.role == :assistant and &1.text == "ACP(Hello real ACP)" and not &1.streaming)
           )

    assert Enum.any?(
             proj.turn_items,
             &(&1.type == :reasoning and &1.payload[:text] == "Thinking carefully...")
           )

    assert Enum.any?(
             proj.turn_items,
             &(&1.type == :command_execution and &1.status == :completed)
           )

    assert Enum.any?(proj.plans, &(&1.kind == :todo_list and length(&1.steps) == 2))
  end

  test "handles bidirectional session/request_permission over stdio JSON-RPC", %{
    runtime: rt,
    instance_id: instance_id
  } do
    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, %{result: %{run_id: run_id}}} =
      AdapterHarness.send_message(rt, thread_id, "NEEDS_PERMISSION")

    waiting_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :waiting)) and
          Enum.any?(p.runtime_requests, &(&1.status == :pending and &1.kind == :permission))
      end)

    req = Enum.find(waiting_proj.runtime_requests, &(&1.status == :pending))

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"runtime-request.respond",
        thread_id: thread_id,
        request_id: req.id,
        decision: :accept
      })

    done_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == run_id and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             done_proj.messages,
             &(&1.role == :assistant and &1.text == "Permission selected: allow_once")
           )
  end

  test "sends session/cancel over stdio JSON-RPC and settles open tool calls on interrupt", %{
    runtime: rt,
    instance_id: instance_id
  } do
    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    {:ok, %{result: %{run_id: run_id}}} =
      AdapterHarness.send_message(rt, thread_id, "HOLD_UNTIL_CANCEL")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.turn_items, &(&1.type == :command_execution and &1.status == :running))
    end)

    {:ok, _} =
      Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: run_id})

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :interrupted))
      end)

    assert Enum.all?(settled.turn_items, &(&1.status not in [:running, :pending]))
  end

  for resume_mode <- ["--no-session-load", "--lost-session", "--resume-only"] do
    @tag resume_mode: resume_mode
    test "detaches a live ACP turn and restores conversation after #{resume_mode}", %{
      resume_mode: resume_mode
    } do
      {AcpAdapter, config} = adapter_spec()
      config = Map.update!(config, :args, &(&1 ++ [resume_mode]))

      {:ok, rt} =
        AdapterHarness.start(
          adapters: [{AcpAdapter, config}],
          capture_checkpoints: false,
          max_effect_attempts: 2,
          retry_base_ms: 5
        )

      on_exit(fn -> Runtime.stop(rt) end)

      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: config.instance_id,
          runtime_mode: :approval_required
        )

      {:ok, _} = AdapterHarness.send_message(rt, thread_id, "Saved fact")

      original =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          match?([%{status: :completed}], p.runs)
        end)

      [original_thread] = original.provider_threads
      [session] = SessionManager.list_sessions(rt.session_manager)
      monitor = Process.monitor(session.pid)
      session_id = session.id

      {:ok, _} = AdapterHarness.send_message(rt, thread_id, "NEEDS_PERMISSION")

      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        match?([%{status: :pending}], p.runtime_requests)
      end)

      assert {:ok, _} =
               Runtime.dispatch(rt, %{
                 type: :"provider-session.detach",
                 thread_id: thread_id,
                 provider_session_id: session_id
               })

      assert_receive {:DOWN, ^monitor, :process, _, :normal}, 3_000

      detached =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
        end)

      assert [%{status: :completed}, %{status: :interrupted}] = detached.runs
      assert [%{status: :cancelled}] = detached.runtime_requests
      assert SessionManager.list_sessions(rt.session_manager) == []

      {:ok, %{result: %{run_id: return_run}}} =
        AdapterHarness.send_message(rt, thread_id, "Continue")

      returned =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == return_run and &1.status in [:completed, :failed]))
        end)

      assert %{status: :completed, context_handoff_id: handoff_id} =
               Enum.find(returned.runs, &(&1.id == return_run))

      assert [restored_thread] = returned.provider_threads
      assert restored_thread.id == original_thread.id
      assert restored_thread.provider_session_id != session.id

      assert [assistant_message] =
               Enum.filter(
                 returned.messages,
                 &(&1.run_id == return_run and &1.role == :assistant)
               )

      if resume_mode == "--resume-only" do
        assert handoff_id == nil
        assert returned.context_handoffs == []
        assert restored_thread.native_thread_ref == original_thread.native_thread_ref
        assert assistant_message.text == "ACP(Continue)"
      else
        assert [%{id: ^handoff_id, status: :applied}] = returned.context_handoffs
        assert restored_thread.native_thread_ref != original_thread.native_thread_ref
        assert assistant_message.text =~ "[user] Saved fact"
        assert assistant_message.text =~ "[assistant] ACP(Saved fact)"
        assert assistant_message.text =~ "User request:\nContinue"
        refute assistant_message.text =~ "NEEDS_PERMISSION"
      end
    end
  end

  # Mirrors selectPermissionOptionId in packages/provider-acp/src/server/adapter.ts (v0.1.17):
  # an explicit `accept` only ever selects `allow_once`; `acceptForSession` prefers
  # `allow_always` and falls back to `allow_once`; `decline` selects `reject_once`.
  describe "session/request_permission approval scope" do
    setup %{runtime: rt, instance_id: instance_id} do
      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: instance_id,
          runtime_mode: :approval_required
        )

      {:ok, %{thread_id: thread_id}}
    end

    defp ask_and_respond(rt, thread_id, prompt, decision) do
      {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, prompt)

      waiting =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runtime_requests,
            &(&1.status == :pending and &1.kind == :permission and &1.provider_turn_id != nil)
          ) and Enum.any?(p.runs, &(&1.id == run_id and &1.status == :waiting))
        end)

      req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))

      {:ok, _} =
        Runtime.dispatch(rt, %{
          type: :"runtime-request.respond",
          thread_id: thread_id,
          request_id: req.id,
          decision: decision
        })

      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status in [:completed, :interrupted, :failed]))
      end)
      |> then(fn p -> {run_id, p} end)
    end

    defp assistant_text(proj, run_id) do
      proj.messages
      |> Enum.filter(&(&1.role == :assistant and &1.run_id == run_id))
      |> Enum.map_join(& &1.text)
    end

    test "accept selects allow_once on a card that offers it", %{runtime: rt, thread_id: tid} do
      {run_id, proj} = ask_and_respond(rt, tid, "NEEDS_PERMISSION", :accept)
      assert assistant_text(proj, run_id) == "Permission selected: allow_once"
    end

    test "acceptForSession prefers allow_once when the card offers no allow_always", %{
      runtime: rt,
      thread_id: tid
    } do
      {run_id, proj} = ask_and_respond(rt, tid, "NEEDS_PERMISSION", :accept_for_session)
      assert assistant_text(proj, run_id) == "Permission selected: allow_once"
    end

    test "accept never escalates to allow_always; it cancels when allow_once is unavailable", %{
      runtime: rt,
      thread_id: tid
    } do
      {run_id, proj} = ask_and_respond(rt, tid, "NEEDS_PERMISSION_ALWAYS", :accept)
      assert assistant_text(proj, run_id) == "Permission cancelled"
      refute assistant_text(proj, run_id) =~ "allow_always"
    end

    test "acceptForSession selects allow_always when offered", %{runtime: rt, thread_id: tid} do
      {run_id, proj} = ask_and_respond(rt, tid, "NEEDS_PERMISSION_ALWAYS", :accept_for_session)
      assert assistant_text(proj, run_id) == "Permission selected: allow_always"
    end

    test "decline selects reject_once and never rejects persistently", %{
      runtime: rt,
      thread_id: tid
    } do
      {run_id, proj} = ask_and_respond(rt, tid, "NEEDS_PERMISSION_ALWAYS", :decline)
      assert assistant_text(proj, run_id) == "Permission selected: reject_once"
    end
  end

  describe "clientPolicy auto-approval and grants at the ACP boundary" do
    test "full_access auto-approves preferring allow_once over allow_always and falls back to allow_always",
         %{runtime: rt, instance_id: instance_id} do
      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: instance_id,
          runtime_mode: :full_access
        )

      # Agent lists allow_always before allow_once; auto-approval must still prefer allow_once.
      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_EXEC_PERMISSION")

      p1 =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert p1.runtime_requests == []

      assert Enum.any?(
               p1.messages,
               &(&1.run_id == r1 and &1.text == "Permission selected: allow_once")
             )

      # When only allow_always is offered, auto-approval falls back to allow_always.
      {:ok, %{result: %{run_id: r2}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_PERMISSION_ALWAYS")

      p2 =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert p2.runtime_requests == []

      assert Enum.any?(
               p2.messages,
               &(&1.run_id == r2 and &1.text == "Permission selected: allow_always")
             )
    end

    test "approval_required auto-allows read tools and records execute grants on approval", %{
      runtime: rt,
      instance_id: instance_id
    } do
      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: instance_id,
          runtime_mode: :approval_required
        )

      # Read tools never ask even in approval_required mode.
      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_READ_PERMISSION")

      p1 =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert p1.runtime_requests == []

      assert Enum.any?(
               p1.messages,
               &(&1.run_id == r1 and &1.text == "Permission selected: allow_once")
             )

      # Execute tools ask; approving with :accept_for_session records a session execute grant.
      {:ok, %{result: %{run_id: r2}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_EXEC_PERMISSION")

      waiting =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runtime_requests, &(&1.status == :pending and &1.kind == :permission))
        end)

      req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))

      {:ok, _} =
        Runtime.dispatch(rt, %{
          type: :"runtime-request.respond",
          thread_id: thread_id,
          request_id: req.id,
          decision: :accept_for_session
        })

      p2 =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert Enum.any?(
               p2.messages,
               &(&1.run_id == r2 and &1.text == "Permission selected: allow_always")
             )

      [live_session | _] = T3Code.Provider.SessionManager.list_sessions(rt.session_manager)
      grants = AcpAdapter.client_policy_grants(live_session.pid)
      assert T3Code.Provider.AcpClientPolicy.Grants.allows_execute?(grants, nil) == true
    end

    test "auto_accept_edits auto-approves edits inside workspace and asks for edits outside or execute",
         %{runtime: rt, instance_id: instance_id} do
      workspace = Path.join(System.tmp_dir!(), "t3_acp_ws_#{System.unique_integer([:positive])}")
      File.mkdir_p!(workspace)
      on_exit(fn -> File.rm_rf!(workspace) end)

      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: instance_id,
          runtime_mode: :auto_accept_edits,
          worktree_path: workspace
        )

      # Edit inside workspace is auto-approved.
      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_EDIT_PERMISSION:src/app.ex")

      p1 =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert p1.runtime_requests == []

      assert Enum.any?(
               p1.messages,
               &(&1.run_id == r1 and &1.text == "Permission selected: allow_once")
             )

      # Edit outside workspace asks the user.
      {:ok, %{result: %{run_id: r2}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_EDIT_PERMISSION:../outside.ex")

      waiting =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runtime_requests, &(&1.status == :pending and &1.kind == :permission))
        end)

      req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))

      {:ok, _} =
        Runtime.dispatch(rt, %{
          type: :"runtime-request.respond",
          thread_id: thread_id,
          request_id: req.id,
          decision: :decline
        })

      p2 =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert Enum.any?(
               p2.messages,
               &(&1.run_id == r2 and &1.text == "Permission selected: reject_once")
             )

      # ID-only permission request inherits tracked tool's kind & locations (inside workspace -> auto-approved).
      {:ok, %{result: %{run_id: r3}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_TRACKED_EDIT_PERMISSION:src/tracked.ex")

      p3 =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r3 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert Enum.any?(
               p3.messages,
               &(&1.run_id == r3 and &1.text == "Permission selected: allow_once")
             )
    end
  end

  test "switches seamlessly from ScriptedAdapter to real external-process AcpAdapter via ContextHandoff" do
    scripted_cfg = %{instance_id: "claude-sim", driver: :claude}

    acp_cfg = %{
      instance_id: "acp-real",
      driver: :acp,
      command: System.find_executable("node"),
      args: [@fake_acp_script]
    }

    {:ok, rt} =
      AdapterHarness.start(adapters: [{ScriptedAdapter, scripted_cfg}, {AcpAdapter, acp_cfg}])

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "claude-sim")

    {:ok, %{result: %{run_id: r1}}} =
      AdapterHarness.send_message(rt, thread_id, "Initial context fact")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending))
    end)

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"provider.switch",
        thread_id: thread_id,
        target_provider_instance_id: "acp-real",
        model_selection: ModelSelection.new("acp-real", "Default")
      })

    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, thread_id, "Pick up in ACP")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    reply = Enum.find(proj.messages, &(&1.role == :assistant and &1.run_id == r2))
    assert reply.text =~ "Initial context fact"
    assert reply.text =~ "Pick up in ACP"
  end

  describe "ACP session isolation for tracked tools and notifications (v0.1.17 adapter.ts)" do
    test "ID-only permission request with a different sessionId does NOT inherit active turn's tracked edit under auto_accept_edits",
         %{runtime: rt, instance_id: instance_id} do
      workspace =
        Path.join(System.tmp_dir!(), "t3_acp_session_iso_#{System.unique_integer([:positive])}")

      File.mkdir_p!(Path.join(workspace, "src"))
      on_exit(fn -> File.rm_rf!(workspace) end)

      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: instance_id,
          runtime_mode: :auto_accept_edits,
          worktree_path: workspace
        )

      # Fixture sends a tracked workspace-contained edit on the active sessionId,
      # then sends an ID-only session/request_permission with a DIFFERENT sessionId.
      # Under auto_accept_edits, the adapter MUST NOT inherit the tracked edit metadata
      # from the active session and MUST NOT auto-select allow_once — it must ask!
      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(
          rt,
          thread_id,
          "NEEDS_CROSS_SESSION_TRACKED_EDIT_PERMISSION:src/tracked.ex"
        )

      waiting =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == r1 and &1.status == :waiting)) and
            Enum.any?(p.runtime_requests, &(&1.status == :pending and &1.kind == :permission))
        end)

      req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))
      assert req != nil
      # Prompt must NOT inherit the active session's tracked tool title either.
      assert req.prompt == "Permission requested"

      {:ok, _} =
        Runtime.dispatch(rt, %{
          type: :"runtime-request.respond",
          thread_id: thread_id,
          request_id: req.id,
          decision: :decline
        })

      done =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert Enum.any?(
               done.messages,
               &(&1.run_id == r1 and &1.text == "Permission selected: reject_once")
             )
    end

    test "session/update notifications for another sessionId are ignored and never leak into active turn",
         %{runtime: rt, instance_id: instance_id} do
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(rt, thread_id, "CROSS_SESSION_UPDATE_NOISE")

      done =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      reply = Enum.find(done.messages, &(&1.role == :assistant and &1.run_id == r1))
      assert reply.text == "ACTIVE_ONLY"

      refute Enum.any?(done.turn_items, fn item ->
               item.run_id == r1 and item.title == "Foreign session tool"
             end)
    end
  end

  describe "ACP elicitation/create, session/fork, and sessionConfig over stdio JSON-RPC" do
    test "handles structured elicitation/create forms and types user answers", %{
      runtime: rt,
      instance_id: instance_id
    } do
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(rt, thread_id, "NEEDS_ELICITATION_FORM")

      waiting =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == r1 and &1.status == :waiting)) and
            Enum.any?(p.runtime_requests, &(&1.status == :pending and &1.kind == :user_input))
        end)

      req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))
      assert length(req.questions) == 3

      {:ok, _} =
        Runtime.dispatch(rt, %{
          type: :"runtime-request.respond",
          thread_id: thread_id,
          request_id: req.id,
          answers: %{"env" => "prod", "replicas" => "3", "dry_run" => "false"}
        })

      done =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      reply = Enum.find(done.messages, &(&1.role == :assistant and &1.run_id == r1))
      assert reply.text =~ "Elicitation accept:"
      assert reply.text =~ ~s("env":"prod")
      assert reply.text =~ ~s("replicas":3)
      assert reply.text =~ ~s("dry_run":false)
    end

    test "auto-allows MCP tool-approval elicitations under full_access, asks under approval_required, cancels cross-session, and declines unaskable forms",
         %{runtime: rt, instance_id: instance_id} do
      # 1. full_access auto-approves MCP tool call elicitation without emitting a RuntimeRequest
      {:ok, t_full} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: instance_id,
          runtime_mode: :full_access
        )

      {:ok, %{result: %{run_id: r_full}}} =
        AdapterHarness.send_message(rt, t_full, "NEEDS_MCP_APPROVAL_ELICITATION")

      p_full =
        AdapterHarness.wait_for_projection(rt, t_full, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r_full and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert p_full.runtime_requests == []

      assert Enum.any?(
               p_full.messages,
               &(&1.run_id == r_full and &1.text == "Elicitation accept: {}")
             )

      # 2. Cross-session elicitation is cancelled immediately without prompting the user
      {:ok, %{result: %{run_id: r_cross}}} =
        AdapterHarness.send_message(rt, t_full, "NEEDS_CROSS_SESSION_ELICITATION")

      p_cross =
        AdapterHarness.wait_for_projection(rt, t_full, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r_cross and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert p_cross.runtime_requests == []

      assert Enum.any?(
               p_cross.messages,
               &(&1.run_id == r_cross and &1.text == "Elicitation cancel: null")
             )

      # 3. Unaskable elicitation schema is declined immediately without prompting the user
      {:ok, %{result: %{run_id: r_bad}}} =
        AdapterHarness.send_message(rt, t_full, "NEEDS_UNASKABLE_ELICITATION")

      p_bad =
        AdapterHarness.wait_for_projection(rt, t_full, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r_bad and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert p_bad.runtime_requests == []

      assert Enum.any?(
               p_bad.messages,
               &(&1.run_id == r_bad and &1.text == "Elicitation decline: null")
             )

      # 4. approval_required asks the user on MCP tool approval elicitation
      {:ok, t_ask} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: instance_id,
          runtime_mode: :approval_required
        )

      {:ok, %{result: %{run_id: r_ask}}} =
        AdapterHarness.send_message(rt, t_ask, "NEEDS_MCP_APPROVAL_ELICITATION")

      waiting =
        AdapterHarness.wait_for_projection(rt, t_ask, fn p ->
          Enum.any?(p.runtime_requests, &(&1.status == :pending and &1.kind == :user_input))
        end)

      req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))

      {:ok, _} =
        Runtime.dispatch(rt, %{
          type: :"runtime-request.respond",
          thread_id: t_ask,
          request_id: req.id,
          answers: %{"approve" => true}
        })

      p_ask =
        AdapterHarness.wait_for_projection(rt, t_ask, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r_ask and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      assert Enum.any?(
               p_ask.messages,
               &(&1.run_id == r_ask and &1.text == ~s(Elicitation accept: {"approve":true}))
             )
    end

    test "supports session/new config descriptors, session/set_config_option, session/set_mode, and session/fork directly" do
      cfg = %{
        instance_id: "acp-direct-cfg",
        driver: :acp,
        command: System.find_executable("node"),
        args: [@fake_acp_script]
      }

      {:ok, session_pid, _ps} =
        AcpAdapter.open_session(cfg, %{
          provider_session_id: "ps_direct_1",
          event_sink_pid: self(),
          runtime_policy: T3Code.Contracts.RuntimePolicy.new(),
          cwd: File.cwd!(),
          supervisor: nil
        })

      on_exit(fn -> AcpAdapter.close_session(session_pid) end)

      {:ok, pt1} =
        AcpAdapter.ensure_thread(session_pid, %{
          app_thread_id: "thr_1",
          provider_thread_id: "pth_1",
          runtime_policy: T3Code.Contracts.RuntimePolicy.new(cwd: File.cwd!())
        })

      sid1 = pt1.native_thread_ref.native_id
      descriptors = AcpAdapter.session_option_descriptors(session_pid, sid1)

      assert Enum.map(descriptors, & &1.id) == [
               "reasoning_effort",
               "fast_mode",
               "_t3/session-mode"
             ]

      assert Enum.find(descriptors, &(&1.id == "reasoning_effort")).current_value == "medium"
      assert Enum.find(descriptors, &(&1.id == "_t3/session-mode")).current_value == "code"

      {:ok, _} = AcpAdapter.set_config_option(session_pid, sid1, "reasoning_effort", "high")
      {:ok, _} = AcpAdapter.set_config_option(session_pid, sid1, "_t3/session-mode", "architect")

      updated = AcpAdapter.session_option_descriptors(session_pid, sid1)
      assert Enum.find(updated, &(&1.id == "reasoning_effort")).current_value == "high"
      assert Enum.find(updated, &(&1.id == "_t3/session-mode")).current_value == "architect"

      {:ok, pt2} =
        AcpAdapter.fork_thread(session_pid, %{
          source_provider_thread: pt1,
          target_app_thread_id: "thr_2",
          target_provider_thread_id: "pth_2",
          from_provider_turn_id: nil
        })

      assert pt2.id == "pth_2"
      assert pt2.app_thread_id == "thr_2"
      assert is_binary(pt2.native_thread_ref.native_id)
      assert pt2.native_thread_ref.native_id != sid1
    end

    test "native ACP fork recovery preserves inherited source history across repeated detaches without leaking later source turns" do
      base = AcpAdapter.capabilities()
      caps = %{base | threads: %{base.threads | can_fork_thread: true}}

      config = %{
        instance_id: "acp-fork-recovery",
        command: System.find_executable("node"),
        args: [@fake_acp_script, "--lost-session"],
        capabilities: caps
      }

      {:ok, rt} =
        AdapterHarness.start(
          adapters: [{AcpAdapter, config}],
          capture_checkpoints: false
        )

      on_exit(fn -> Runtime.stop(rt) end)

      {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: config.instance_id)
      {:ok, %{result: %{run_id: r_fact}}} = AdapterHarness.send_message(rt, source, "Fact")

      AdapterHarness.wait_for_projection(rt, source, fn p ->
        Enum.any?(p.runs, &(&1.id == r_fact and &1.status == :completed))
      end)

      assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
               Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

      {:ok, %{result: %{run_id: r_child}}} = AdapterHarness.send_message(rt, fork, "Child")

      fork_after_child =
        AdapterHarness.wait_for_projection(rt, fork, fn p ->
          Enum.any?(p.runs, &(&1.id == r_child and &1.status == :completed))
        end)

      [fork_session] = fork_after_child.provider_sessions

      assert {:ok, _} =
               Runtime.dispatch(rt, %{
                 type: :"provider-session.detach",
                 thread_id: fork,
                 provider_session_id: fork_session.id
               })

      AdapterHarness.wait_for_projection(rt, fork, fn p ->
        match?([%{id: id, status: :closed}] when id == fork_session.id, p.provider_sessions)
      end)

      {:ok, %{result: %{run_id: r_source_only}}} =
        AdapterHarness.send_message(rt, source, "Source only")

      AdapterHarness.wait_for_projection(rt, source, fn p ->
        Enum.any?(p.runs, &(&1.id == r_source_only and &1.status == :completed))
      end)

      # First recovery after detach: native session is lost, so recovery handoff includes Fact + Child.
      {:ok, %{result: %{run_id: r_return}}} = AdapterHarness.send_message(rt, fork, "Return")

      after_return =
        AdapterHarness.wait_for_projection(rt, fork, fn p ->
          Enum.any?(p.runs, &(&1.id == r_return and &1.status == :completed))
        end)

      assert [msg1] =
               Enum.filter(
                 after_return.messages,
                 &(&1.run_id == r_return and &1.role == :assistant)
               )

      assert msg1.text =~ "[user] Fact"
      assert msg1.text =~ "[assistant] ACP(Fact)"
      assert msg1.text =~ "[user] Child"
      assert msg1.text =~ "[assistant] ACP(Child)"
      assert msg1.text =~ "User request:\nReturn"
      refute msg1.text =~ "Source only"

      # Second detach + recovery: forked_from was preserved on the replacement provider thread.
      active_session = Enum.find(after_return.provider_sessions, &(&1.status != :closed))

      assert {:ok, _} =
               Runtime.dispatch(rt, %{
                 type: :"provider-session.detach",
                 thread_id: fork,
                 provider_session_id: active_session.id
               })

      AdapterHarness.wait_for_projection(rt, fork, fn p ->
        Enum.any?(p.provider_sessions, &(&1.id == active_session.id and &1.status == :closed))
      end)

      {:ok, %{result: %{run_id: r_return2}}} = AdapterHarness.send_message(rt, fork, "Return 2")

      after_return2 =
        AdapterHarness.wait_for_projection(rt, fork, fn p ->
          Enum.any?(p.runs, &(&1.id == r_return2 and &1.status == :completed))
        end)

      assert [msg2] =
               Enum.filter(
                 after_return2.messages,
                 &(&1.run_id == r_return2 and &1.role == :assistant)
               )

      assert msg2.text =~ "[user] Return"
      assert msg2.text =~ "User request:\nReturn 2"
      refute msg2.text =~ "Source only"

      %{context_handoff_id: second_handoff_id} =
        Enum.find(after_return2.runs, &(&1.id == r_return2))

      second_handoff = Enum.find(after_return2.context_handoffs, &(&1.id == second_handoff_id))

      assert Enum.map(second_handoff.messages, &{&1.role, &1.text})
             |> Enum.take(5) == [
               {:user, "Fact"},
               {:assistant, "ACP(Fact)"},
               {:user, "Child"},
               {:assistant, "ACP(Child)"},
               {:user, "Return"}
             ]

      assert length(second_handoff.messages) == 6
    end

    test "native ACP fork falls back to portable handoff when session/fork reports resource not found" do
      base = AcpAdapter.capabilities()
      caps = %{base | threads: %{base.threads | can_fork_thread: true}}

      config = %{
        instance_id: "acp-fork-fallback",
        command: System.find_executable("node"),
        args: [@fake_acp_script, "--lost-fork", "--lost-session"],
        capabilities: caps
      }

      {:ok, rt} =
        AdapterHarness.start(
          adapters: [{AcpAdapter, config}],
          capture_checkpoints: false
        )

      on_exit(fn -> Runtime.stop(rt) end)

      {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: config.instance_id)
      {:ok, %{result: %{run_id: r_fact}}} = AdapterHarness.send_message(rt, source, "Fact")

      AdapterHarness.wait_for_projection(rt, source, fn p ->
        Enum.any?(p.runs, &(&1.id == r_fact and &1.status == :completed))
      end)

      assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
               Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

      {:ok, %{result: %{run_id: r_source_only}}} =
        AdapterHarness.send_message(rt, source, "Source only")

      AdapterHarness.wait_for_projection(rt, source, fn p ->
        Enum.any?(p.runs, &(&1.id == r_source_only and &1.status == :completed))
      end)

      {:ok, %{result: %{run_id: r_child}}} = AdapterHarness.send_message(rt, fork, "Child")

      after_child =
        AdapterHarness.wait_for_projection(rt, fork, fn p ->
          Enum.any?(p.runs, &(&1.id == r_child and &1.status == :completed))
        end)

      assert [%{resolution: :handoff, status: :completed}] = after_child.context_transfers

      assert [msg] =
               Enum.filter(
                 after_child.messages,
                 &(&1.run_id == r_child and &1.role == :assistant)
               )

      assert msg.text =~ "[user] Fact"
      assert msg.text =~ "[assistant] ACP(Fact)"
      assert msg.text =~ "User request:\nChild"
      refute msg.text =~ "Source only"

      # Detaching and returning recovers both the fallback handoff and Child without duplicating Fact.
      [fork_session] = after_child.provider_sessions

      assert {:ok, _} =
               Runtime.dispatch(rt, %{
                 type: :"provider-session.detach",
                 thread_id: fork,
                 provider_session_id: fork_session.id
               })

      AdapterHarness.wait_for_projection(rt, fork, fn p ->
        Enum.any?(p.provider_sessions, &(&1.id == fork_session.id and &1.status == :closed))
      end)

      {:ok, %{result: %{run_id: r_return}}} = AdapterHarness.send_message(rt, fork, "Return")

      after_return =
        AdapterHarness.wait_for_projection(rt, fork, fn p ->
          Enum.any?(p.runs, &(&1.id == r_return and &1.status == :completed))
        end)

      %{context_handoff_id: recovery_id} = Enum.find(after_return.runs, &(&1.id == r_return))
      recovery = Enum.find(after_return.context_handoffs, &(&1.id == recovery_id))

      assert Enum.map(recovery.messages, &{&1.role, &1.text})
             |> Enum.take(3) == [
               {:user, "Fact"},
               {:assistant, "ACP(Fact)"},
               {:user, "Child"}
             ]

      assert length(recovery.messages) == 4
      refute recovery.summary =~ "Source only"
    end
  end
end
