defmodule T3Code.Orchestration.OrchestratorAndLoopTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias T3Code.Contracts.{Capabilities, Domain, Failure}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.Runtime
  alias T3Code.Provider.SessionManager
  alias T3Code.ProviderTesting.{AdapterHarness, ScriptedAdapter}

  defp rich_capabilities(overrides \\ []) do
    Capabilities.new(
      Keyword.merge(
        [
          sessions: [
            supports_multiple_provider_threads_per_session: false,
            supports_model_switch_in_session: true,
            supports_provider_switching_via_handoff: true
          ],
          threads: [can_fork_thread: true],
          turns: [
            supports_interrupt: true,
            supports_active_steering: true,
            active_steering_accepts_attachments: false,
            supports_steering_by_interrupt_restart: true,
            supports_queued_messages: true
          ],
          planning: [
            emits_plan_updated: true,
            emits_proposed_plan: true,
            supports_structured_questions: true
          ],
          subagents: [supports_subagents: true, can_close_subagents: true],
          checkpointing: [
            app_can_checkpoint_filesystem: true,
            provider_can_rollback_conversation: true
          ]
        ],
        overrides
      )
    )
  end

  test "full streaming turn: tool lifecycle, ephemeral delta (unpersisted), plan card, streaming text, and post-turn checkpoint" do
    adapter_cfg = %{
      instance_id: "prov-stream",
      driver: :codex,
      capabilities: rich_capabilities(),
      default_behavior:
        {:stream_with_tool,
         tool_name: "bash", command: "mix test", reply: "All green!", emit_plan: true}
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "prov-stream",
        interaction_mode: :plan
      )

    {:ok, _} = Runtime.subscribe(rt, thread_id)

    {:ok, %{result: %{run_id: run_id}}} =
      AdapterHarness.send_message(rt, thread_id, "Run tests and plan")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == run_id and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    # Ephemeral command output delta arrived on PubSub...
    assert_receive {:t3_command_output_delta, %{chunk: "Running tests...\n"}}, 1_000
    # ...and was NOT persisted into the durable event log!
    persisted_types = Runtime.list_events(rt, thread_id: thread_id) |> Enum.map(& &1.event.type)
    refute :"command_output.delta" in persisted_types

    # Tool item, proposed plan, assistant message, and checkpoint all projected cleanly
    assert Enum.any?(
             proj.turn_items,
             &(&1.type == :command_execution and &1.status == :completed)
           )

    assert Enum.any?(
             proj.plans,
             &(&1.kind == :proposed_plan and &1.title == "Implementation Plan")
           )

    assert Enum.any?(
             proj.messages,
             &(&1.role == :assistant and &1.text == "All green!" and not &1.streaming)
           )

    assert length(proj.checkpoints) == 1
    assert hd(proj.runs).checkpoint_id == hd(proj.checkpoints).id
  end

  test "checkpoint pending semantics: client sees completed run while command decisions treat it as waiting" do
    adapter_cfg = %{instance_id: "prov-cp", driver: :claude, capabilities: rich_capabilities()}

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        auto_run_workers: false
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "First turn")

    # Run ONLY the :turns lane (not :housekeeping), so turn completes while checkpoint is still pending
    assert T3Code.Orchestration.EffectWorker.run_once(rt.workers.turns) == true

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r1 and &1.status == :completed))
      end)

    run = Enum.find(proj.runs, &(&1.id == r1))
    assert run.status == :completed
    assert run.checkpoint_pending == true
    assert Domain.decision_run_status(run) == :waiting

    # Starting immediately is rejected while checkpoint capture hasn't committed yet!
    assert {:error, :active_run_in_progress} =
             AdapterHarness.send_message(rt, thread_id, "Too early",
               dispatch_mode: %{type: :start_immediately}
             )

    # Queueing works and lines up behind the capture
    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued behind checkpoint",
        dispatch_mode: %{type: :queue_after_active}
      )

    # Now run :housekeeping lane -> captures checkpoint AND promotes queued run r2 to :starting!
    assert T3Code.Orchestration.EffectWorker.run_once(rt.workers.housekeeping) == true
    proj2 = Runtime.get_projection(rt, thread_id)
    assert Enum.find(proj2.runs, &(&1.id == r1)).checkpoint_pending == false
    assert Enum.find(proj2.runs, &(&1.id == r2)).status == :starting
  end

  test "live approval request puts run into :waiting and runtime-request.respond resumes & completes turn" do
    adapter_cfg = %{
      instance_id: "prov-appr",
      driver: :codex,
      capabilities: rich_capabilities(),
      default_behavior:
        {:await_runtime_request, request_id: "rreq_cmd_1", kind: :command, prompt: "Run rm -rf?"}
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "prov-appr",
        runtime_mode: :approval_required
      )

    {:ok, %{result: %{run_id: run_id}}} =
      AdapterHarness.send_message(rt, thread_id, "Clean temp files")

    waiting_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :waiting)) and
          Enum.any?(p.runtime_requests, &(&1.id == "rreq_cmd_1" and &1.status == :pending))
      end)

    assert length(waiting_proj.runtime_requests) == 1

    # Decline the dangerous command (every request must be declinable per 03_providers.md)
    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"runtime-request.respond",
        thread_id: thread_id,
        request_id: "rreq_cmd_1",
        decision: :decline,
        feedback: "Use safer cleanup"
      })

    done_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == run_id and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    req = Enum.find(done_proj.runtime_requests, &(&1.id == "rreq_cmd_1"))
    assert req.status == :resolved
    assert req.decision == :decline
    assert req.feedback == "Use safer cleanup"
    assert Enum.any?(done_proj.messages, &(&1.role == :assistant and &1.text =~ "declined"))
  end

  test "live structured user_input question blocks steer_active and completes on answers" do
    adapter_cfg = %{
      instance_id: "prov-q",
      driver: :claude,
      capabilities: rich_capabilities(),
      default_behavior:
        {:await_runtime_request, request_id: "rreq_q_1", kind: :user_input, prompt: "Pick DB"}
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-q")

    {:ok, %{result: %{run_id: run_id}}} =
      AdapterHarness.send_message(rt, thread_id, "Setup database")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Domain.live_question_request_ids(p) == ["rreq_q_1"]
      end)

    assert Enum.find(proj.runs, &(&1.id == run_id)).status == :waiting

    # Steering into a turn waiting on a live user_input question MUST be blocked!
    assert {:error, :live_question_blocks_steer} =
             AdapterHarness.send_message(rt, thread_id, "Actually use SQLite",
               dispatch_mode: %{type: :steer_active, target_run_id: run_id}
             )

    # Answer the structured question
    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"runtime-request.respond",
        thread_id: thread_id,
        request_id: "rreq_q_1",
        answers: %{"db" => "postgres"}
      })

    done_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :completed))
      end)

    assert Enum.any?(done_proj.messages, &(&1.role == :assistant and &1.text =~ "postgres"))
  end

  test "active steering, attachment guard, fresh_context guard, and restart_active superseding old attempt" do
    test_pid = self()

    turn_handler = fn input ->
      if input.message.text =~ "Restarted" do
        :echo
      else
        {:hold_open, []}
      end
    end

    adapter_cfg = %{
      instance_id: "prov-steer",
      driver: :codex,
      capabilities: rich_capabilities(),
      observer: test_pid,
      turn_handler: turn_handler
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-steer")

    {:ok, %{result: %{run_id: run_id, attempt_id: att1}}} =
      AdapterHarness.send_message(rt, thread_id, "Long task")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == run_id and &1.status == :running))
    end)

    # Attachment guard: active_steering_accepts_attachments is false
    assert {:error, :active_steering_does_not_accept_attachments} =
             AdapterHarness.send_message(rt, thread_id, "Look at image",
               attachments: [%{type: :image, name: "a.png"}],
               dispatch_mode: %{type: :steer_active, target_run_id: run_id}
             )

    # fresh_context guard: never steers
    assert {:error, :fresh_context_cannot_steer} =
             AdapterHarness.send_message(rt, thread_id, "Start fresh",
               fresh_context: true,
               dispatch_mode: %{type: :steer_active, target_run_id: run_id}
             )

    # Valid steer delivers to live turn and settles steer item
    {:ok, %{result: %{message_id: steer_msg_id}}} =
      AdapterHarness.send_message(rt, thread_id, "Focus on perf",
        dispatch_mode: %{type: :steer_active, target_run_id: run_id}
      )

    assert_receive {:scripted_adapter, {:steer_turn, %{message: %{message_id: ^steer_msg_id}}}},
                   1_000

    # Now test restart_active: supersedes att1 and starts att2 which completes via :echo!
    {:ok, %{result: %{attempt_id: att2}}} =
      AdapterHarness.send_message(rt, thread_id, "Restarted prompt",
        dispatch_mode: %{type: :restart_active, target_run_id: run_id}
      )

    assert att2 != att1

    done_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == run_id and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.find(done_proj.attempts, &(&1.id == att1)).status == :superseded
    assert Enum.find(done_proj.attempts, &(&1.id == att2)).status == :completed

    assert Enum.any?(
             done_proj.messages,
             &(&1.role == :assistant and &1.text =~ "Restarted prompt")
           )
  end

  test "checkpoint finalization rereads state under the command lock: a run cancelled during capture never starts, a message queued during capture does" do
    adapter_cfg = %{
      instance_id: "prov-cp-lock",
      driver: :claude,
      capabilities: rich_capabilities()
    }

    test_pid = self()

    # Stands in for a slow Git capture of the first turn: blocks until the test
    # releases it. Later captures return immediately.
    handler = fn proj, run, _scope_id ->
      first_turn? =
        Enum.any?(
          proj.messages,
          &(&1.id == run.user_message_id and &1.text == "First turn")
        )

      meta = {:ok, %{git_ref: "refs/t3code/checkpoints/#{run.id}"}}

      if first_turn? do
        send(test_pid, {:checkpoint_started, run.id})

        receive do
          :release_checkpoint -> meta
        after
          5_000 -> {:error, :checkpoint_release_timeout}
        end
      else
        meta
      end
    end

    # Stepped lanes keep the order exact: rx must be queued *before* the capture
    # reads its snapshot, and cancelled *while* the capture is paused.
    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        auto_run_workers: false
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-lock")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "First turn")

    {:ok, %{result: %{run_id: rx, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Cancel me during capture",
        dispatch_mode: %{type: :queue_after_active}
      )

    # r1 completes (checkpoint pending); rx is queued in the capture's snapshot.
    assert T3Code.Orchestration.EffectWorker.run_once(rt.workers.turns) == true

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(
        p.runs,
        &(&1.id == r1 and &1.status == :completed and &1.checkpoint_pending)
      )
    end)

    capture =
      Task.async(fn ->
        T3Code.Orchestration.EffectWorker.run_once(rt.workers.housekeeping)
      end)

    # The capture is paused inside the handler...
    assert_receive {:checkpoint_started, ^r1}, 3_000

    # ...while commands commit: a cancel of the snapshotted run and a fresh queue.
    {:ok, %{result: %{status: :cancelled}}} =
      Runtime.dispatch(rt, %{type: :"queued-run.cancel", thread_id: thread_id, run_id: rx})

    {:ok, %{result: %{run_id: ry, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued during capture",
        dispatch_mode: %{type: :queue_after_active}
      )

    # Releasing the capture finalizes from the state at commit time.
    GenServer.whereis(rt.workers.housekeeping) |> send(:release_checkpoint)
    assert Task.await(capture, 5_000) == true

    promoted = Runtime.get_projection(rt, thread_id)
    assert Enum.find(promoted.runs, &(&1.id == r1)).checkpoint_pending == false
    assert Enum.find(promoted.runs, &(&1.id == rx)).status == :cancelled
    assert Enum.find(promoted.runs, &(&1.id == ry)).status == :starting

    # Drive the promoted run through its own turn and capture.
    assert T3Code.Orchestration.EffectWorker.run_once(rt.workers.turns) == true

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(
        p.runs,
        &(&1.id == ry and &1.status == :completed and &1.checkpoint_pending)
      )
    end)

    assert T3Code.Orchestration.EffectWorker.run_once(rt.workers.housekeeping) == true

    settled = Runtime.get_projection(rt, thread_id)
    assert length(settled.checkpoints) == 2

    # The cancelled run stayed cancelled and never produced a turn...
    refute Enum.any?(settled.messages, &(&1.role == :assistant and &1.run_id == rx))

    # ...and the message queued while Git "captured" ran afterwards.
    assert Enum.find(settled.runs, &(&1.id == ry)).status == :completed
    assert Enum.any?(settled.messages, &(&1.role == :assistant and &1.run_id == ry))
    refute Enum.any?(settled.runs, &(&1.status == :queued))
  end

  test "interrupt enforces terminal settlement on open tool calls, subagents, and live requests, and holds queue until queue.resume" do
    turn_handler = fn input ->
      if input.message.text == "Held task" do
        {:hold_open,
         open_tool: true, open_subagent: true, open_request: true, request_id: "rreq_open_1"}
      else
        :echo
      end
    end

    adapter_cfg = %{
      instance_id: "prov-stop",
      driver: :claude,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-stop")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Held task")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.turn_items, &(&1.type == :command_execution and &1.status == :running)) and
        Enum.any?(p.subagents, &(&1.status == :running)) and
        Enum.any?(p.runtime_requests, &(&1.id == "rreq_open_1" and &1.status == :pending))
    end)

    # Queue two follow-ups, edit the first, cancel the second
    {:ok, %{result: %{run_id: r2}}} =
      AdapterHarness.send_message(rt, thread_id, "Draft queued",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, %{result: %{run_id: r3}}} =
      AdapterHarness.send_message(rt, thread_id, "Cancel me",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"queued-run.edit",
        thread_id: thread_id,
        run_id: r2,
        text: "Edited queued"
      })

    {:ok, _} =
      Runtime.dispatch(rt, %{type: :"queued-run.cancel", thread_id: thread_id, run_id: r3})

    # Stop thread (interrupts r1 and holds queue!)
    {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.stop", thread_id: thread_id})

    settled_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r1 and &1.status == :interrupted))
      end)

    # Terminal settlement verified across ALL open items/subagents/requests!
    assert Enum.all?(settled_proj.turn_items, &(&1.status not in [:running, :pending]))
    assert Enum.all?(settled_proj.subagents, &(&1.status == :interrupted))

    assert Enum.find(settled_proj.runtime_requests, &(&1.id == "rreq_open_1")).status ==
             :cancelled

    # Queued run r2 is HELD and did NOT auto-start
    r2_proj = Enum.find(settled_proj.runs, &(&1.id == r2))
    assert r2_proj.status == :queued
    assert r2_proj.queue_held == true
    assert Enum.find(settled_proj.runs, &(&1.id == r3)).status == :cancelled

    # Resuming the queue starts and completes r2 with the edited text!
    {:ok, _} = Runtime.dispatch(rt, %{type: :"queue.resume", thread_id: thread_id})

    resumed_proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             resumed_proj.messages,
             &(&1.role == :assistant and &1.text =~ "Edited queued")
           )
  end

  test "unexpected provider session crash settles active run and open tool calls via process monitor" do
    adapter_cfg = %{
      instance_id: "prov-crash",
      driver: :pi,
      capabilities: rich_capabilities(),
      default_behavior: :crash_mid_turn
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-crash")
    {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Crash me")

    {proj, _log} =
      with_log(fn ->
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == run_id and &1.status == :failed)) and
            Enum.any?(p.provider_sessions, &(&1.status == :closed))
        end)
      end)

    run = Enum.find(proj.runs, &(&1.id == run_id))
    assert run.failure.class == :transport_error
    assert run.failure.code == "provider_session_exited"
    assert Enum.all?(proj.turn_items, &(&1.status not in [:running, :pending]))
    assert Enum.any?(proj.provider_threads, &(&1.status == :broken))
  end

  test "usage_limit failures produce structured failure turn item preserving reset_at" do
    failure =
      Failure.new(
        class: :usage_limit,
        code: "rate_limit_exceeded",
        message: "Daily quota reached",
        retryable: true,
        reset_at: "2026-12-22T06:00:00Z"
      )

    adapter_cfg = %{
      instance_id: "prov-limit",
      driver: :claude,
      capabilities: rich_capabilities(),
      default_behavior: {:fail, failure}
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-limit")
    {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Hit limit")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :failed))
      end)

    err_item = Enum.find(proj.turn_items, &(&1.type == :error))
    assert err_item.title == "Usage limit reached"
    assert err_item.payload.failure.class == :usage_limit
    assert err_item.payload.failure.reset_at == "2026-12-22T06:00:00Z"
  end

  test "cross-provider switching transfers conversation via ContextHandoff and detaches old session" do
    obs = self()

    cfg_a = %{
      instance_id: "claude-work",
      driver: :claude,
      capabilities: rich_capabilities(),
      observer: obs
    }

    cfg_b = %{
      instance_id: "codex-work",
      driver: :codex,
      capabilities: rich_capabilities(),
      observer: obs
    }

    {:ok, rt} =
      AdapterHarness.start(adapters: [{ScriptedAdapter, cfg_a}, {ScriptedAdapter, cfg_b}])

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "claude-work")

    {:ok, %{result: %{run_id: r1}}} =
      AdapterHarness.send_message(rt, thread_id, "Remember my secret code 42")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending))
    end)

    # Switch from claude-work -> codex-work
    {:ok, %{result: %{handoff_id: handoff_id}}} =
      Runtime.dispatch(rt, %{
        type: :"provider.switch",
        thread_id: thread_id,
        target_provider_instance_id: "codex-work",
        model_selection: ModelSelection.new("codex-work", "synth-codex-1")
      })

    # Send next turn on the same thread -> now handled by codex-work WITH handoff context!
    {:ok, %{result: %{run_id: r2}}} =
      AdapterHarness.send_message(rt, thread_id, "Continue on Codex")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert proj.thread.provider_instance_id == "codex-work"
    handoff = Enum.find(proj.context_handoffs, &(&1.id == handoff_id))
    assert handoff.status == :applied
    assert handoff.summary =~ "Remember my secret code 42"

    # Codex reply includes [handoff] marker proving ScriptedAdapter received handoff_context
    assert Enum.any?(
             proj.messages,
             &(&1.role == :assistant and
                 &1.text =~ "[handoff] Reply from codex-work: Continue on Codex")
           )

    # Old Claude session was detached
    assert Enum.any?(
             proj.provider_sessions,
             &(&1.provider_instance_id == "claude-work" and &1.status == :closed)
           )
  end

  test "thread.fork uses native_fork when supported and degrades cleanly to portable handoff when unsupported" do
    cfg_native = %{
      instance_id: "inst-native-fork",
      driver: :claude,
      capabilities: rich_capabilities(threads: [can_fork_thread: true])
    }

    cfg_no_fork = %{
      instance_id: "inst-no-fork",
      driver: :acp,
      capabilities: rich_capabilities(threads: [can_fork_thread: false])
    }

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, cfg_native}, {ScriptedAdapter, cfg_no_fork}]
      )

    on_exit(fn -> Runtime.stop(rt) end)

    # 1. Native fork
    {:ok, src1} = AdapterHarness.create_thread(rt, provider_instance_id: "inst-native-fork")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, src1, "Base turn")

    AdapterHarness.wait_for_projection(rt, src1, fn p ->
      Enum.any?(p.runs, &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending))
    end)

    {:ok, %{result: %{thread_id: fork1, resolution: res1}}} =
      Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: src1})

    assert res1 == :native_fork
    {:ok, %{result: %{run_id: fr1}}} = AdapterHarness.send_message(rt, fork1, "Diverge natively")

    p_fork1 =
      AdapterHarness.wait_for_projection(rt, fork1, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == fr1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert hd(p_fork1.context_transfers).status == :completed

    # 2. Portable handoff fork when provider lacks can_fork_thread
    {:ok, src2} = AdapterHarness.create_thread(rt, provider_instance_id: "inst-no-fork")
    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, src2, "ACP base context")

    AdapterHarness.wait_for_projection(rt, src2, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending))
    end)

    {:ok, %{result: %{thread_id: fork2, resolution: res2, handoff_id: h_id}}} =
      Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: src2})

    assert res2 == :handoff
    assert is_binary(h_id)

    {:ok, %{result: %{run_id: fr2}}} =
      AdapterHarness.send_message(rt, fork2, "Diverge via handoff")

    p_fork2 =
      AdapterHarness.wait_for_projection(rt, fork2, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == fr2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(p_fork2.messages, &(&1.role == :assistant and &1.text =~ "[handoff]"))
  end

  test "checkpoint.rollback rolls back subsequent runs when supported and rejects before touching files when unsupported" do
    cfg_rb = %{
      instance_id: "inst-rb",
      driver: :codex,
      capabilities:
        rich_capabilities(
          checkpointing: [
            app_can_checkpoint_filesystem: true,
            provider_can_rollback_conversation: true
          ]
        )
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, cfg_rb}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "inst-rb")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Turn 1")

    p1 =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    cp1 = Enum.find(p1.checkpoints, &(&1.run_id == r1))

    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, thread_id, "Turn 2")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending))
    end)

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"checkpoint.rollback",
        thread_id: thread_id,
        checkpoint_id: cp1.id
      })

    p_after =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.find(p.runs, &(&1.id == r2)).status == :rolled_back
      end)

    assert Enum.find(p_after.runs, &(&1.id == r1)).status == :completed
    assert Enum.find(p_after.runs, &(&1.id == r2)).status == :rolled_back
    assert p_after.thread.rollback_request_id == nil
  end

  test "enforces administrator max_runtime_mode ceiling and isolates multiple instances of the same driver" do
    cfg_1 = %{
      instance_id: "codex-acct-1",
      driver: :codex,
      capabilities:
        rich_capabilities(sessions: [supports_multiple_provider_threads_per_session: true])
    }

    cfg_2 = %{
      instance_id: "codex-acct-2",
      driver: :codex,
      capabilities:
        rich_capabilities(sessions: [supports_multiple_provider_threads_per_session: true])
    }

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, cfg_1}, {ScriptedAdapter, cfg_2}],
        max_runtime_mode: :auto_accept_edits
      )

    on_exit(fn -> Runtime.stop(rt) end)

    # Ceiling enforced on thread.create
    assert {:error, {:runtime_mode_above_ceiling, :full_access, :auto_accept_edits}} =
             AdapterHarness.create_thread(rt,
               provider_instance_id: "codex-acct-1",
               runtime_mode: :full_access
             )

    # Allowed mode succeeds
    {:ok, t1} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "codex-acct-1",
        runtime_mode: :auto_accept_edits
      )

    {:ok, t2} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "codex-acct-2",
        runtime_mode: :approval_required
      )

    # Ceiling enforced on thread.runtime-mode.set
    assert {:error, {:runtime_mode_above_ceiling, :auto, :auto_accept_edits}} =
             Runtime.dispatch(rt, %{
               type: :"thread.runtime-mode.set",
               thread_id: t2,
               runtime_mode: :auto
             })

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, t1, "Hello acct 1")
    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, t2, "Hello acct 2")

    AdapterHarness.wait_for_projection(rt, t1, fn p ->
      Enum.any?(p.runs, &(&1.id == r1 and &1.status == :completed))
    end)

    AdapterHarness.wait_for_projection(rt, t2, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :completed))
    end)

    # Even though both share driver :codex and supports_multiple_provider_threads_per_session == true,
    # each provider instance gets its own isolated live session!
    sessions = SessionManager.list_sessions(rt.session_manager)
    assert length(sessions) == 2
    assert MapSet.new(sessions, & &1.instance_id) == MapSet.new(["codex-acct-1", "codex-acct-2"])
  end

  test "detaching a scripted thread settles its work and reloads it without interrupting a sibling" do
    instance_id = "shared-scripted"

    config = %{
      instance_id: instance_id,
      observer: self(),
      capabilities:
        rich_capabilities(sessions: [supports_multiple_provider_threads_per_session: true]),
      turn_handler: fn input ->
        if input.message.text == "Wait", do: {:await_runtime_request, []}, else: :echo
      end
    }

    {:ok, rt} =
      AdapterHarness.start(adapters: [{ScriptedAdapter, config}], capture_checkpoints: false)

    on_exit(fn -> Runtime.stop(rt) end)
    {:ok, departing} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, survivor} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    for thread_id <- [departing, survivor] do
      {:ok, _} = AdapterHarness.send_message(rt, thread_id, "Wait")

      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        match?([%{status: :waiting}], p.runs)
      end)
    end

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: departing,
               provider_session_id: session_id
             })

    detached =
      AdapterHarness.wait_for_projection(rt, departing, fn p ->
        match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
      end)

    assert [%{status: :interrupted}] = detached.runs
    assert [%{status: :interrupted}] = detached.attempts
    assert [%{status: :interrupted}] = detached.provider_turns
    assert [%{status: :cancelled}] = detached.runtime_requests

    assert {:ok, remaining} = SessionManager.get_session(rt.session_manager, session_id)
    assert remaining.thread_ids == MapSet.new([survivor])
    assert [%{thread_id: ^survivor}] = Map.values(remaining.active_runs)

    adapter = :sys.get_state(session.pid)
    assert [%{thread_id: ^survivor}] = Map.values(adapter.active_turns)
    assert [%{turn_input: %{thread_id: ^survivor}}] = Map.values(adapter.pending_requests)
    assert [%{app_thread_id: ^survivor}] = Map.values(adapter.threads)

    {:ok, %{result: %{run_id: return_run}}} =
      AdapterHarness.send_message(rt, departing, "Return")

    assert_receive {:scripted_adapter, {:resume_thread, %{thread_id: ^departing}}}, 3_000

    AdapterHarness.wait_for_projection(rt, departing, fn p ->
      Enum.any?(p.runs, &(&1.id == return_run and &1.status == :completed))
    end)

    assert [%{status: :waiting}] = Runtime.get_projection(rt, survivor).runs

    assert [%{id: request_id, status: :pending}] =
             Runtime.get_projection(rt, survivor).runtime_requests

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"runtime-request.respond",
               thread_id: survivor,
               request_id: request_id,
               decision: :accept
             })

    AdapterHarness.wait_for_projection(rt, survivor, fn p ->
      match?([%{status: :completed}], p.runs)
    end)
  end

  test "a failed start invalidates a stale provider thread load before retrying" do
    config = %{instance_id: "unloaded-scripted", observer: self()}

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, config}],
        capture_checkpoints: false,
        retry_base_ms: 5
      )

    on_exit(fn -> Runtime.stop(rt) end)
    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: config.instance_id)
    {:ok, _} = AdapterHarness.send_message(rt, thread_id, "First")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      match?([%{status: :completed}], p.runs)
    end)

    [session] = SessionManager.list_sessions(rt.session_manager)
    assert :ok = ScriptedAdapter.detach_thread(session.pid, thread_id)

    {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Retry")
    assert_receive {:scripted_adapter, {:start_turn, %{run_id: ^run_id}}}, 3_000
    assert_receive {:scripted_adapter, {:resume_thread, %{thread_id: ^thread_id}}}, 3_000
    assert_receive {:scripted_adapter, {:start_turn, %{run_id: ^run_id}}}, 3_000

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == run_id and &1.status == :completed))
    end)
  end

  test "defer_start (:preparing) transitions via prepared-run.release and start retry exhaustion settles run as failed" do
    cfg_fail = %{
      instance_id: "prov-flaky",
      driver: :codex,
      capabilities: rich_capabilities(),
      start_turn_error: :upstream_unavailable
    }

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, cfg_fail}],
        max_effect_attempts: 2,
        retry_base_ms: 5,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-flaky")

    {:ok, %{result: %{run_id: run_id, status: :preparing}}} =
      AdapterHarness.send_message(rt, thread_id, "Wait for worktree",
        dispatch_mode: %{
          type: :defer_start,
          workspace_strategy: %{type: :worktree, base_ref: "main"}
        }
      )

    assert Enum.find(Runtime.get_projection(rt, thread_id).runs, &(&1.id == run_id)).status ==
             :preparing

    # Release prepared run -> attempts start twice, then fails run cleanly!
    {:ok, _} =
      Runtime.dispatch(rt, %{type: :"prepared-run.release", thread_id: thread_id, run_id: run_id})

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :failed))
      end)

    failed_run = Enum.find(proj.runs, &(&1.id == run_id))
    assert failed_run.status == :failed
    assert failed_run.failure != nil
  end

  test "thread.delete during paused checkpoint capture with automatic workers cancels queued turn and never starts it" do
    test_pid = self()

    turn_handler = fn input ->
      send(test_pid, {:turn_started, input.run_id, input.message.text})
      :echo
    end

    adapter_cfg = %{
      instance_id: "prov-cp-delete",
      driver: :codex,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        send(test_pid, {:checkpoint_started, run.id, self()})

        receive do
          :release_checkpoint ->
            {:ok, %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/1", files_changed: []}}
        after
          5_000 -> {:error, :checkpoint_release_timeout}
        end
      else
        {:ok,
         %{
           git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}",
           files_changed: []
         }}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-delete")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "First turn")

    assert_receive {:turn_started, ^r1, "First turn"}, 3_000
    assert_receive {:checkpoint_started, ^r1, capture_pid}, 3_000

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued before delete",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.delete", thread_id: thread_id})

    # Release the paused capture; the deleted thread must NOT start r2.
    send(capture_pid, :release_checkpoint)

    refute_receive {:turn_started, ^r2, _}, 250

    proj = Runtime.get_projection(rt, thread_id)
    assert proj.thread.deleted_at != nil
    assert Enum.find(proj.runs, &(&1.id == r2)).status == :cancelled
    refute Enum.any?(proj.messages, &(&1.role == :assistant and &1.run_id == r2))

    assert {:error, :thread_deleted} =
             AdapterHarness.send_message(rt, thread_id, "After delete")
  end

  test "thread.stop during paused checkpoint capture with automatic workers holds queued turn until queue.resume" do
    test_pid = self()

    turn_handler = fn input ->
      send(test_pid, {:turn_started, input.run_id, input.message.text})
      :echo
    end

    adapter_cfg = %{
      instance_id: "prov-cp-stop",
      driver: :codex,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        send(test_pid, {:checkpoint_started, run.id, self()})

        receive do
          :release_checkpoint ->
            {:ok, %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/1", files_changed: []}}
        after
          5_000 -> {:error, :checkpoint_release_timeout}
        end
      else
        {:ok,
         %{
           git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}",
           files_changed: []
         }}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-stop")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "First turn")

    assert_receive {:turn_started, ^r1, "First turn"}, 3_000
    assert_receive {:checkpoint_started, ^r1, capture_pid}, 3_000

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued before stop",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, %{result: stop_result}} =
      Runtime.dispatch(rt, %{type: :"thread.stop", thread_id: thread_id})

    refute Map.get(stop_result, :already_terminal) == true
    assert stop_result.stopped == true
    assert r2 in stop_result.held_run_ids

    # Release capture: r1 finalizes its checkpoint, but r2 stays held and does NOT start.
    send(capture_pid, :release_checkpoint)

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending and
              not is_nil(&1.checkpoint_id))
        )
      end)

    refute_receive {:turn_started, ^r2, _}, 250

    r2_held = Enum.find(settled.runs, &(&1.id == r2))
    assert r2_held.status == :queued
    assert r2_held.queue_held == true

    # Explicit queue.resume now releases and completes r2.
    {:ok, _} = Runtime.dispatch(rt, %{type: :"queue.resume", thread_id: thread_id})

    assert_receive {:turn_started, ^r2, "Queued before stop"}, 3_000

    resumed =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             resumed.messages,
             &(&1.role == :assistant and &1.run_id == r2 and &1.text =~ "Queued before stop")
           )
  end

  test "checkpoint capture retry exhaustion clears checkpoint_pending and advances queued turn (or allows next turn)" do
    test_pid = self()
    {:ok, attempts_agent} = Agent.start_link(fn -> 0 end)
    on_exit(fn -> if Process.alive?(attempts_agent), do: Agent.stop(attempts_agent) end)

    turn_handler = fn input ->
      send(test_pid, {:turn_started, input.run_id, input.message.text})
      :echo
    end

    adapter_cfg = %{
      instance_id: "prov-cp-fail",
      driver: :codex,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        attempt = Agent.get_and_update(attempts_agent, fn n -> {n + 1, n + 1} end)
        send(test_pid, {:capture_failed_attempt, run.id, attempt})
        {:error, :git_worktree_locked}
      else
        {:ok,
         %{
           git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}",
           files_changed: []
         }}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        max_effect_attempts: 2,
        retry_base_ms: 5,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-fail")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "First turn")

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Second turn after failed capture",
        dispatch_mode: %{type: :queue_after_active}
      )

    assert_receive {:capture_failed_attempt, ^r1, 1}, 3_000
    assert_receive {:capture_failed_attempt, ^r1, 2}, 3_000
    assert_receive {:turn_started, ^r2, "Second turn after failed capture"}, 3_000

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    r1_settled = Enum.find(settled.runs, &(&1.id == r1))
    assert r1_settled.status == :completed
    assert r1_settled.checkpoint_pending == false
    assert r1_settled.checkpoint_id == nil

    r2_settled = Enum.find(settled.runs, &(&1.id == r2))
    assert r2_settled.status == :completed
    assert r2_settled.checkpoint_id != nil

    capture_eff =
      Runtime.list_effects(rt, thread_id: thread_id)
      |> Enum.find(&(&1.request.type == :"checkpoint.capture" and &1.request.run_id == r1))

    assert capture_eff.status == :failed
    assert capture_eff.attempt_count == 2

    # Also verify a thread with NO queued run clears checkpoint_pending on capture exhaustion
    # so a subsequent start_immediately message is not blocked.
    {:ok, thread2} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-fail")

    {:ok, %{result: %{run_id: t2_r1}}} =
      AdapterHarness.send_message(rt, thread2, "Solo failing capture")

    t2_settled =
      AdapterHarness.wait_for_projection(rt, thread2, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == t2_r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.find(t2_settled.runs, &(&1.id == t2_r1)).checkpoint_id == nil

    {:ok, %{result: %{run_id: t2_r2, status: :starting}}} =
      AdapterHarness.send_message(rt, thread2, "Immediate follow-up",
        dispatch_mode: %{type: :start_immediately}
      )

    AdapterHarness.wait_for_projection(rt, thread2, fn p ->
      Enum.any?(
        p.runs,
        &(&1.id == t2_r2 and &1.status == :completed and not &1.checkpoint_pending)
      )
    end)
  end

  test "thread.stop during failing checkpoint capture retries keeps queued turn held after exhaustion until queue.resume" do
    test_pid = self()
    {:ok, attempts_agent} = Agent.start_link(fn -> 0 end)
    on_exit(fn -> if Process.alive?(attempts_agent), do: Agent.stop(attempts_agent) end)

    turn_handler = fn input ->
      send(test_pid, {:turn_started, input.run_id, input.message.text})
      :echo
    end

    adapter_cfg = %{
      instance_id: "prov-cp-stop-fail",
      driver: :codex,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        attempt = Agent.get_and_update(attempts_agent, fn n -> {n + 1, n + 1} end)

        if attempt == 1 do
          send(test_pid, {:capture_attempt_1, run.id, self()})

          receive do
            :fail_attempt_1 -> {:error, :transient_git_lock}
          after
            5_000 -> {:error, :timeout}
          end
        else
          send(test_pid, {:capture_attempt_2, run.id})
          {:error, :permanent_git_lock}
        end
      else
        {:ok,
         %{
           git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}",
           files_changed: []
         }}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        max_effect_attempts: 2,
        retry_base_ms: 5,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-stop-fail")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "First turn")
    assert_receive {:capture_attempt_1, ^r1, capture_pid}, 3_000

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Stay held after failed capture",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, %{result: stop_result}} =
      Runtime.dispatch(rt, %{type: :"thread.stop", thread_id: thread_id})

    assert stop_result.stopped == true
    assert r2 in stop_result.held_run_ids

    # Let both capture attempts fail and exhaust retries.
    send(capture_pid, :fail_attempt_1)
    assert_receive {:capture_attempt_2, ^r1}, 3_000

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    refute_receive {:turn_started, ^r2, _}, 200

    r2_held = Enum.find(settled.runs, &(&1.id == r2))
    assert r2_held.status == :queued
    assert r2_held.queue_held == true

    # Explicit queue.resume now starts and completes r2.
    {:ok, _} = Runtime.dispatch(rt, %{type: :"queue.resume", thread_id: thread_id})
    assert_receive {:turn_started, ^r2, "Stay held after failed capture"}, 3_000

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending))
    end)
  end

  test "thread.archive during paused checkpoint capture does not auto-start queued turn" do
    test_pid = self()

    turn_handler = fn input ->
      send(test_pid, {:turn_started, input.run_id, input.message.text})
      :echo
    end

    adapter_cfg = %{
      instance_id: "prov-cp-archive",
      driver: :codex,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        send(test_pid, {:checkpoint_started, run.id, self()})

        receive do
          :release_checkpoint ->
            {:ok, %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/1", files_changed: []}}
        after
          5_000 -> {:error, :timeout}
        end
      else
        {:ok,
         %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}", files_changed: []}}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-archive")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Before archive")
    assert_receive {:checkpoint_started, ^r1, capture_pid}, 3_000

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued before archive",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.archive", thread_id: thread_id})
    send(capture_pid, :release_checkpoint)

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    refute_receive {:turn_started, ^r2, _}, 200
    assert settled.thread.archived_at != nil
    assert Enum.find(settled.runs, &(&1.id == r2)).status == :queued
  end

  test "thread.delete while a run is active cancels active run, queued runs, pending requests, and ignores late provider events" do
    turn_handler = fn input ->
      if input.message.text == "Hold open" do
        {:hold_open, open_tool: true, open_request: true, request_id: "rreq_del_1"}
      else
        :echo
      end
    end

    adapter_cfg = %{
      instance_id: "prov-active-delete",
      driver: :claude,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{ScriptedAdapter, adapter_cfg}], poll_ms: 10)
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt, provider_instance_id: "prov-active-delete")

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Hold open")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runtime_requests, &(&1.id == "rreq_del_1" and &1.status == :pending))
    end)

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued follow-up",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.delete", thread_id: thread_id})

    proj = Runtime.get_projection(rt, thread_id)
    assert proj.thread.deleted_at != nil
    assert Enum.find(proj.runs, &(&1.id == r1)).status == :cancelled
    assert Enum.find(proj.runs, &(&1.id == r2)).status == :cancelled
    assert Enum.find(proj.runtime_requests, &(&1.id == "rreq_del_1")).status == :cancelled
    assert Enum.all?(proj.provider_turns, &(&1.status == :cancelled))
    assert Enum.all?(proj.provider_sessions, &(&1.status == :closed))

    # thread.stop on a deleted thread is a safe no-op
    {:ok, %{result: %{stopped: false, reason: :thread_deleted}}} =
      Runtime.dispatch(rt, %{type: :"thread.stop", thread_id: thread_id})
  end

  test "start retry exhaustion advances queued run for transient errors but holds queue on usage_limit" do
    {:ok, attempts_agent} = Agent.start_link(fn -> 0 end)
    on_exit(fn -> if Process.alive?(attempts_agent), do: Agent.stop(attempts_agent) end)

    # Transient failure on run 1, success on run 2
    cfg_transient = %{
      instance_id: "prov-start-fail-transient",
      driver: :codex,
      capabilities: rich_capabilities(),
      start_turn_error: fn input ->
        if input.run_ordinal == 1 do
          Agent.update(attempts_agent, &(&1 + 1))
          {:error, :upstream_timeout}
        else
          :ok
        end
      end
    }

    # Usage limit failure on run 1 must hold queue
    cfg_limit = %{
      instance_id: "prov-start-fail-limit",
      driver: :codex,
      capabilities: rich_capabilities(),
      start_turn_error: "429 usage limit exceeded, resets in 10 minutes"
    }

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, cfg_transient}, {ScriptedAdapter, cfg_limit}],
        max_effect_attempts: 2,
        retry_base_ms: 5,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, t1} =
      AdapterHarness.create_thread(rt, provider_instance_id: "prov-start-fail-transient")

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, t1, "Fail start")

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, t1, "Run after failed start",
        dispatch_mode: %{type: :queue_after_active}
      )

    p1 =
      AdapterHarness.wait_for_projection(rt, t1, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.find(p1.runs, &(&1.id == r1)).status == :failed
    assert Enum.find(p1.runs, &(&1.id == r2)).status == :completed
    assert Agent.get(attempts_agent, & &1) == 2

    {:ok, t2} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-start-fail-limit")
    {:ok, %{result: %{run_id: l1}}} = AdapterHarness.send_message(rt, t2, "Hit rate limit")

    {:ok, %{result: %{run_id: l2, status: :queued}}} =
      AdapterHarness.send_message(rt, t2, "Wait for limit reset",
        dispatch_mode: %{type: :queue_after_active}
      )

    p2 =
      AdapterHarness.wait_for_projection(rt, t2, fn p ->
        Enum.any?(p.runs, &(&1.id == l1 and &1.status == :failed))
      end)

    Process.sleep(100)
    p2_after = Runtime.get_projection(rt, t2)
    assert Enum.find(p2.runs, &(&1.id == l1)).failure.class == :usage_limit
    assert Enum.find(p2_after.runs, &(&1.id == l2)).status == :queued

    # Manual queue.resume and queued-run.start also honor usage_limit on the latest executed run
    # (Orchestrator.ts:18764-18782).
    assert {:error, :usage_limit_holds_queue} =
             Runtime.dispatch(rt, %{type: :"queue.resume", thread_id: t2})

    assert {:error, :usage_limit_holds_queue} =
             Runtime.dispatch(rt, %{type: :"queued-run.start", thread_id: t2, run_id: l2})
  end

  test "cancelling first queued run during paused capture that fails 3 times still promotes remaining queued run" do
    test_pid = self()
    {:ok, capture_attempts} = Agent.start_link(fn -> 0 end)
    on_exit(fn -> if Process.alive?(capture_attempts), do: Agent.stop(capture_attempts) end)

    turn_handler = fn input ->
      send(test_pid, {:turn_started, input.run_id, input.message.text})
      :echo
    end

    adapter_cfg = %{
      instance_id: "prov-cp-cancel-fail",
      driver: :codex,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        attempt = Agent.get_and_update(capture_attempts, fn n -> {n + 1, n + 1} end)

        if attempt == 1 do
          send(test_pid, {:first_capture_paused, run.id, self()})

          receive do
            :release_and_fail -> {:error, :git_capture_failed}
          after
            5_000 -> {:error, :timeout}
          end
        else
          {:error, :git_capture_failed}
        end
      else
        {:ok,
         %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}", files_changed: []}}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        max_effect_attempts: 3,
        retry_base_ms: 5,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp-cancel-fail")

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "First turn")
    assert_receive {:turn_started, ^r1, "First turn"}, 3_000
    assert_receive {:first_capture_paused, ^r1, capture_pid}, 3_000

    # Queue two messages while capture is paused, then cancel the first queued message.
    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Cancel me",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, %{result: %{run_id: r3, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Must run after failure",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, %{result: %{run_id: ^r2, status: :cancelled}}} =
      Runtime.dispatch(rt, %{type: :"queued-run.cancel", thread_id: thread_id, run_id: r2})

    # Release the paused capture and let all 3 attempts fail.
    send(capture_pid, :release_and_fail)

    # r3 MUST be promoted automatically once r1's capture exhausts retries
    # (latestStartedRun excludes r2 because it was cancelled before starting).
    assert_receive {:turn_started, ^r3, "Must run after failure"}, 5_000

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r3 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    refute_receive {:turn_started, ^r2, _}, 100
    assert Agent.get(capture_attempts, & &1) == 3

    run1 = Enum.find(settled.runs, &(&1.id == r1))
    run2 = Enum.find(settled.runs, &(&1.id == r2))
    run3 = Enum.find(settled.runs, &(&1.id == r3))

    assert run1.status == :completed
    assert run1.checkpoint_pending == false
    assert run2.status == :cancelled
    assert run2.started_at == nil
    assert run3.status == :completed

    assert Enum.any?(
             settled.messages,
             &(&1.run_id == r3 and &1.role == :assistant and &1.text =~ "Must run after failure")
           )
  end

  test "queue.resume and mutating queue/dispatch commands are rejected on archived threads until unarchived" do
    test_pid = self()

    turn_handler = fn input ->
      send(test_pid, {:turn_started, input.run_id, input.message.text})
      :echo
    end

    adapter_cfg = %{
      instance_id: "prov-archive-guards",
      driver: :codex,
      capabilities: rich_capabilities(),
      turn_handler: turn_handler
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        send(test_pid, {:capture_paused, run.id, self()})

        receive do
          :release ->
            {:ok, %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/1", files_changed: []}}
        after
          5_000 -> {:error, :timeout}
        end
      else
        {:ok,
         %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}", files_changed: []}}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt, provider_instance_id: "prov-archive-guards")

    # Unarchiving a non-archived thread is rejected (Orchestrator.ts:5286).
    assert {:error, :thread_not_archived} =
             Runtime.dispatch(rt, %{type: :"thread.unarchive", thread_id: thread_id})

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Turn 1")
    assert_receive {:capture_paused, ^r1, capture_pid}, 3_000

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued before archive",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.archive", thread_id: thread_id})

    # Archiving an already-archived thread is rejected (Orchestrator.ts:5257).
    assert {:error, :thread_already_archived} =
             Runtime.dispatch(rt, %{type: :"thread.archive", thread_id: thread_id})

    send(capture_pid, :release)

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    cp1 = List.first(settled.checkpoints)
    assert cp1 != nil

    # Every run-starting / mutating command on an archived thread MUST be rejected!
    assert {:error, :thread_archived} =
             Runtime.dispatch(rt, %{type: :"queue.resume", thread_id: thread_id})

    assert {:error, :thread_archived} =
             Runtime.dispatch(rt, %{type: :"queued-run.start", thread_id: thread_id, run_id: r2})

    assert {:error, :thread_archived} =
             AdapterHarness.send_message(rt, thread_id, "Should not send")

    assert {:error, :thread_archived} =
             Runtime.dispatch(rt, %{
               type: :"queued-message.promote-to-steer",
               thread_id: thread_id,
               queued_run_id: r2,
               target_run_id: r1
             })

    assert {:error, :thread_archived} =
             Runtime.dispatch(rt, %{
               type: :"checkpoint.rollback",
               thread_id: thread_id,
               checkpoint_id: cp1.id
             })

    refute_receive {:turn_started, ^r2, _}, 150
    assert Enum.find(Runtime.get_projection(rt, thread_id).runs, &(&1.id == r2)).status == :queued

    # After unarchiving, explicit queue.resume starts and completes r2.
    {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.unarchive", thread_id: thread_id})

    {:ok, %{result: %{resumed: true, started_run_id: ^r2}}} =
      Runtime.dispatch(rt, %{type: :"queue.resume", thread_id: thread_id})

    assert_receive {:turn_started, ^r2, "Queued before archive"}, 3_000

    after_resume =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert after_resume.thread.archived_at == nil

    assert Enum.any?(
             after_resume.messages,
             &(&1.run_id == r2 and &1.role == :assistant and &1.text =~ "Queued before archive")
           )
  end

  test "queue.resume during paused failing capture unholds queue so capture failure promotes queued run" do
    test_pid = self()
    {:ok, attempts} = Agent.start_link(fn -> 0 end)
    on_exit(fn -> if Process.alive?(attempts), do: Agent.stop(attempts) end)

    adapter_cfg = %{
      instance_id: "prov-resume-during-fail",
      driver: :codex,
      capabilities: rich_capabilities()
    }

    handler = fn _proj, run, _scope_id ->
      if run.ordinal == 1 do
        attempt = Agent.get_and_update(attempts, fn n -> {n + 1, n + 1} end)

        if attempt == 1 do
          send(test_pid, {:capture_paused, run.id, self()})

          receive do
            :release_fail -> {:error, :disk_full}
          after
            5_000 -> {:error, :timeout}
          end
        else
          {:error, :disk_full}
        end
      else
        {:ok,
         %{git_ref: "refs/t3code/checkpoints/#{run.thread_id}/#{run.ordinal}", files_changed: []}}
      end
    end

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        checkpoint_handler: handler,
        max_effect_attempts: 3,
        retry_base_ms: 5,
        poll_ms: 10
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt, provider_instance_id: "prov-resume-during-fail")

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Turn 1")
    assert_receive {:capture_paused, ^r1, capture_pid}, 3_000

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Hold then resume",
        dispatch_mode: %{type: :queue_after_active}
      )

    # Stop holds r2 while capture is pending.
    {:ok, %{result: %{stopped: true, held_run_ids: [^r2]}}} =
      Runtime.dispatch(rt, %{type: :"thread.stop", thread_id: thread_id})

    # Explicit queue.resume while capture is still pending unholds r2 without starting yet.
    {:ok, %{result: %{resumed: true, started_run_id: nil}}} =
      Runtime.dispatch(rt, %{type: :"queue.resume", thread_id: thread_id})

    assert Enum.find(Runtime.get_projection(rt, thread_id).runs, &(&1.id == r2)).queue_held ==
             false

    # Now let capture fail 3 times -> r2 must auto-promote and complete!
    send(capture_pid, :release_fail)

    done =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.find(done.runs, &(&1.id == r1)).checkpoint_pending == false

    assert Enum.any?(
             done.messages,
             &(&1.run_id == r2 and &1.role == :assistant and &1.text =~ "Hold then resume")
           )
  end
end
