defmodule T3Code.Provider.CodexAdapterContractTest do
  use ExUnit.Case, async: true
  use T3Code.ProviderTesting.AdapterContract

  import ExUnit.CaptureLog

  alias T3Code.Contracts.{Ids, RuntimePolicy}
  alias T3Code.Contracts.Domain.ProviderRef
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.Runtime
  alias T3Code.Provider.CodexAdapter
  alias T3Code.ProviderTesting.AdapterHarness

  @fake_native_script Path.expand("../../support/fake_native_providers.mjs", __DIR__)

  @impl true
  def adapter_spec do
    {CodexAdapter,
     %{
       instance_id: "codex-fixture-1",
       driver: :codex,
       command: System.find_executable("node"),
       args: [@fake_native_script, "--mode", "codex"]
     }}
  end

  @tag :fixture
  test "streams reasoning, tool execution, and assistant text and settles SLOW_TURN as :interrupted",
       %{runtime: rt, instance_id: instance_id} do
    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    {:ok, %{result: %{run_id: r1}}} =
      AdapterHarness.send_message(rt, thread_id, "Hello Codex")

    done =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             done.messages,
             &(&1.role == :assistant and &1.text == "Codex(Hello Codex)" and not &1.streaming)
           )

    assert Enum.any?(
             done.turn_items,
             &(&1.type == :reasoning and &1.payload[:text] == "Thinking...")
           )

    assert Enum.any?(
             done.turn_items,
             &(&1.type == :command_execution and &1.status == :completed)
           )

    {:ok, %{result: %{run_id: r2}}} =
      AdapterHarness.send_message(rt, thread_id, "SLOW_TURN wait")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :running)) and
        Enum.any?(
          p.messages,
          &(&1.role == :assistant and String.contains?(&1.text, "Working..."))
        )
    end)

    {:ok, _} = Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: r2})

    interrupted =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r2 and &1.status == :interrupted))
      end)

    assert Enum.any?(interrupted.provider_turns, &(&1.status == :interrupted))
  end

  @tag :fixture
  test "settles CRASH_TURN as :failed without hanging", %{
    runtime: rt,
    instance_id: instance_id
  } do
    capture_log(fn ->
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

      {:ok, %{result: %{run_id: run_id}}} =
        AdapterHarness.send_message(rt, thread_id, "CRASH_TURN now")

      failed =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == run_id and &1.status == :failed))
        end)

      run = Enum.find(failed.runs, &(&1.id == run_id))
      assert run.status == :failed
      assert run.failure != nil
      assert Enum.any?(failed.provider_turns, &(&1.status == :failed))
    end)
  end

  @tag :fixture
  test "supports resume_thread recovery and returns :native_thread_unavailable for ses_missing",
       %{adapter_cfg: cfg} do
    policy = RuntimePolicy.new(cwd: File.cwd!())
    model_sel = ModelSelection.new(cfg.instance_id, "gpt-5-codex")

    {:ok, pid1, _ps1} =
      CodexAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    {:ok, pt1} =
      CodexAdapter.ensure_thread(pid1, %{
        app_thread_id: Ids.thread_id(),
        provider_thread_id: Ids.provider_thread_id(),
        provider_session_id: "ps_1",
        model_selection: model_sel,
        runtime_policy: policy,
        handoff_context: nil
      })

    :ok = CodexAdapter.close_session(pid1)

    {:ok, pid2, _ps2} =
      CodexAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    on_exit(fn -> CodexAdapter.close_session(pid2) end)

    {:ok, resumed} =
      CodexAdapter.resume_thread(pid2, %{
        provider_thread: pt1,
        thread_id: pt1.app_thread_id,
        model_selection: model_sel,
        runtime_policy: policy
      })

    assert resumed.native_thread_ref.native_id == pt1.native_thread_ref.native_id

    missing_pt = %{
      pt1
      | native_thread_ref: %ProviderRef{native_id: "ses_missing", strength: :stable}
    }

    assert {:error, :native_thread_unavailable} =
             CodexAdapter.resume_thread(pid2, %{
               provider_thread: missing_pt,
               thread_id: pt1.app_thread_id,
               model_selection: model_sel,
               runtime_policy: policy
             })
  end

  @tag :fixture
  test "supports active steering, native fork, and live approval requests", %{
    runtime: rt,
    instance_id: instance_id
  } do
    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, %{result: %{run_id: r_steer}}} =
      AdapterHarness.send_message(rt, thread_id, "SLOW_TURN steerable")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r_steer and &1.status == :running)) and
        Enum.any?(
          p.messages,
          &(&1.role == :assistant and String.contains?(&1.text, "Working..."))
        )
    end)

    {:ok, _} =
      AdapterHarness.send_message(rt, thread_id, "focus tests",
        dispatch_mode: %{type: :steer_active, target_run_id: r_steer}
      )

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(
        p.messages,
        &(&1.role == :assistant and String.contains?(&1.text, "[steered: focus tests]"))
      )
    end)

    {:ok, _} =
      Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: r_steer})

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r_steer and &1.status == :interrupted))
    end)

    {:ok, %{result: %{run_id: r_perm}}} =
      AdapterHarness.send_message(rt, thread_id, "NEEDS_APPROVAL")

    waiting =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r_perm and &1.status == :waiting)) and
          Enum.any?(p.runtime_requests, &(&1.status == :pending))
      end)

    req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"runtime-request.respond",
        thread_id: thread_id,
        request_id: req.id,
        decision: :accept
      })

    approved =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r_perm and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             approved.messages,
             &(&1.role == :assistant and String.contains?(&1.text, "Approved: accept"))
           )

    {:ok, %{result: %{thread_id: fork_id, resolution: :native_fork}}} =
      Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: thread_id})

    {:ok, %{result: %{run_id: r_fork}}} = AdapterHarness.send_message(rt, fork_id, "Forked")

    fork_proj =
      AdapterHarness.wait_for_projection(rt, fork_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r_fork and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(fork_proj.messages, &(&1.role == :assistant and &1.text == "Codex(Forked)"))
  end
end

defmodule T3Code.Provider.ClaudeAdapterContractTest do
  use ExUnit.Case, async: true
  use T3Code.ProviderTesting.AdapterContract

  import ExUnit.CaptureLog

  alias T3Code.Contracts.{Ids, RuntimePolicy}
  alias T3Code.Contracts.Domain.ProviderRef
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.Runtime
  alias T3Code.Provider.ClaudeAdapter
  alias T3Code.ProviderTesting.AdapterHarness

  @fake_native_script Path.expand("../../support/fake_native_providers.mjs", __DIR__)

  @impl true
  def adapter_spec do
    {ClaudeAdapter,
     %{
       instance_id: "claude-fixture-1",
       driver: :claude,
       command: System.find_executable("node"),
       args: [@fake_native_script, "--mode", "claude"]
     }}
  end

  @tag :fixture
  test "streams thinking + text deltas and settles SLOW_TURN as :interrupted", %{
    runtime: rt,
    instance_id: instance_id
  } do
    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    {:ok, %{result: %{run_id: r1}}} =
      AdapterHarness.send_message(rt, thread_id, "Hello Claude")

    done =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             done.messages,
             &(&1.role == :assistant and &1.text == "Claude(Hello Claude)" and not &1.streaming)
           )

    assert Enum.any?(
             done.turn_items,
             &(&1.type == :reasoning and &1.payload[:text] == "Reasoning...")
           )

    {:ok, %{result: %{run_id: r2}}} =
      AdapterHarness.send_message(rt, thread_id, "SLOW_TURN hold")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :running)) and
        Enum.any?(
          p.messages,
          &(&1.role == :assistant and String.contains?(&1.text, "Working..."))
        )
    end)

    {:ok, _} = Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: r2})

    interrupted =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r2 and &1.status == :interrupted))
      end)

    assert Enum.any?(interrupted.provider_turns, &(&1.status == :interrupted))
  end

  @tag :fixture
  test "settles CRASH_TURN as :failed without hanging", %{
    runtime: rt,
    instance_id: instance_id
  } do
    capture_log(fn ->
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

      {:ok, %{result: %{run_id: run_id}}} =
        AdapterHarness.send_message(rt, thread_id, "CRASH_TURN now")

      failed =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == run_id and &1.status == :failed))
        end)

      run = Enum.find(failed.runs, &(&1.id == run_id))
      assert run.status == :failed
      assert run.failure != nil
    end)
  end

  @tag :fixture
  test "supports session.resume recovery and returns :native_thread_unavailable for ses_missing",
       %{adapter_cfg: cfg} do
    policy = RuntimePolicy.new(cwd: File.cwd!())
    model_sel = ModelSelection.new(cfg.instance_id, "claude-sonnet-4-5")

    {:ok, pid1, _ps1} =
      ClaudeAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    {:ok, pt1} =
      ClaudeAdapter.ensure_thread(pid1, %{
        app_thread_id: Ids.thread_id(),
        provider_thread_id: Ids.provider_thread_id(),
        provider_session_id: "ps_1",
        model_selection: model_sel,
        runtime_policy: policy,
        handoff_context: nil
      })

    :ok = ClaudeAdapter.close_session(pid1)

    {:ok, pid2, _ps2} =
      ClaudeAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    on_exit(fn -> ClaudeAdapter.close_session(pid2) end)

    {:ok, resumed} =
      ClaudeAdapter.resume_thread(pid2, %{
        provider_thread: pt1,
        thread_id: pt1.app_thread_id,
        model_selection: model_sel,
        runtime_policy: policy
      })

    assert resumed.native_thread_ref.native_id == pt1.native_thread_ref.native_id

    missing_pt = %{
      pt1
      | native_thread_ref: %ProviderRef{native_id: "ses_missing", strength: :stable}
    }

    assert {:error, :native_thread_unavailable} =
             ClaudeAdapter.resume_thread(pid2, %{
               provider_thread: missing_pt,
               thread_id: pt1.app_thread_id,
               model_selection: model_sel,
               runtime_policy: policy
             })
  end

  @tag :fixture
  test "handles bidirectional permission_request / permission_response", %{
    runtime: rt,
    instance_id: instance_id
  } do
    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, %{result: %{run_id: run_id}}} =
      AdapterHarness.send_message(rt, thread_id, "NEEDS_APPROVAL")

    waiting =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :waiting)) and
          Enum.any?(p.runtime_requests, &(&1.status == :pending))
      end)

    req = Enum.find(waiting.runtime_requests, &(&1.status == :pending))

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"runtime-request.respond",
        thread_id: thread_id,
        request_id: req.id,
        decision: :accept
      })

    done =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == run_id and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             done.messages,
             &(&1.role == :assistant and String.contains?(&1.text, "Permission: accept"))
           )
  end
end

defmodule T3Code.Provider.PiAdapterContractTest do
  use ExUnit.Case, async: true
  use T3Code.ProviderTesting.AdapterContract

  import ExUnit.CaptureLog

  alias T3Code.Contracts.{Ids, RuntimePolicy}
  alias T3Code.Contracts.Domain.ProviderRef
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.Runtime
  alias T3Code.Provider.PiAdapter
  alias T3Code.ProviderTesting.AdapterHarness

  @fake_native_script Path.expand("../../support/fake_native_providers.mjs", __DIR__)

  @impl true
  def adapter_spec do
    {PiAdapter,
     %{
       instance_id: "pi-fixture-1",
       driver: :pi,
       command: System.find_executable("node"),
       args: [@fake_native_script, "--mode", "pi"]
     }}
  end

  @tag :fixture
  test "streams tool execution and text deltas and settles SLOW_TURN as :interrupted", %{
    runtime: rt,
    instance_id: instance_id
  } do
    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Hello Pi")

    done =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             done.messages,
             &(&1.role == :assistant and &1.text == "Pi(Hello Pi)" and not &1.streaming)
           )

    assert Enum.any?(
             done.turn_items,
             &(&1.type == :command_execution and &1.status == :completed)
           )

    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, thread_id, "SLOW_TURN hold")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :running)) and
        Enum.any?(
          p.messages,
          &(&1.role == :assistant and String.contains?(&1.text, "Working..."))
        )
    end)

    {:ok, _} = Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: r2})

    interrupted =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r2 and &1.status == :interrupted))
      end)

    assert Enum.any?(interrupted.provider_turns, &(&1.status == :interrupted))
  end

  @tag :fixture
  test "settles CRASH_TURN as :failed without hanging", %{
    runtime: rt,
    instance_id: instance_id
  } do
    capture_log(fn ->
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

      {:ok, %{result: %{run_id: run_id}}} =
        AdapterHarness.send_message(rt, thread_id, "CRASH_TURN now")

      failed =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == run_id and &1.status == :failed))
        end)

      run = Enum.find(failed.runs, &(&1.id == run_id))
      assert run.status == :failed
      assert run.failure != nil
    end)
  end

  @tag :fixture
  test "supports session.resume recovery and returns :native_thread_unavailable for ses_missing",
       %{adapter_cfg: cfg} do
    policy = RuntimePolicy.new(cwd: File.cwd!())
    model_sel = ModelSelection.new(cfg.instance_id, "pi-default")

    {:ok, pid1, _ps1} =
      PiAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    {:ok, pt1} =
      PiAdapter.ensure_thread(pid1, %{
        app_thread_id: Ids.thread_id(),
        provider_thread_id: Ids.provider_thread_id(),
        provider_session_id: "ps_1",
        model_selection: model_sel,
        runtime_policy: policy,
        handoff_context: nil
      })

    :ok = PiAdapter.close_session(pid1)

    {:ok, pid2, _ps2} =
      PiAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    on_exit(fn -> PiAdapter.close_session(pid2) end)

    {:ok, resumed} =
      PiAdapter.resume_thread(pid2, %{
        provider_thread: pt1,
        thread_id: pt1.app_thread_id,
        model_selection: model_sel,
        runtime_policy: policy
      })

    assert resumed.native_thread_ref.native_id == pt1.native_thread_ref.native_id

    missing_pt = %{
      pt1
      | native_thread_ref: %ProviderRef{native_id: "ses_missing", strength: :stable}
    }

    assert {:error, :native_thread_unavailable} =
             PiAdapter.resume_thread(pid2, %{
               provider_thread: missing_pt,
               thread_id: pt1.app_thread_id,
               model_selection: model_sel,
               runtime_policy: policy
             })
  end

  @tag :fixture
  test "supports active steering and native fork", %{runtime: rt, instance_id: instance_id} do
    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    {:ok, %{result: %{run_id: r_steer}}} =
      AdapterHarness.send_message(rt, thread_id, "SLOW_TURN steerable")

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r_steer and &1.status == :running)) and
        Enum.any?(
          p.messages,
          &(&1.role == :assistant and String.contains?(&1.text, "Working..."))
        )
    end)

    {:ok, _} =
      AdapterHarness.send_message(rt, thread_id, "pivot now",
        dispatch_mode: %{type: :steer_active, target_run_id: r_steer}
      )

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(
        p.messages,
        &(&1.role == :assistant and String.contains?(&1.text, "[steered: pivot now]"))
      )
    end)

    {:ok, _} =
      Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: r_steer})

    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == r_steer and &1.status == :interrupted))
    end)

    {:ok, %{result: %{thread_id: fork_id, resolution: :native_fork}}} =
      Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: thread_id})

    {:ok, %{result: %{run_id: r_fork}}} = AdapterHarness.send_message(rt, fork_id, "Forked Pi")

    fork_proj =
      AdapterHarness.wait_for_projection(rt, fork_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r_fork and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(fork_proj.messages, &(&1.role == :assistant and &1.text == "Pi(Forked Pi)"))
  end
end

defmodule T3Code.Provider.OpenCodeAdapterContractTest do
  use ExUnit.Case, async: true
  use T3Code.ProviderTesting.AdapterContract

  import ExUnit.CaptureLog

  alias T3Code.Contracts.{Ids, RuntimePolicy}
  alias T3Code.Contracts.Domain.ProviderRef
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.Runtime
  alias T3Code.Provider.{OpenCodeAdapter, SessionManager}
  alias T3Code.ProviderTesting.AdapterHarness

  @fake_acp_script Path.expand("../../support/fake_acp_agent.mjs", __DIR__)

  @impl true
  def adapter_spec do
    {OpenCodeAdapter,
     %{
       instance_id: "opencode-fixture-1",
       driver: :opencode,
       command: System.find_executable("node"),
       args: [@fake_acp_script]
     }}
  end

  @tag :fixture
  test "settles HOLD_UNTIL_CANCEL as :interrupted and supports native ACP fork", %{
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

    interrupted =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == run_id and &1.status == :interrupted))
      end)

    assert Enum.any?(interrupted.provider_turns, &(&1.status == :interrupted))

    {:ok, %{result: %{thread_id: fork_id, resolution: :native_fork}}} =
      Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: thread_id})

    {:ok, %{result: %{run_id: r_fork}}} = AdapterHarness.send_message(rt, fork_id, "Forked ACP")

    fork_proj =
      AdapterHarness.wait_for_projection(rt, fork_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r_fork and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             fork_proj.messages,
             &(&1.role == :assistant and &1.text == "ACP(Forked ACP)")
           )
  end

  @tag :fixture
  test "settles mid-turn OS crash as :failed without hanging", %{
    runtime: rt,
    instance_id: instance_id
  } do
    capture_log(fn ->
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

      {:ok, %{result: %{run_id: run_id}}} =
        AdapterHarness.send_message(rt, thread_id, "HOLD_UNTIL_CANCEL")

      proj =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == run_id and &1.status == :running))
        end)

      [ps] = proj.provider_sessions
      {:ok, live} = SessionManager.get_session(rt.session_manager, ps.id)
      {:ok, info} = OpenCodeAdapter.session_info(live.pid)
      System.cmd("kill", ["-9", Integer.to_string(info.os_pid)], stderr_to_stdout: true)

      failed =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(p.runs, &(&1.id == run_id and &1.status == :failed))
        end)

      run = Enum.find(failed.runs, &(&1.id == run_id))
      assert run.status == :failed
      assert run.failure != nil
    end)
  end

  @tag :fixture
  test "supports ACP session/load recovery and returns :native_thread_unavailable when lost", %{
    adapter_cfg: cfg
  } do
    policy = RuntimePolicy.new(cwd: File.cwd!())
    model_sel = ModelSelection.new(cfg.instance_id, "opencode-default")

    {:ok, pid1, _ps1} =
      OpenCodeAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    {:ok, pt1} =
      OpenCodeAdapter.ensure_thread(pid1, %{
        app_thread_id: Ids.thread_id(),
        provider_thread_id: Ids.provider_thread_id(),
        provider_session_id: "ps_1",
        model_selection: model_sel,
        runtime_policy: policy,
        handoff_context: nil
      })

    :ok = OpenCodeAdapter.close_session(pid1)

    {:ok, pid2, _ps2} =
      OpenCodeAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    on_exit(fn -> OpenCodeAdapter.close_session(pid2) end)

    {:ok, resumed} =
      OpenCodeAdapter.resume_thread(pid2, %{
        provider_thread: pt1,
        thread_id: pt1.app_thread_id,
        model_selection: model_sel,
        runtime_policy: policy
      })

    assert resumed.native_thread_ref.native_id == pt1.native_thread_ref.native_id

    lost_cfg = %{cfg | args: [@fake_acp_script, "--lost-session"]}

    {:ok, pid3, _ps3} =
      OpenCodeAdapter.open_session(lost_cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: lost_cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: policy,
        cwd: policy.cwd,
        supervisor: nil
      })

    on_exit(fn -> OpenCodeAdapter.close_session(pid3) end)

    missing_pt = %{
      pt1
      | native_thread_ref: %ProviderRef{native_id: "ses_missing", strength: :stable}
    }

    assert {:error, :native_thread_unavailable} =
             OpenCodeAdapter.resume_thread(pid3, %{
               provider_thread: missing_pt,
               thread_id: pt1.app_thread_id,
               model_selection: model_sel,
               runtime_policy: policy
             })
  end
end

defmodule T3Code.Provider.LiveNativeCliDiscoveryTest do
  use ExUnit.Case, async: false

  alias T3Code.Contracts.{Ids, RuntimePolicy}
  alias T3Code.Provider.{ClaudeAdapter, CodexAdapter, OpenCodeAdapter, PiAdapter}

  @moduletag :live_native_cli
  @moduletag skip: System.get_env("RUN_LIVE_NATIVE_CLI") != "1"

  test "discovers host codex/claude/pi CLIs via --version and probes OpenCodeAdapter ACP initialize" do
    codex_bin = CodexAdapter.default_command()
    claude_bin = ClaudeAdapter.default_command()
    pi_bin = PiAdapter.default_command()
    opencode_bin = OpenCodeAdapter.default_command()

    assert is_binary(System.find_executable(codex_bin) || (File.exists?(codex_bin) && codex_bin))

    assert is_binary(
             System.find_executable(claude_bin) || (File.exists?(claude_bin) && claude_bin)
           )

    assert is_binary(System.find_executable(pi_bin) || (File.exists?(pi_bin) && pi_bin))
    assert File.exists?(opencode_bin), "Expected OpenCode binary at #{opencode_bin}"

    {codex_out, 0} = System.cmd(codex_bin, ["--version"], stderr_to_stdout: true)
    {claude_out, 0} = System.cmd(claude_bin, ["--version"], stderr_to_stdout: true)
    {pi_out, 0} = System.cmd(pi_bin, ["--version"], stderr_to_stdout: true)

    tmp_dir =
      Path.join(System.tmp_dir!(), "t3_live_native_cli_#{System.unique_integer([:positive])}")

    File.mkdir_p!(tmp_dir)
    on_exit(fn -> File.rm_rf!(tmp_dir) end)

    cfg = %{
      instance_id: "opencode-live-probe",
      driver: :opencode,
      command: opencode_bin,
      args: ["acp", "--pure", "--cwd", tmp_dir]
    }

    {:ok, session_pid, ps} =
      OpenCodeAdapter.open_session(cfg, %{
        provider_session_id: Ids.provider_session_id(),
        instance_id: cfg.instance_id,
        event_sink_pid: self(),
        runtime_policy: RuntimePolicy.new(cwd: tmp_dir),
        cwd: tmp_dir,
        supervisor: nil
      })

    try do
      assert ps.driver == :opencode
      assert ps.status == :ready

      {:ok, info} = OpenCodeAdapter.session_info(session_pid)
      assert info.protocol_version == 1
      assert info.agent_info["name"] == "OpenCode"
      assert is_binary(info.agent_info["version"])
      assert info.agent_capabilities["loadSession"] == true
      assert is_map(get_in(info.agent_capabilities, ["sessionCapabilities", "fork"]))
      assert is_map(get_in(info.agent_capabilities, ["sessionCapabilities", "close"]))
      assert is_integer(info.os_pid) and info.os_pid > 0

      IO.puts(
        "\n[live_native_cli] codex=#{String.trim(codex_out)} | claude=#{String.trim(claude_out)} | pi=#{String.trim(pi_out)} | opencode=#{info.agent_info["name"]}@#{info.agent_info["version"]} (protocol=#{info.protocol_version}, resume=#{info.session_resume_method}, os_pid=#{info.os_pid})"
      )
    after
      OpenCodeAdapter.close_session(session_pid)
    end
  end
end
