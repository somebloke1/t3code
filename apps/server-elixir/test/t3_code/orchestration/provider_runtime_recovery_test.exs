defmodule T3Code.Orchestration.ProviderRuntimeRecoveryTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.{Capabilities, Failure}

  alias T3Code.Contracts.Domain.{
    AppThread,
    ConversationMessage,
    DomainEvent,
    ExecutionNode,
    ProviderSession,
    ProviderThread,
    ProviderTurn,
    Run,
    RunAttempt,
    RuntimeRequest,
    Subagent,
    TurnItem
  }

  alias T3Code.Contracts.RuntimePolicy.ModelSelection

  alias T3Code.Orchestration.{
    EffectExecutor,
    EffectWorker,
    EventSink,
    ProviderRuntimeRecoveryService,
    Runtime,
    Store
  }

  alias T3Code.ProviderTesting.{AdapterHarness, ScriptedAdapter}

  defmodule FailingBackend do
    @behaviour T3Code.Orchestration.StoreBackend

    @impl true
    def init(_opts), do: {:error, :backend_init_failed}

    @impl true
    def commit(s, _), do: {{:error, :not_implemented}, s}
    @impl true
    def get_projection(_, _), do: nil
    @impl true
    def list_projections(_), do: []
    @impl true
    def get_receipt(_, _), do: nil
    @impl true
    def list_events(_, _), do: []
    @impl true
    def claim_next_effect(s, _, _), do: {nil, s}
    @impl true
    def succeed_effect(s, _, _), do: {false, s}
    @impl true
    def retry_effect(s, _, _, _, _), do: {false, s}
    @impl true
    def fail_effect(s, _, _, _), do: {false, s}
    @impl true
    def get_effect(_, _), do: nil
    @impl true
    def list_effects(_, _), do: []
    @impl true
    def cancel_unsettled_effects(s, _, _), do: {[], s}
    @impl true
    def prune_settled_effects(s), do: {0, s}
  end

  defp base_thread(id, opts \\ []) do
    now = DateTime.utc_now()

    %AppThread{
      id: id,
      project_id: "prj_rec",
      title: "Recovery Thread #{id}",
      provider_instance_id: Keyword.get(opts, :provider_instance_id, "inst_rec"),
      model_selection:
        ModelSelection.new(Keyword.get(opts, :provider_instance_id, "inst_rec"), "test-model"),
      archived_at: Keyword.get(opts, :archived_at),
      deleted_at: Keyword.get(opts, :deleted_at),
      created_at: now,
      updated_at: now
    }
  end

  defp seed_orphaned_thread(store, thread_id, opts \\ []) do
    now = DateTime.utc_now()
    thread = base_thread(thread_id, opts)
    run_status = Keyword.get(opts, :run_status, :running)

    user_msg = %ConversationMessage{
      id: "msg_u_#{thread_id}_1",
      thread_id: thread_id,
      run_id: "run_#{thread_id}_1",
      role: :user,
      text: "Do work",
      created_at: now,
      updated_at: now
    }

    assistant_msg = %ConversationMessage{
      id: "msg_a_#{thread_id}_1",
      thread_id: thread_id,
      run_id: "run_#{thread_id}_1",
      role: :assistant,
      text: "Partial",
      streaming: true,
      created_at: now,
      updated_at: now
    }

    run1 = %Run{
      id: "run_#{thread_id}_1",
      thread_id: thread_id,
      ordinal: 1,
      provider_instance_id: thread.provider_instance_id,
      model_selection: thread.model_selection,
      user_message_id: user_msg.id,
      provider_thread_id: "pthr_#{thread_id}",
      root_node_id: "nod_#{thread_id}_1",
      active_attempt_id: "att_#{thread_id}_1",
      status: run_status,
      requested_at: now,
      started_at: now
    }

    attempt1 = %RunAttempt{
      id: "att_#{thread_id}_1",
      run_id: run1.id,
      attempt_ordinal: 1,
      root_node_id: run1.root_node_id,
      provider_instance_id: thread.provider_instance_id,
      provider_thread_id: "pthr_#{thread_id}",
      provider_turn_id: "ptrn_#{thread_id}_1",
      status: :running,
      started_at: now
    }

    node1 = %ExecutionNode{
      id: run1.root_node_id,
      thread_id: thread_id,
      root_node_id: run1.root_node_id,
      run_id: run1.id,
      kind: :root_turn,
      status: :running,
      started_at: now,
      updated_at: now
    }

    sub1 = %Subagent{
      id: "sub_#{thread_id}_1",
      thread_id: thread_id,
      run_id: run1.id,
      title: "Helper",
      status: :running,
      started_at: now,
      updated_at: now
    }

    item1 = %TurnItem{
      id: "itm_#{thread_id}_1",
      thread_id: thread_id,
      run_id: run1.id,
      node_id: run1.root_node_id,
      provider_thread_id: "pthr_#{thread_id}",
      provider_turn_id: "ptrn_#{thread_id}_1",
      type: :command_execution,
      ordinal: 1,
      status: :running,
      started_at: now,
      updated_at: now
    }

    ps = %ProviderSession{
      id: "pses_#{thread_id}",
      driver: :codex,
      provider_instance_id: thread.provider_instance_id,
      status: :running,
      started_at: now,
      updated_at: now
    }

    pt = %ProviderThread{
      id: "pthr_#{thread_id}",
      provider_instance_id: thread.provider_instance_id,
      driver: :codex,
      app_thread_id: thread_id,
      provider_session_id: ps.id,
      status: :active,
      created_at: now,
      updated_at: now
    }

    pturn = %ProviderTurn{
      id: "ptrn_#{thread_id}_1",
      provider_thread_id: pt.id,
      node_id: run1.root_node_id,
      run_attempt_id: attempt1.id,
      ordinal: 1,
      status: :running,
      started_at: now
    }

    req = %RuntimeRequest{
      id: "rreq_#{thread_id}_1",
      node_id: run1.root_node_id,
      provider_turn_id: pturn.id,
      kind: :command,
      response_capability: {:live, ps.id, []},
      status: :pending,
      prompt: "Allow?",
      created_at: now
    }

    queued_msg = %ConversationMessage{
      id: "msg_u_#{thread_id}_2",
      thread_id: thread_id,
      run_id: "run_#{thread_id}_2",
      role: :user,
      text: "Follow-up queued",
      created_at: now,
      updated_at: now
    }

    queued_run = %Run{
      id: "run_#{thread_id}_2",
      thread_id: thread_id,
      ordinal: 2,
      provider_instance_id: thread.provider_instance_id,
      model_selection: thread.model_selection,
      user_message_id: queued_msg.id,
      status: :queued,
      queue_position: 1,
      queue_held: Keyword.get(opts, :queue_held, false),
      requested_at: now
    }

    events = [
      %DomainEvent{type: :"thread.created", thread_id: thread_id, payload: thread},
      %DomainEvent{type: :"provider-session.updated", thread_id: thread_id, payload: ps},
      %DomainEvent{type: :"provider-thread.updated", thread_id: thread_id, payload: pt},
      %DomainEvent{type: :"message.updated", thread_id: thread_id, payload: user_msg},
      %DomainEvent{type: :"message.updated", thread_id: thread_id, payload: assistant_msg},
      %DomainEvent{type: :"run.created", thread_id: thread_id, run_id: run1.id, payload: run1},
      %DomainEvent{
        type: :"run-attempt.created",
        thread_id: thread_id,
        run_id: run1.id,
        payload: attempt1
      },
      %DomainEvent{type: :"node.updated", thread_id: thread_id, run_id: run1.id, payload: node1},
      %DomainEvent{
        type: :"subagent.updated",
        thread_id: thread_id,
        run_id: run1.id,
        payload: sub1
      },
      %DomainEvent{
        type: :"turn-item.updated",
        thread_id: thread_id,
        run_id: run1.id,
        payload: item1
      },
      %DomainEvent{
        type: :"provider-turn.updated",
        thread_id: thread_id,
        run_id: run1.id,
        payload: pturn
      },
      %DomainEvent{
        type: :"runtime-request.updated",
        thread_id: thread_id,
        run_id: run1.id,
        payload: req
      },
      %DomainEvent{type: :"message.updated", thread_id: thread_id, payload: queued_msg},
      %DomainEvent{
        type: :"run.created",
        thread_id: thread_id,
        run_id: queued_run.id,
        payload: queued_run
      }
    ]

    effects =
      Keyword.get(opts, :effects, [
        %{
          thread_id: thread_id,
          request: %{
            type: :"provider-turn.steer",
            provider_session_id: ps.id,
            provider_thread_id: pt.id,
            provider_turn_id: pturn.id,
            message_id: user_msg.id
          }
        },
        %{
          thread_id: thread_id,
          request: %{type: :"provider-turn.start", run_id: run1.id}
        }
      ])

    {:ok, committed} =
      Store.commit(store, %{
        command_id: "seed_#{thread_id}",
        thread_id: thread_id,
        events: events,
        effects: effects,
        now: now
      })

    committed
  end

  test "Store propagates backend init error cleanly" do
    Process.flag(:trap_exit, true)
    assert {:error, :backend_init_failed} = Store.start_link(backend: FailingBackend)
  end

  test "recover/2 retires stale running/pending effects, settles orphaned entities, enqueues single continue, and is idempotent" do
    {:ok, store} = Store.start_link()
    {:ok, _} = Registry.register(T3Code.RuntimeRegistry, {:test, :dummy}, nil)
    pubsub = :"pubsub_rec_#{System.unique_integer([:positive])}"
    {:ok, _} = Registry.start_link(keys: :duplicate, name: pubsub)
    sink = EventSink.new(store: store, pubsub: pubsub)

    seed_orphaned_thread(store, "thr_rec_1")

    # Claim the steer effect to simulate a dead worker holding a stale :running lease
    stale_eff = Store.claim_next_effect(store, "dead_worker_1", lane: :turns)
    assert stale_eff.request.type == :"provider-turn.steer"
    assert stale_eff.status == :running

    {:ok, result1} =
      ProviderRuntimeRecoveryService.recover(%{store: store, event_sink: sink},
        recovery_epoch: "boot_1"
      )

    assert length(result1.retired_effect_ids) == 2
    assert stale_eff.id in result1.retired_effect_ids
    assert result1.recovered_thread_ids == ["thr_rec_1"]
    assert result1.enqueued_continue_thread_ids == ["thr_rec_1"]

    # Stale running effect is failed; pending lost turn.start is cancelled
    assert Store.get_effect(store, stale_eff.id).status == :failed
    pending_effects = Store.list_effects(store, thread_id: "thr_rec_1", status: :pending)
    assert length(pending_effects) == 1
    assert hd(pending_effects).request.type == :"provider-runtime.continue"

    proj = Store.get_projection(store, "thr_rec_1")
    run1 = Enum.find(proj.runs, &(&1.id == "run_thr_rec_1_1"))
    run2 = Enum.find(proj.runs, &(&1.id == "run_thr_rec_1_2"))
    assert run1.status == :interrupted
    assert run2.status == :queued

    assert Enum.find(proj.attempts, &(&1.id == "att_thr_rec_1_1")).status == :interrupted
    assert Enum.find(proj.provider_turns, &(&1.id == "ptrn_thr_rec_1_1")).status == :interrupted

    ps = Enum.find(proj.provider_sessions, &(&1.id == "pses_thr_rec_1"))
    assert ps.status == :closed
    assert not is_nil(ps.detached_at)

    req = Enum.find(proj.runtime_requests, &(&1.id == "rreq_thr_rec_1_1"))
    assert req.status == :cancelled
    assert match?({:not_resumable, _}, req.response_capability)

    assert Enum.find(proj.nodes, &(&1.id == "nod_thr_rec_1_1")).status == :interrupted
    assert Enum.find(proj.subagents, &(&1.id == "sub_thr_rec_1_1")).status == :interrupted
    assert Enum.find(proj.turn_items, &(&1.id == "itm_thr_rec_1_1")).status == :interrupted
    assert Enum.find(proj.messages, &(&1.id == "msg_a_thr_rec_1_1")).streaming == false

    # Calling recover/2 a second time (with or without same epoch) is 100% idempotent
    events_before = Store.list_events(store, thread_id: "thr_rec_1")
    effects_before = Store.list_effects(store, thread_id: "thr_rec_1")

    {:ok, result2} =
      ProviderRuntimeRecoveryService.recover(%{store: store, event_sink: sink},
        recovery_epoch: "boot_2"
      )

    assert result2 == %{
             retired_effect_ids: [],
             recovered_thread_ids: [],
             enqueued_continue_thread_ids: []
           }

    assert Store.list_events(store, thread_id: "thr_rec_1") == events_before
    assert Store.list_effects(store, thread_id: "thr_rec_1") == effects_before
  end

  test "recover/2 preserves pending checkpoint.capture and does not enqueue continue for held/archived/deleted/usage-limited queues" do
    {:ok, store} = Store.start_link()
    pubsub = :"pubsub_rec_guards_#{System.unique_integer([:positive])}"
    {:ok, _} = Registry.start_link(keys: :duplicate, name: pubsub)
    sink = EventSink.new(store: store, pubsub: pubsub)
    now = DateTime.utc_now()

    # 1. Thread with completed run + pending checkpoint.capture + queued run
    thread_cp = base_thread("thr_cp")
    msg_cp_1 = %ConversationMessage{id: "m_cp_1", thread_id: "thr_cp", role: :user, text: "1"}
    msg_cp_2 = %ConversationMessage{id: "m_cp_2", thread_id: "thr_cp", role: :user, text: "2"}

    run_cp_1 = %Run{
      id: "run_cp_1",
      thread_id: "thr_cp",
      ordinal: 1,
      provider_instance_id: "inst_rec",
      model_selection: thread_cp.model_selection,
      user_message_id: "m_cp_1",
      status: :completed,
      checkpoint_pending: true,
      started_at: now,
      completed_at: now
    }

    run_cp_2 = %Run{
      id: "run_cp_2",
      thread_id: "thr_cp",
      ordinal: 2,
      provider_instance_id: "inst_rec",
      model_selection: thread_cp.model_selection,
      user_message_id: "m_cp_2",
      status: :queued,
      queue_position: 1,
      requested_at: now
    }

    {:ok, _} =
      Store.commit(store, %{
        thread_id: "thr_cp",
        events: [
          %DomainEvent{type: :"thread.created", thread_id: "thr_cp", payload: thread_cp},
          %DomainEvent{type: :"message.updated", thread_id: "thr_cp", payload: msg_cp_1},
          %DomainEvent{type: :"message.updated", thread_id: "thr_cp", payload: msg_cp_2},
          %DomainEvent{
            type: :"run.created",
            thread_id: "thr_cp",
            run_id: "run_cp_1",
            payload: run_cp_1
          },
          %DomainEvent{
            type: :"run.created",
            thread_id: "thr_cp",
            run_id: "run_cp_2",
            payload: run_cp_2
          }
        ],
        effects: [
          %{
            thread_id: "thr_cp",
            request: %{type: :"checkpoint.capture", run_id: "run_cp_1", scope_id: "cscp_1"}
          }
        ]
      })

    # 2. Thread with held queue
    seed_orphaned_thread(store, "thr_held", queue_held: true, effects: [])

    # 3. Archived thread and deleted thread
    seed_orphaned_thread(store, "thr_arch", archived_at: now, effects: [])
    seed_orphaned_thread(store, "thr_del", deleted_at: now, effects: [])

    # 4. Usage-limit held thread
    thread_ul = base_thread("thr_ul")
    msg_ul_1 = %ConversationMessage{id: "m_ul_1", thread_id: "thr_ul", role: :user, text: "1"}
    msg_ul_2 = %ConversationMessage{id: "m_ul_2", thread_id: "thr_ul", role: :user, text: "2"}

    run_ul_1 = %Run{
      id: "run_ul_1",
      thread_id: "thr_ul",
      ordinal: 1,
      provider_instance_id: "inst_rec",
      model_selection: thread_ul.model_selection,
      user_message_id: "m_ul_1",
      status: :failed,
      failure: Failure.new(class: :usage_limit, message: "Rate limit exceeded"),
      started_at: now,
      completed_at: now
    }

    run_ul_2 = %Run{
      id: "run_ul_2",
      thread_id: "thr_ul",
      ordinal: 2,
      provider_instance_id: "inst_rec",
      model_selection: thread_ul.model_selection,
      user_message_id: "m_ul_2",
      status: :queued,
      queue_position: 1,
      requested_at: now
    }

    {:ok, _} =
      Store.commit(store, %{
        thread_id: "thr_ul",
        events: [
          %DomainEvent{type: :"thread.created", thread_id: "thr_ul", payload: thread_ul},
          %DomainEvent{type: :"message.updated", thread_id: "thr_ul", payload: msg_ul_1},
          %DomainEvent{type: :"message.updated", thread_id: "thr_ul", payload: msg_ul_2},
          %DomainEvent{
            type: :"run.created",
            thread_id: "thr_ul",
            run_id: "run_ul_1",
            payload: run_ul_1
          },
          %DomainEvent{
            type: :"run.created",
            thread_id: "thr_ul",
            run_id: "run_ul_2",
            payload: run_ul_2
          }
        ]
      })

    {:ok, res} = ProviderRuntimeRecoveryService.recover(%{store: store, event_sink: sink})

    # Pending checkpoint.capture preserved!
    cp_effects = Store.list_effects(store, thread_id: "thr_cp", status: :pending)
    assert length(cp_effects) == 1
    assert hd(cp_effects).request.type == :"checkpoint.capture"

    assert Enum.find(Store.get_projection(store, "thr_cp").runs, &(&1.id == "run_cp_1")).checkpoint_pending

    # Held queue recovered orphaned run 1, did not enqueue continue
    assert "thr_held" in res.recovered_thread_ids
    refute "thr_held" in res.enqueued_continue_thread_ids

    # Archived, deleted, and usage-limited did not enqueue continue
    refute "thr_arch" in res.recovered_thread_ids
    refute "thr_del" in res.recovered_thread_ids
    refute "thr_ul" in res.enqueued_continue_thread_ids
  end

  test "execute_continue/3 promotes exactly one unheld queued run and integrates with Runtime" do
    caps =
      Capabilities.new(
        turns: [supports_interrupt: true, supports_queued_messages: true],
        checkpointing: [app_can_checkpoint_filesystem: true]
      )

    adapter_cfg = %{
      instance_id: "prov-cont",
      driver: :codex,
      capabilities: caps,
      default_behavior: :echo
    }

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        auto_run_workers: false
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cont")

    # Simulate an orphaned starting run + two queued runs persisted in the store
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Interrupted 1")

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued 2",
        dispatch_mode: %{type: :queue_after_active}
      )

    {:ok, %{result: %{run_id: r3, status: :queued}}} =
      AdapterHarness.send_message(rt, thread_id, "Queued 3",
        dispatch_mode: %{type: :queue_after_active}
      )

    # Recover via Runtime.recover/2
    {:ok, rec} = Runtime.recover(rt)
    assert thread_id in rec.recovered_thread_ids
    assert thread_id in rec.enqueued_continue_thread_ids

    proj1 = Runtime.get_projection(rt, thread_id)
    assert Enum.find(proj1.runs, &(&1.id == r1)).status == :interrupted
    assert Enum.find(proj1.runs, &(&1.id == r2)).status == :queued
    assert Enum.find(proj1.runs, &(&1.id == r3)).status == :queued

    # Execute the continue effect via ProviderRuntimeRecoveryService.execute_continue/3
    exec =
      EffectExecutor.new(
        store: rt.store,
        event_sink: rt.event_sink,
        session_manager: rt.session_manager,
        orchestrator: rt.orchestrator
      )

    assert :ok =
             ProviderRuntimeRecoveryService.execute_continue(exec, thread_id, %{
               type: :"provider-runtime.continue",
               reason: :runtime_recovery
             })

    # Calling execute_continue/3 again while r2 is :starting is a safe no-op (no duplicate start)
    assert :ok =
             ProviderRuntimeRecoveryService.execute_continue(exec, thread_id, %{
               type: :"provider-runtime.continue",
               reason: :runtime_recovery
             })

    proj2 = Runtime.get_projection(rt, thread_id)
    assert Enum.find(proj2.runs, &(&1.id == r2)).status == :starting
    assert Enum.find(proj2.runs, &(&1.id == r3)).status == :queued

    # Succeed the pending continue effect (simulating EffectWorker) and drain turn + checkpoint + queued r3
    [cont_eff] =
      Store.list_effects(rt.store, thread_id: thread_id, status: :pending)
      |> Enum.filter(&(&1.request.type == :"provider-runtime.continue"))

    claimed = Store.claim_next_effect(rt.store, "w_test", lane: :turns)
    assert claimed.id == cont_eff.id
    assert Store.succeed_effect(rt.store, claimed.id, "w_test")

    # Drain r2 turn -> r2 checkpoint -> r3 turn, then drain r3's post-turn checkpoint
    _ =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        _ = Runtime.drain_effects(rt)
        r2_run = Enum.find(p.runs, &(&1.id == r2))
        r3_run = Enum.find(p.runs, &(&1.id == r3))

        r2_run.status == :completed and r3_run.status == :completed and
          not r3_run.checkpoint_pending
      end)

    final_proj = Runtime.get_projection(rt, thread_id)

    assert Enum.find(final_proj.runs, &(&1.id == r1)).status == :interrupted
    assert Enum.count(final_proj.messages, &(&1.role == :assistant)) == 2
    assert EffectWorker.run_once(rt.workers.turns) == false
  end
end
