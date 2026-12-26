defmodule T3Code.SqliteStoreBackendTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.Capabilities
  alias T3Code.Contracts.Domain.{AppThread, DomainEvent}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection

  alias T3Code.Orchestration.{
    EffectExecutor,
    ProviderRuntimeRecoveryService,
    Runtime,
    Store
  }

  alias T3Code.ProviderTesting.{AdapterHarness, ScriptedAdapter}
  alias T3Code.SqliteStoreBackend

  defp temp_db_path(name) do
    dir =
      Path.join([
        System.tmp_dir!(),
        "t3_code_sqlite_test_#{System.unique_integer([:positive])}"
      ])

    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    Path.join(dir, "#{name}.sqlite3")
  end

  test "supports :memory: and persists atomic commits with duplicate receipt idempotency" do
    {:ok, store} = Store.start_link(backend: SqliteStoreBackend, backend_opts: [path: ":memory:"])
    on_exit(fn -> if Process.alive?(store), do: GenServer.stop(store) end)

    now = DateTime.utc_now()

    thread = %AppThread{
      id: "thr_mem_1",
      project_id: "prj_1",
      title: "SQLite Memory",
      provider_instance_id: "inst_1",
      model_selection: ModelSelection.new("inst_1", "m1"),
      created_at: now,
      updated_at: now
    }

    input = %{
      command_id: "cmd_create_1",
      command_type: :"thread.create",
      thread_id: "thr_mem_1",
      events: [%DomainEvent{type: :"thread.created", thread_id: "thr_mem_1", payload: thread}],
      effects: [
        %{thread_id: "thr_mem_1", request: %{type: :"provider-turn.start", run_id: "run_1"}}
      ],
      result: %{thread_id: "thr_mem_1"},
      now: now
    }

    assert {:ok, res1} = Store.commit(store, input)
    assert length(res1.stored_events) == 1
    assert length(res1.effects) == 1
    assert res1.projection.thread.title == "SQLite Memory"
    assert res1.receipt.command_id == "cmd_create_1"

    # Duplicate command_id returns {:duplicate, receipt} without adding events or effects
    assert {:duplicate, dup_receipt} = Store.commit(store, input)
    assert dup_receipt == res1.receipt
    assert length(Store.list_events(store)) == 1
    assert length(Store.list_effects(store)) == 1
    assert Store.get_receipt(store, "cmd_create_1") == res1.receipt
  end

  test "enforces bounded replay window while keeping projections intact across reopen" do
    db_path = temp_db_path("replay")

    {:ok, store1} =
      Store.start_link(
        backend: SqliteStoreBackend,
        backend_opts: [path: db_path, replay_window: 5]
      )

    now = DateTime.utc_now()

    thread = %AppThread{
      id: "thr_win",
      project_id: "prj_1",
      title: "Initial",
      provider_instance_id: "inst_1",
      model_selection: ModelSelection.new("inst_1", "m1"),
      created_at: now,
      updated_at: now
    }

    {:ok, _} =
      Store.commit(store1, %{
        thread_id: "thr_win",
        events: [%DomainEvent{type: :"thread.created", thread_id: "thr_win", payload: thread}]
      })

    for i <- 1..8 do
      {:ok, _} =
        Store.commit(store1, %{
          thread_id: "thr_win",
          events: [
            %DomainEvent{
              type: :"thread.updated",
              thread_id: "thr_win",
              payload: %{title: "Title #{i}"}
            }
          ]
        })
    end

    events1 = Store.list_events(store1)
    assert Enum.map(events1, & &1.sequence) == [5, 6, 7, 8, 9]
    assert Store.get_projection(store1, "thr_win").thread.title == "Title 8"

    GenServer.stop(store1)

    {:ok, store2} =
      Store.start_link(
        backend: SqliteStoreBackend,
        backend_opts: [path: db_path, replay_window: 5]
      )

    on_exit(fn -> if Process.alive?(store2), do: GenServer.stop(store2) end)

    events2 = Store.list_events(store2)
    assert Enum.map(events2, & &1.sequence) == [5, 6, 7, 8, 9]
    assert Store.list_events(store2, after_sequence: 7) |> Enum.map(& &1.sequence) == [8, 9]
    assert Store.get_projection(store2, "thr_win").thread.title == "Title 8"
  end

  test "enforces 4-lane outbox claiming, lease fencing, retry, cancel, and prune" do
    db_path = temp_db_path("outbox")
    {:ok, store} = Store.start_link(backend: SqliteStoreBackend, backend_opts: [path: db_path])
    on_exit(fn -> if Process.alive?(store), do: GenServer.stop(store) end)

    {:ok, _} =
      Store.commit(store, %{
        thread_id: "thr_ob",
        effects: [
          %{
            thread_id: "thr_ob",
            request: %{
              type: :"provider-turn.steer",
              provider_session_id: "ps_1",
              provider_thread_id: "pt_1",
              provider_turn_id: "ptrn_1",
              message_id: "msg_1"
            }
          },
          %{
            thread_id: "thr_ob",
            request: %{
              type: :"provider-turn.interrupt",
              provider_session_id: "ps_1",
              provider_thread_id: "pt_1",
              provider_turn_id: "ptrn_1"
            }
          },
          %{
            thread_id: "thr_ob",
            request: %{type: :"checkpoint.capture", run_id: "run_1", scope_id: "sc_1"}
          },
          %{
            thread_id: "thr_ob",
            request: %{type: :"thread-title.generate", kind: %{type: :initial}}
          }
        ]
      })

    # Titles lane is independent
    title_eff = Store.claim_next_effect(store, "w_title", lane: :titles)
    assert title_eff.request.type == :"thread-title.generate"

    # Turns lane claims steer; housekeeping checkpoint is blocked behind turns
    steer_eff = Store.claim_next_effect(store, "w_turns", lane: :turns)
    assert steer_eff.request.type == :"provider-turn.steer"
    assert Store.claim_next_effect(store, "w_hk", lane: :housekeeping) == nil

    # Control interrupt overtakes running steer
    intr_eff = Store.claim_next_effect(store, "w_ctrl", lane: :control)
    assert intr_eff.request.type == :"provider-turn.interrupt"

    # Lease fencing rejects mismatched worker_id
    assert Store.succeed_effect(store, intr_eff.id, "wrong_worker") == false
    assert Store.retry_effect(store, intr_eff.id, "wrong_worker", "err", 0) == false
    assert Store.fail_effect(store, intr_eff.id, "wrong_worker", "err") == false

    # Retry with 0ms delay releases lease back to :pending
    assert Store.retry_effect(store, intr_eff.id, "w_ctrl", "transient", 0) == true
    assert Store.get_effect(store, intr_eff.id).status == :pending

    # Re-claim and succeed
    intr_eff2 = Store.claim_next_effect(store, "w_ctrl_2", lane: :control)
    assert intr_eff2.id == intr_eff.id
    assert intr_eff2.attempt_count == 2
    assert Store.succeed_effect(store, intr_eff2.id, "w_ctrl_2") == true
    assert Store.succeed_effect(store, title_eff.id, "w_title") == true
    assert Store.fail_effect(store, steer_eff.id, "w_turns", "fatal") == true

    # Cancel remaining pending checkpoint effect
    assert [_cp_id] =
             Store.cancel_unsettled_effects(store, "thr_ob", types: [:"checkpoint.capture"])

    # Prune all 4 settled effects
    assert Store.prune_settled_effects(store) == 4
    assert Store.list_effects(store) == []
  end

  test "returns error on invalid SQLite parent path" do
    Process.flag(:trap_exit, true)
    blocker = temp_db_path("blocker_file")
    File.write!(blocker, "not a directory")
    invalid_db = Path.join(blocker, "nested.sqlite3")

    assert {:error, _reason} =
             Store.start_link(backend: SqliteStoreBackend, backend_opts: [path: invalid_db])
  end

  test "survives forced runtime stop and restart against the same SQLite file, recovers idempotently, and continues queued run once" do
    db_path = temp_db_path("runtime_restart")

    caps =
      Capabilities.new(
        turns: [supports_interrupt: true, supports_queued_messages: true],
        checkpointing: [app_can_checkpoint_filesystem: true]
      )

    adapter_cfg = %{
      instance_id: "prov-sqlite",
      driver: :codex,
      capabilities: caps,
      default_behavior: :echo
    }

    # --- Process 1: start runtime, create thread, start run 1, queue run 2, then stop ---
    {:ok, rt1} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        auto_run_workers: false,
        store_backend: SqliteStoreBackend,
        store_backend_opts: [path: db_path]
      )

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt1, provider_instance_id: "prov-sqlite")

    {:ok, %{result: %{run_id: r1}, receipt: r1_receipt}} =
      AdapterHarness.send_message(rt1, thread_id, "First message before crash",
        command_id: "cmd_msg_1"
      )

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt1, thread_id, "Queued message survives restart",
        command_id: "cmd_msg_2",
        dispatch_mode: %{type: :queue_after_active}
      )

    # Simulate dead worker having claimed provider-turn.start before crash
    stale_start = Store.claim_next_effect(rt1.store, "dead_turns_worker", lane: :turns)
    assert stale_start.request.type == :"provider-turn.start"
    assert stale_start.status == :running

    # Force stop runtime 1
    :ok = Runtime.stop(rt1)

    # --- Process 2: fresh runtime against the exact same SQLite file ---
    {:ok, rt2} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        auto_run_workers: false,
        store_backend: SqliteStoreBackend,
        store_backend_opts: [path: db_path]
      )

    on_exit(fn -> Runtime.stop(rt2) end)

    # Verify projections, receipts, and outbox survived intact
    proj_before = Runtime.get_projection(rt2, thread_id)
    assert proj_before != nil
    assert Enum.find(proj_before.runs, &(&1.id == r1)).status == :starting
    assert Enum.find(proj_before.runs, &(&1.id == r2)).status == :queued
    assert Store.get_receipt(rt2.store, "cmd_msg_1").command_id == r1_receipt.command_id

    # Duplicate command dispatch against reopened runtime is idempotent
    {:ok, %{duplicate: true, receipt: dup_rec}} =
      AdapterHarness.send_message(rt2, thread_id, "First message before crash",
        command_id: "cmd_msg_1"
      )

    assert dup_rec.command_id == "cmd_msg_1"

    # Run Runtime.recover/2
    {:ok, rec1} = Runtime.recover(rt2)
    assert stale_start.id in rec1.retired_effect_ids
    assert rec1.recovered_thread_ids == [thread_id]
    assert rec1.enqueued_continue_thread_ids == [thread_id]

    assert Store.get_effect(rt2.store, stale_start.id).status == :failed
    proj_rec = Runtime.get_projection(rt2, thread_id)
    assert Enum.find(proj_rec.runs, &(&1.id == r1)).status == :interrupted
    assert Enum.find(proj_rec.runs, &(&1.id == r2)).status == :queued

    # Single provider-runtime.continue pending
    pending = Store.list_effects(rt2.store, thread_id: thread_id, status: :pending)
    assert length(pending) == 1
    [cont_eff] = pending
    assert cont_eff.request.type == :"provider-runtime.continue"

    # Repeated Runtime.recover/2 is 100% idempotent
    events_snapshot = Runtime.list_events(rt2, thread_id: thread_id)
    effects_snapshot = Runtime.list_effects(rt2, thread_id: thread_id)

    {:ok, rec2} = Runtime.recover(rt2)

    assert rec2 == %{
             retired_effect_ids: [],
             recovered_thread_ids: [],
             enqueued_continue_thread_ids: []
           }

    assert Runtime.list_events(rt2, thread_id: thread_id) == events_snapshot
    assert Runtime.list_effects(rt2, thread_id: thread_id) == effects_snapshot

    # Execute provider-runtime.continue via execute_continue/3 (and verify no duplicate on repeat)
    exec =
      EffectExecutor.new(
        store: rt2.store,
        event_sink: rt2.event_sink,
        session_manager: rt2.session_manager,
        orchestrator: rt2.orchestrator
      )

    claimed_cont = Store.claim_next_effect(rt2.store, "w_turns_2", lane: :turns)
    assert claimed_cont.id == cont_eff.id

    assert :ok =
             ProviderRuntimeRecoveryService.execute_continue(
               exec,
               thread_id,
               claimed_cont.request
             )

    assert :ok =
             ProviderRuntimeRecoveryService.execute_continue(
               exec,
               thread_id,
               claimed_cont.request
             )

    assert Store.succeed_effect(rt2.store, claimed_cont.id, "w_turns_2")

    # Exactly one provider-turn.start was enqueued for r2
    r2_starts =
      Store.list_effects(rt2.store, thread_id: thread_id, status: :pending)
      |> Enum.filter(&(&1.request.type == :"provider-turn.start"))

    assert length(r2_starts) == 1
    assert hd(r2_starts).request.run_id == r2

    # Drain rt2 until r2 and its post-turn checkpoint finish
    _ =
      AdapterHarness.wait_for_projection(rt2, thread_id, fn p ->
        _ = Runtime.drain_effects(rt2)
        run2 = Enum.find(p.runs, &(&1.id == r2))
        run2.status == :completed and not run2.checkpoint_pending
      end)

    final_proj = Runtime.get_projection(rt2, thread_id)
    assert Enum.find(final_proj.runs, &(&1.id == r1)).status == :interrupted
    assert Enum.find(final_proj.runs, &(&1.id == r2)).status == :completed

    assert Enum.count(
             final_proj.messages,
             &(&1.role == :assistant and &1.text =~ "Queued message survives restart")
           ) == 1
  end

  test "live EffectWorker :turns lane executes provider-runtime.continue through EffectExecutor after restart" do
    db_path = temp_db_path("runtime_restart_live_worker")

    caps =
      Capabilities.new(
        turns: [supports_interrupt: true, supports_queued_messages: true],
        checkpointing: [app_can_checkpoint_filesystem: true]
      )

    adapter_cfg = %{
      instance_id: "prov-sqlite-live",
      driver: :codex,
      capabilities: caps,
      default_behavior: :echo
    }

    {:ok, rt1} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        auto_run_workers: false,
        store_backend: SqliteStoreBackend,
        store_backend_opts: [path: db_path]
      )

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt1, provider_instance_id: "prov-sqlite-live")

    {:ok, %{result: %{run_id: r1}}} =
      AdapterHarness.send_message(rt1, thread_id, "In-flight turn before crash",
        command_id: "cmd_live_1"
      )

    {:ok, %{result: %{run_id: r2, status: :queued}}} =
      AdapterHarness.send_message(rt1, thread_id, "Live worker continuation turn",
        command_id: "cmd_live_2",
        dispatch_mode: %{type: :queue_after_active}
      )

    stale_start = Store.claim_next_effect(rt1.store, "dead_turns_worker", lane: :turns)
    assert stale_start.request.type == :"provider-turn.start"
    :ok = Runtime.stop(rt1)

    {:ok, rt2} =
      AdapterHarness.start(
        adapters: [{ScriptedAdapter, adapter_cfg}],
        auto_run_workers: true,
        store_backend: SqliteStoreBackend,
        store_backend_opts: [path: db_path]
      )

    on_exit(fn -> Runtime.stop(rt2) end)

    {:ok, rec} = Runtime.recover(rt2)
    assert rec.recovered_thread_ids == [thread_id]
    assert rec.enqueued_continue_thread_ids == [thread_id]

    final_proj =
      AdapterHarness.wait_for_projection(rt2, thread_id, fn p ->
        run2 = Enum.find(p.runs, &(&1.id == r2))
        run2 != nil and run2.status == :completed and not run2.checkpoint_pending
      end)

    assert Enum.find(final_proj.runs, &(&1.id == r1)).status == :interrupted
    assert Enum.find(final_proj.runs, &(&1.id == r2)).status == :completed

    cont_effects =
      Store.list_effects(rt2.store, thread_id: thread_id)
      |> Enum.filter(&(&1.request.type == :"provider-runtime.continue"))

    assert length(cont_effects) == 1
    assert hd(cont_effects).status == :completed

    assert Enum.count(
             final_proj.messages,
             &(&1.role == :assistant and &1.text =~ "Live worker continuation turn")
           ) == 1
  end
end
