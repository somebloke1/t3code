defmodule T3Code.Orchestration.RuntimeWiringTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.Domain.{
    DomainEvent,
    ProviderThread,
    ProviderTurn,
    Run,
    RunAttempt,
    ThreadProjection
  }

  alias T3Code.Contracts.Ids
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.{CohortManager, DelegatedTaskCohorts, EventSink, Runtime}
  alias T3Code.ProviderTesting.ScriptedAdapter

  defp start_runtime(opts) do
    adapter_cfg = %{instance_id: "prov-wire", driver: :scripted}

    base_opts = [
      adapters: [{ScriptedAdapter, adapter_cfg}],
      capture_checkpoints: false,
      auto_run_workers: false
    ]

    {:ok, rt} = Runtime.start_link(Keyword.merge(base_opts, opts))
    on_exit(fn -> Runtime.stop(rt) end)
    rt
  end

  defp create_thread!(rt, runtime_mode \\ :auto_accept_edits) do
    {:ok, %{result: %{thread_id: tid}}} =
      Runtime.dispatch(rt, %{
        type: :"thread.create",
        project_id: "proj-wire",
        provider_instance_id: "prov-wire",
        title: "Wired Thread",
        runtime_mode: runtime_mode
      })

    tid
  end

  defp seed_completed_run!(rt, thread_id, run_id, completed_at, used_tokens, max_tokens) do
    started_at = DateTime.add(completed_at, -10, :second)
    pt_id = "pthr_#{run_id}"
    node_id = "node_#{run_id}"
    attempt_id = "att_#{run_id}"
    turn_id = "pturn_#{run_id}"
    sel = %ModelSelection{instance_id: "prov-wire", model: "default"}

    {:ok, _} =
      EventSink.write(rt.event_sink, %{
        events: [
          %DomainEvent{
            id: Ids.new("evt"),
            type: :"provider-thread.updated",
            thread_id: thread_id,
            occurred_at: started_at,
            payload: %ProviderThread{
              id: pt_id,
              provider_instance_id: "prov-wire",
              driver: :scripted,
              app_thread_id: thread_id,
              status: :active
            }
          },
          %DomainEvent{
            id: Ids.new("evt"),
            type: :"run.created",
            thread_id: thread_id,
            run_id: run_id,
            occurred_at: started_at,
            payload: %Run{
              id: run_id,
              thread_id: thread_id,
              ordinal: 1,
              provider_instance_id: "prov-wire",
              model_selection: sel,
              user_message_id: "msg_#{run_id}",
              provider_thread_id: pt_id,
              root_node_id: node_id,
              active_attempt_id: attempt_id,
              status: :running,
              requested_at: started_at,
              started_at: started_at
            }
          },
          %DomainEvent{
            id: Ids.new("evt"),
            type: :"run-attempt.created",
            thread_id: thread_id,
            run_id: run_id,
            occurred_at: started_at,
            payload: %RunAttempt{
              id: attempt_id,
              run_id: run_id,
              attempt_ordinal: 1,
              root_node_id: node_id,
              provider_instance_id: "prov-wire",
              provider_thread_id: pt_id,
              provider_turn_id: turn_id,
              status: :completed,
              started_at: started_at,
              completed_at: completed_at
            }
          },
          %DomainEvent{
            id: Ids.new("evt"),
            type: :"provider-turn.updated",
            thread_id: thread_id,
            run_id: run_id,
            occurred_at: DateTime.add(completed_at, -1, :second),
            payload: %ProviderTurn{
              id: turn_id,
              provider_thread_id: pt_id,
              node_id: node_id,
              ordinal: 1,
              run_attempt_id: attempt_id,
              status: :completed,
              started_at: started_at,
              completed_at: completed_at,
              model: "default",
              token_usage: %{used_tokens: used_tokens, max_tokens: max_tokens}
            }
          },
          %DomainEvent{
            id: Ids.new("evt"),
            type: :"run.updated",
            thread_id: thread_id,
            run_id: run_id,
            occurred_at: completed_at,
            payload: %Run{
              id: run_id,
              thread_id: thread_id,
              ordinal: 1,
              provider_instance_id: "prov-wire",
              model_selection: sel,
              user_message_id: "msg_#{run_id}",
              provider_thread_id: pt_id,
              root_node_id: node_id,
              active_attempt_id: attempt_id,
              status: :completed,
              requested_at: started_at,
              started_at: started_at,
              completed_at: completed_at,
              checkpoint_pending: false
            }
          }
        ]
      })
  end

  test "CohortManager supervised in Runtime inherits parent mode, denies escalation, broadcasts wake, and replays exactly" do
    rt = start_runtime(compaction_sweep_interval_ms: :disabled)
    parent_id = create_thread!(rt, :auto_accept_edits)
    {:ok, _} = Runtime.subscribe(rt, parent_id)
    t0 = ~U[2026-12-25 18:00:00Z]

    # Escalation beyond live parent thread runtime_mode (:auto_accept_edits) is denied automatically
    assert {:error, :runtime_mode_escalation_denied} =
             Runtime.dispatch_cohort(
               rt,
               %{
                 type: :create_cohort,
                 cohort_id: "c-bad",
                 parent_thread_id: parent_id,
                 child_ids: ["x1"],
                 child_runtime_mode: :full_access
               },
               now: t0
             )

    # Inherited mode steps down to supported child mode (:approval_required)
    assert {:ok, %{cohort: created, events: [ev_create]}} =
             Runtime.dispatch_cohort(
               rt,
               %{
                 type: :create_cohort,
                 cohort_id: "c-1",
                 parent_thread_id: parent_id,
                 child_ids: ["a", "b"],
                 wake_policy: :all_settled,
                 child_runtime_mode: :inherit,
                 supported_runtime_modes: [:approval_required]
               },
               now: t0
             )

    assert created.parent_runtime_mode == :auto_accept_edits
    assert created.children["a"].runtime_mode == :approval_required
    assert_receive {:t3_delegated_cohort_event, ^ev_create}

    assert {:ok, %{events: [ev_sa]}} =
             Runtime.dispatch_cohort(
               rt,
               %{type: :record_child_started, cohort_id: "c-1", child_id: "a"},
               now: DateTime.add(t0, 1)
             )

    assert_receive {:t3_delegated_cohort_event, ^ev_sa}

    assert {:ok, %{events: [ev_ca]}} =
             Runtime.dispatch_cohort(
               rt,
               %{
                 type: :record_child_terminal,
                 cohort_id: "c-1",
                 child_id: "a",
                 status: :completed,
                 result: "ok"
               },
               now: DateTime.add(t0, 2)
             )

    assert_receive {:t3_delegated_cohort_event, ^ev_ca}
    refute_receive {:t3_delegated_cohort_event, %{type: :"delegated_task.parent.woken"}}, 25

    assert {:ok, %{cohort: settled, events: [ev_cb, ev_wake]}} =
             Runtime.dispatch_cohort(
               rt,
               %{
                 type: :record_child_terminal,
                 cohort_id: "c-1",
                 child_id: "b",
                 status: :cancelled
               },
               now: DateTime.add(t0, 3)
             )

    assert ev_cb.type == :"delegated_task.child.cancelled"
    assert ev_wake.type == :"delegated_task.parent.woken"
    assert_receive {:t3_delegated_cohort_event, ^ev_cb}
    assert_receive {:t3_delegated_cohort_event, ^ev_wake}

    # Duplicate terminal is idempotent
    assert {:ok, %{events: []}} =
             Runtime.dispatch_cohort(
               rt,
               %{
                 type: :record_child_terminal,
                 cohort_id: "c-1",
                 child_id: "b",
                 status: :completed
               },
               now: DateTime.add(t0, 4)
             )

    assert Runtime.get_cohort(rt, "c-1") == settled
    assert [settled] == Runtime.list_cohorts(rt, parent_thread_id: parent_id)

    recorded = CohortManager.events(rt.cohort_manager, cohort_id: "c-1")
    replayed = DelegatedTaskCohorts.replay(recorded)
    assert DelegatedTaskCohorts.get_cohort(replayed, "c-1") == settled
  end

  test "CompactionScheduler triggers background compaction on completed run and invalidates on subsequent model switch" do
    rt = start_runtime(compaction_sweep_interval_ms: :disabled)
    tid = create_thread!(rt)
    {:ok, _} = Runtime.subscribe(rt, tid)

    completed_at = ~U[2026-12-25 18:10:00Z]
    seed_completed_run!(rt, tid, "run-bg-1", completed_at, 75_000, 100_000)

    assert_receive {:t3_compaction_prepared,
                    %{kind: :background, source: %{app_thread_id: ^tid}}},
                   1_000

    assert %{kind: :background} = Runtime.get_prepared_compaction(rt, tid)

    # Emit thread.updated with new model_selection -> scheduler must invalidate prepared compaction automatically
    {:ok, _} =
      EventSink.write(rt.event_sink, %{
        events: [
          %DomainEvent{
            id: Ids.new("evt"),
            type: :"thread.updated",
            thread_id: tid,
            occurred_at: DateTime.add(completed_at, 5, :second),
            payload: %{
              model_selection: %ModelSelection{instance_id: "prov-wire", model: "other-model"}
            }
          }
        ]
      })

    assert_receive {:t3_compaction_invalidated,
                    %{thread_id: ^tid, event_type: :"thread.updated"}},
                   1_000

    assert is_nil(Runtime.get_prepared_compaction(rt, tid))
    assert Runtime.compaction_status(rt).invalidated_count >= 1
  end

  test "CompactionScheduler run_compaction_sweep picks eligible idle thread and ignores archived thread" do
    rt = start_runtime(compaction_sweep_interval_ms: :disabled)
    eligible_tid = create_thread!(rt)
    archived_tid = create_thread!(rt)
    completed_at = ~U[2026-12-25 17:00:00Z]

    # 120k/200k = 0.60 < 0.65 start_ratio, so background trigger does not fire early
    seed_completed_run!(rt, eligible_tid, "run-idle-1", completed_at, 120_000, 200_000)
    seed_completed_run!(rt, archived_tid, "run-idle-2", completed_at, 120_000, 200_000)

    # Archive second thread
    {:ok, _} =
      EventSink.write(rt.event_sink, %{
        events: [
          %DomainEvent{
            id: Ids.new("evt"),
            type: :"thread.updated",
            thread_id: archived_tid,
            occurred_at: DateTime.add(completed_at, 1, :second),
            payload: %{archived_at: DateTime.add(completed_at, 1, :second)}
          }
        ]
      })

    # Verify background compaction did not fire (0.60 < 0.65)
    assert is_nil(Runtime.get_prepared_compaction(rt, eligible_tid))

    # Inside idle window: completed_at + 3_600_000 - 120_000 .. completed_at + 3_600_000
    sweep_at = DateTime.add(completed_at, 3_540, :second)
    {:ok, plans} = Runtime.run_compaction_sweep(rt, sweep_at)

    assert Enum.map(plans, & &1.thread_id) == [eligible_tid]

    assert %{kind: :idle, thread_id: ^eligible_tid} =
             Runtime.get_prepared_compaction(rt, eligible_tid)

    assert is_nil(Runtime.get_prepared_compaction(rt, archived_tid))

    # Verify projection sanity check
    assert %ThreadProjection{runs: [%Run{status: :completed}]} =
             Runtime.get_projection(rt, eligible_tid)
  end

  test "CompactionScheduler periodic sweep timer fires automatically" do
    rt = start_runtime(compaction_sweep_interval_ms: 25)
    Process.sleep(80)
    status = Runtime.compaction_status(rt)
    assert status.sweep_count >= 1
    assert %DateTime{} = status.last_sweep_at
  end
end
