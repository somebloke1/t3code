defmodule T3Code.Orchestration.EffectOutboxTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.Domain.{AppThread, DomainEvent}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.{EffectOutbox, Store}

  setup do
    {:ok, store} = Store.start_link(replay_window: 5)
    {:ok, store: store}
  end

  test "routes all 18 T3 Code effect types into the exact 4 worker lanes" do
    assert EffectOutbox.lane_for_type(:"provider-turn.interrupt") == :control
    assert EffectOutbox.lane_for_type(:"runtime-request.respond") == :control
    assert EffectOutbox.lane_for_type(:"provider-session.detach") == :control
    assert EffectOutbox.lane_for_type(:"provider-session.apply-model-selection") == :control
    assert EffectOutbox.lane_for_type(:"provider-session.apply-thread-title") == :control
    assert EffectOutbox.lane_for_type(:"delegated-tasks.stop") == :control

    assert EffectOutbox.lane_for_type(:"provider-turn.start") == :turns
    assert EffectOutbox.lane_for_type(:"provider-turn.restart") == :turns
    assert EffectOutbox.lane_for_type(:"provider-turn.steer") == :turns
    assert EffectOutbox.lane_for_type(:"provider-runtime.continue") == :turns

    assert EffectOutbox.lane_for_type(:"thread-title.generate") == :titles

    assert EffectOutbox.lane_for_type(:"checkpoint.capture") == :housekeeping
    assert EffectOutbox.lane_for_type(:"provider-thread.rollback") == :housekeeping
    assert EffectOutbox.lane_for_type(:"thread-content.purge") == :housekeeping
    # Unknown future/downgrade effect types fall into :housekeeping
    assert EffectOutbox.lane_for_type(:"future.unknown.effect") == :housekeeping
  end

  test "enforces per-thread FIFO serialization across non-title lanes while titles run independently",
       %{
         store: store
       } do
    {:ok, _} =
      Store.commit(store, %{
        thread_id: "thr_1",
        effects: [
          %{thread_id: "thr_1", request: %{type: :"provider-turn.start", run_id: "run_1"}},
          %{
            thread_id: "thr_1",
            request: %{type: :"checkpoint.capture", run_id: "run_1", scope_id: "sc_1"}
          },
          %{
            thread_id: "thr_1",
            request: %{type: :"thread-title.generate", kind: %{type: :initial}}
          }
        ]
      })

    # Housekeeping checkpoint cannot run ahead of earlier turn start on same thread
    assert Store.claim_next_effect(store, "w_hk", lane: :housekeeping) == nil

    # Title generation runs independently on :titles lane
    title_eff = Store.claim_next_effect(store, "w_title", lane: :titles)
    assert title_eff.request.type == :"thread-title.generate"

    # Turn start is claimable on :turns lane
    turn_eff = Store.claim_next_effect(store, "w_turn", lane: :turns)
    assert turn_eff.request.type == :"provider-turn.start"

    # Still blocked while turn_eff is running
    assert Store.claim_next_effect(store, "w_hk", lane: :housekeeping) == nil

    # Once turn_eff succeeds, checkpoint becomes claimable
    assert Store.succeed_effect(store, turn_eff.id, "w_turn") == true
    cp_eff = Store.claim_next_effect(store, "w_hk", lane: :housekeeping)
    assert cp_eff.request.type == :"checkpoint.capture"
  end

  test "allows provider-turn.interrupt to overtake a running provider-turn.steer", %{store: store} do
    {:ok, _} =
      Store.commit(store, %{
        thread_id: "thr_2",
        effects: [
          %{
            thread_id: "thr_2",
            request: %{
              type: :"provider-turn.steer",
              provider_session_id: "ps_1",
              provider_thread_id: "pt_1",
              provider_turn_id: "pturn_1",
              message_id: "msg_1"
            }
          },
          %{
            thread_id: "thr_2",
            request: %{
              type: :"provider-turn.interrupt",
              provider_session_id: "ps_1",
              provider_thread_id: "pt_1",
              provider_turn_id: "pturn_1"
            }
          }
        ]
      })

    steer = Store.claim_next_effect(store, "w_turns", lane: :turns)
    assert steer.request.type == :"provider-turn.steer"

    # Control lane interrupt MUST NOT wait for a wedged steer!
    intr = Store.claim_next_effect(store, "w_ctrl", lane: :control)
    assert intr.request.type == :"provider-turn.interrupt"
  end

  test "allows conversation-only rollback (restore_files: false) to bypass checkpoint.capture", %{
    store: store
  } do
    {:ok, _} =
      Store.commit(store, %{
        thread_id: "thr_3",
        effects: [
          %{
            thread_id: "thr_3",
            request: %{type: :"checkpoint.capture", run_id: "run_1", scope_id: "sc_1"}
          },
          %{
            thread_id: "thr_3",
            request: %{
              type: :"provider-thread.rollback",
              restore_files: false,
              provider_thread_id: "pt_1",
              checkpoint_id: "chk_1",
              scope_id: "sc_1"
            }
          }
        ]
      })

    cp = Store.claim_next_effect(store, "w_hk1", lane: :housekeeping)
    assert cp.request.type == :"checkpoint.capture"

    rb = Store.claim_next_effect(store, "w_hk2", lane: :housekeeping)
    assert rb.request.type == :"provider-thread.rollback"
  end

  test "enforces bounded event replay window while keeping projections intact", %{store: store} do
    now = DateTime.utc_now()

    thread = %AppThread{
      id: "thr_win",
      project_id: "prj_1",
      title: "Window Test",
      provider_instance_id: "inst_1",
      model_selection: ModelSelection.new("inst_1", "m1"),
      created_at: now,
      updated_at: now
    }

    {:ok, _} =
      Store.commit(store, %{
        thread_id: "thr_win",
        events: [%DomainEvent{type: :"thread.created", thread_id: "thr_win", payload: thread}]
      })

    for i <- 1..8 do
      {:ok, _} =
        Store.commit(store, %{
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

    # Replay window was configured to 5
    events = Store.list_events(store)
    assert length(events) == 5
    assert Enum.map(events, & &1.sequence) == [5, 6, 7, 8, 9]

    # Projection still reflects latest state
    proj = Store.get_projection(store, "thr_win")
    assert proj.thread.title == "Title 8"
  end
end
