defmodule T3Code.Orchestration.ConversationHistoryTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.Domain.{
    AppThread,
    Checkpoint,
    ContextHandoff,
    ConversationMessage,
    ProviderThread,
    Run,
    ThreadProjection
  }

  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.ConversationHistory

  defp make_thread(id, opts \\ []) do
    %AppThread{
      id: id,
      project_id: "proj_1",
      title: "Thread #{id}",
      provider_instance_id: Keyword.get(opts, :provider_instance_id, "inst_1"),
      model_selection: ModelSelection.new("inst_1", "model-a"),
      active_provider_thread_id: Keyword.get(opts, :active_provider_thread_id),
      forked_from: Keyword.get(opts, :forked_from)
    }
  end

  defp make_pt(id, thread_id, opts \\ []) do
    %ProviderThread{
      id: id,
      provider_instance_id: Keyword.get(opts, :provider_instance_id, "inst_1"),
      driver: :openai_compatible,
      app_thread_id: thread_id,
      status: :active,
      handoff_ids: Keyword.get(opts, :handoff_ids, []),
      forked_from: Keyword.get(opts, :forked_from)
    }
  end

  defp make_exchange(thread_id, run_id, ordinal, pt_id, user_text, assistant_text, opts \\ []) do
    u_id = "msg_u_#{run_id}"
    a_id = "msg_a_#{run_id}"
    status = Keyword.get(opts, :status, :completed)
    now = DateTime.utc_now()

    run = %Run{
      id: run_id,
      thread_id: thread_id,
      ordinal: ordinal,
      provider_instance_id: Keyword.get(opts, :provider_instance_id, "inst_1"),
      model_selection: ModelSelection.new("inst_1", "model-a"),
      user_message_id: u_id,
      provider_thread_id: pt_id,
      status: status,
      started_at: Keyword.get(opts, :started_at, now),
      fresh_context: Keyword.get(opts, :fresh_context, false),
      context_handoff_id: Keyword.get(opts, :context_handoff_id)
    }

    msgs =
      [
        %ConversationMessage{
          id: u_id,
          thread_id: thread_id,
          run_id: run_id,
          role: :user,
          text: user_text,
          streaming: false
        }
      ] ++
        if assistant_text do
          [
            %ConversationMessage{
              id: a_id,
              thread_id: thread_id,
              run_id: run_id,
              role: :assistant,
              text: assistant_text,
              streaming: Keyword.get(opts, :assistant_streaming, false)
            }
          ]
        else
          []
        end

    {run, msgs}
  end

  test "context_boundary_ordinal ignores queued, rolled_back, and cancelled-before-start fresh runs" do
    {r1, _} = make_exchange("t1", "r1", 1, "pt1", "One", "A1")
    {r2, _} = make_exchange("t1", "r2", 2, "pt2", "Two", "A2", fresh_context: true)

    {r3, _} =
      make_exchange("t1", "r3", 3, "pt3", "Three", "A3",
        fresh_context: true,
        status: :rolled_back
      )

    {r4, _} =
      make_exchange("t1", "r4", 4, "pt4", "Four", nil,
        fresh_context: true,
        status: :cancelled,
        started_at: nil
      )

    {r5, _} =
      make_exchange("t1", "r5", 5, nil, "Five", nil, fresh_context: true, status: :queued)

    proj = %ThreadProjection{thread: make_thread("t1"), runs: [r1, r2, r3, r4, r5]}

    assert ConversationHistory.context_boundary_ordinal(proj) == 2
    assert ConversationHistory.context_boundary_ordinal(proj, through_run_ordinal: 1) == 0
    assert ConversationHistory.context_boundary_ordinal(proj, through_run_ordinal: 2) == 2
  end

  test "fork_source_run and snapshot_fork_source_run_ids resolve run, checkpoint, and default points" do
    {r1, _} = make_exchange("t1", "r1", 1, "pt1", "One", "A1")
    {r2, _} = make_exchange("t1", "r2", 2, "pt1", "Two", nil, status: :interrupted)
    {r3, _} = make_exchange("t1", "r3", 3, "pt1", "Three", "A3")
    {r4, _} = make_exchange("t1", "r4", 4, "pt1", "Four", "A4", status: :rolled_back)

    cp1 = %Checkpoint{id: "cp1", thread_id: "t1", scope_id: "s1", run_id: "r1"}

    proj = %ThreadProjection{
      thread: make_thread("t1"),
      runs: [r1, r2, r3, r4],
      checkpoints: [cp1]
    }

    assert {:ok, %{id: "r3"}} = ConversationHistory.fork_source_run(proj)
    assert {:ok, %{id: "r1"}} = ConversationHistory.fork_source_run(proj, from_run_id: "r1")

    assert {:ok, %{id: "r1"}} =
             ConversationHistory.fork_source_run(proj, from_checkpoint_id: "cp1")

    assert {:error, :source_run_not_found} =
             ConversationHistory.fork_source_run(proj, from_run_id: "missing")

    assert ConversationHistory.snapshot_fork_source_run_ids(proj, r3) == ["r1", "r3"]
    assert ConversationHistory.snapshot_fork_source_run_ids(proj, r1) == ["r1"]
  end

  test "provider_thread_history reconstructs chained forks, respects fork points, and preserves post-fork source rollbacks" do
    pt_gp = make_pt("pt_gp", "gp")
    {gp1, gp1_msgs} = make_exchange("gp", "gp1", 1, "pt_gp", "GP1", "AGP1")
    {gp2, gp2_msgs} = make_exchange("gp", "gp2", 2, "pt_gp", "GP2-later", "AGP2")

    gp_proj = %ThreadProjection{
      thread: make_thread("gp", active_provider_thread_id: "pt_gp"),
      provider_threads: [pt_gp],
      runs: [gp1, gp2],
      messages: gp1_msgs ++ gp2_msgs
    }

    parent_fork_point = %{
      type: :run,
      thread_id: "gp",
      run_id: "gp1",
      run_ordinal: 1,
      provider_thread_id: "pt_gp",
      source_run_ids: ["gp1"]
    }

    pt_parent = make_pt("pt_parent", "parent", forked_from: parent_fork_point)
    # Parent run p1 was completed at fork time, then rolled back on parent later.
    {p1, p1_msgs} =
      make_exchange("parent", "p1", 1, "pt_parent", "P1", "AP1", status: :rolled_back)

    {p2, p2_msgs} = make_exchange("parent", "p2", 2, "pt_parent", "P2-later", "AP2")

    parent_proj = %ThreadProjection{
      thread:
        make_thread("parent",
          active_provider_thread_id: "pt_parent",
          forked_from: parent_fork_point
        ),
      provider_threads: [pt_parent],
      runs: [p1, p2],
      messages: p1_msgs ++ p2_msgs
    }

    child_fork_point = %{
      type: :run,
      thread_id: "parent",
      run_id: "p1",
      run_ordinal: 1,
      provider_thread_id: "pt_parent",
      source_run_ids: ["p1"]
    }

    pt_child = make_pt("pt_child", "child", forked_from: child_fork_point)
    {c1, c1_msgs} = make_exchange("child", "c1", 1, "pt_child", "C1", "AC1")

    child_proj = %ThreadProjection{
      thread:
        make_thread("child", active_provider_thread_id: "pt_child", forked_from: child_fork_point),
      provider_threads: [pt_child],
      runs: [c1],
      messages: c1_msgs
    }

    lookup = %{"gp" => gp_proj, "parent" => parent_proj, "child" => child_proj}

    history = ConversationHistory.provider_thread_history(child_proj, pt_child, 2, lookup)

    assert [
             %{
               run_ordinal: 0,
               messages: [
                 %{role: :user, text: "GP1"},
                 %{role: :assistant, text: "AGP1"},
                 %{role: :user, text: "P1"},
                 %{role: :assistant, text: "AP1"}
               ]
             },
             %{
               run_ordinal: 1,
               messages: [
                 %{role: :user, text: "C1"},
                 %{role: :assistant, text: "AC1"}
               ]
             }
           ] = history

    # A fresh-context provider thread on child has forked_from: nil and does not inherit ancestors
    pt_fresh = make_pt("pt_fresh", "child", forked_from: nil)

    {c2, c2_msgs} =
      make_exchange("child", "c2", 2, "pt_fresh", "Fresh", "AFresh", fresh_context: true)

    child_after_fresh = %{
      child_proj
      | provider_threads: [pt_child, pt_fresh],
        runs: [c1, c2],
        messages: c1_msgs ++ c2_msgs
    }

    assert [
             %{
               run_ordinal: 2,
               messages: [%{role: :user, text: "Fresh"}, %{role: :assistant, text: "AFresh"}]
             }
           ] = ConversationHistory.provider_thread_history(child_after_fresh, pt_fresh, 3, lookup)

    # thread_handoff_messages also cuts off inherited and pre-clear runs after fresh_context
    assert Enum.map(
             ConversationHistory.thread_handoff_messages(child_proj, lookup),
             & &1.text
           ) == ["GP1", "AGP1", "P1", "AP1", "C1", "AC1"]

    assert Enum.map(
             ConversationHistory.thread_handoff_messages(child_after_fresh, lookup),
             & &1.text
           ) == ["Fresh", "AFresh"]
  end

  test "provider_thread_history preserves uncovered external handoff after an interrupted first turn without duplicating once completed" do
    handoff = %ContextHandoff{
      id: "h1",
      thread_id: "t1",
      source_provider_instance_id: "inst_old",
      target_provider_instance_id: "inst_1",
      source_provider_thread_id: "pt_old",
      status: :applied,
      summary: "[user] Prior",
      messages: [
        %{role: :user, text: "Prior", message_id: "m0"},
        %{role: :assistant, text: "Prior reply", message_id: "m1"}
      ]
    }

    pt = make_pt("pt_new", "t1", handoff_ids: ["h1"])

    {r1_interrupted, r1_msgs} =
      make_exchange("t1", "r1", 1, "pt_new", "Aborted", nil,
        status: :interrupted,
        context_handoff_id: "h1"
      )

    proj_interrupted = %ThreadProjection{
      thread: make_thread("t1", active_provider_thread_id: "pt_new"),
      provider_threads: [pt],
      context_handoffs: [handoff],
      runs: [r1_interrupted],
      messages: r1_msgs
    }

    assert [
             %{
               run_ordinal: 0,
               messages: [%{role: :user, text: "Prior"}, %{role: :assistant, text: "Prior reply"}]
             }
           ] = ConversationHistory.provider_thread_history(proj_interrupted, pt, 2, %{})

    {r1_completed, r1_done_msgs} =
      make_exchange("t1", "r1", 1, "pt_new", "Done", "ADone",
        status: :completed,
        context_handoff_id: "h1"
      )

    proj_completed = %{proj_interrupted | runs: [r1_completed], messages: r1_done_msgs}

    assert [
             %{
               run_ordinal: 1,
               messages: [
                 %{role: :user, text: "Prior"},
                 %{role: :assistant, text: "Prior reply"},
                 %{role: :user, text: "Done"},
                 %{role: :assistant, text: "ADone"}
               ]
             }
           ] = ConversationHistory.provider_thread_history(proj_completed, pt, 2, %{})
  end
end
