defmodule T3Code.Orchestration.DelegatedTaskCohortsTest do
  use ExUnit.Case, async: true

  alias T3Code.Orchestration.DelegatedTaskCohorts

  defp t(offset_s), do: DateTime.add(~U[2026-12-25 18:00:00Z], offset_s, :second)

  defp dispatch!(state, log, cmd, offset_s) do
    {:ok, events} = DelegatedTaskCohorts.decide(state, cmd, %{now: t(offset_s)})
    next_state = Enum.reduce(events, state, &DelegatedTaskCohorts.apply_event(&2, &1))
    {next_state, log ++ events, events}
  end

  describe "resolve_child_runtime_mode/3" do
    test "prevents runtime mode escalation, steps down inherited modes, and rejects unsupported explicit modes" do
      assert {:ok, :auto_accept_edits} =
               DelegatedTaskCohorts.resolve_child_runtime_mode(:auto_accept_edits, :inherit)

      assert {:ok, :approval_required} =
               DelegatedTaskCohorts.resolve_child_runtime_mode(
                 :auto,
                 :inherit,
                 [:approval_required]
               )

      assert {:ok, :auto_accept_edits} =
               DelegatedTaskCohorts.resolve_child_runtime_mode(
                 :full_access,
                 :inherit,
                 [:approval_required, :auto_accept_edits]
               )

      assert {:error, :runtime_mode_escalation_denied} =
               DelegatedTaskCohorts.resolve_child_runtime_mode(:auto_accept_edits, :full_access)

      assert {:error, {:unsupported_runtime_mode, :auto}} =
               DelegatedTaskCohorts.resolve_child_runtime_mode(
                 :full_access,
                 :auto,
                 [:approval_required, :full_access]
               )
    end
  end

  describe "wake policies and staggered completion / cancellation / failure" do
    test ":all_settled wakes parent exactly once after all staggered children finish, and replay matches" do
      {state, log, _} =
        dispatch!(
          DelegatedTaskCohorts.new(),
          [],
          %{
            type: :create_cohort,
            cohort_id: "c_all",
            parent_thread_id: "thr_parent",
            child_ids: ["child_a", "child_b", "child_c"],
            wake_policy: :all_settled,
            parent_runtime_mode: :auto
          },
          0
        )

      {state, log, _} =
        dispatch!(
          state,
          log,
          %{type: :record_child_started, cohort_id: "c_all", child_id: "child_a"},
          1
        )

      {state, log, evs1} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_all",
            child_id: "child_a",
            status: :completed,
            result: "ok-a"
          },
          2
        )

      assert Enum.map(evs1, & &1.type) == [:"delegated_task.child.completed"]

      {state, log, evs2} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_all",
            child_id: "child_b",
            status: :cancelled
          },
          3
        )

      assert Enum.map(evs2, & &1.type) == [:"delegated_task.child.cancelled"]

      # Duplicate terminal event is idempotent and emits nothing.
      {state, log, evs_dup} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_all",
            child_id: "child_a",
            status: :completed,
            result: "ok-a-again"
          },
          4
        )

      assert evs_dup == []

      # Final child settles cohort and wakes parent once with delegatedCompletion summary.
      {state, log, evs3} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_all",
            child_id: "child_c",
            status: :failed,
            error: "timeout"
          },
          5
        )

      assert Enum.map(evs3, & &1.type) == [
               :"delegated_task.child.failed",
               :"delegated_task.parent.woken"
             ]

      cohort = DelegatedTaskCohorts.get_cohort(state, "c_all")
      assert DelegatedTaskCohorts.all_settled?(cohort)
      assert length(cohort.wake_history) == 1

      [wake] = cohort.wake_history
      assert wake.reason == :all_settled

      assert wake.delegatedCompletion.summary == %{
               completed: 1,
               failed: 1,
               cancelled: 1,
               interrupted: 0,
               active: 0,
               total: 3
             }

      # Exact replay matches state and never double-wakes on duplicated wake event.
      replayed = DelegatedTaskCohorts.replay(log)
      assert replayed == state
      replayed_dup = DelegatedTaskCohorts.apply_event(replayed, List.last(log))
      assert length(DelegatedTaskCohorts.get_cohort(replayed_dup, "c_all").wake_history) == 1
    end

    test ":first_completed wakes once on first completed child and ignores later completions" do
      {state, log, _} =
        dispatch!(
          DelegatedTaskCohorts.new(),
          [],
          %{
            type: :create_cohort,
            cohort_id: "c_first",
            parent_thread_id: "thr_parent",
            child_ids: ["c1", "c2", "c3"],
            wake_policy: :first_completed
          },
          0
        )

      {state, log, evs1} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_first",
            child_id: "c1",
            status: :cancelled
          },
          1
        )

      assert Enum.map(evs1, & &1.type) == [:"delegated_task.child.cancelled"]

      {state, log, evs2} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_first",
            child_id: "c2",
            status: :completed,
            result: "winner"
          },
          2
        )

      assert Enum.map(evs2, & &1.type) == [
               :"delegated_task.child.completed",
               :"delegated_task.parent.woken"
             ]

      {state, log, evs3} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_first",
            child_id: "c3",
            status: :completed,
            result: "second"
          },
          3
        )

      assert Enum.map(evs3, & &1.type) == [:"delegated_task.child.completed"]
      assert length(DelegatedTaskCohorts.get_cohort(state, "c_first").wake_history) == 1
      assert DelegatedTaskCohorts.replay(log) == state
    end

    test ":each_completed wakes once per completed child and skips cancellations/failures" do
      {state, log, _} =
        dispatch!(
          DelegatedTaskCohorts.new(),
          [],
          %{
            type: :create_cohort,
            cohort_id: "c_each",
            parent_thread_id: "thr_parent",
            child_ids: ["a", "b", "c"],
            wake_policy: :each_completed
          },
          0
        )

      {state, log, e1} =
        dispatch!(
          state,
          log,
          %{type: :record_child_terminal, cohort_id: "c_each", child_id: "a", status: :completed},
          1
        )

      {state, log, e2} =
        dispatch!(
          state,
          log,
          %{type: :record_child_terminal, cohort_id: "c_each", child_id: "b", status: :failed},
          2
        )

      {state, log, e3} =
        dispatch!(
          state,
          log,
          %{type: :record_child_terminal, cohort_id: "c_each", child_id: "c", status: :completed},
          3
        )

      assert Enum.map(e1, & &1.type) == [
               :"delegated_task.child.completed",
               :"delegated_task.parent.woken"
             ]

      assert Enum.map(e2, & &1.type) == [:"delegated_task.child.failed"]

      assert Enum.map(e3, & &1.type) == [
               :"delegated_task.child.completed",
               :"delegated_task.parent.woken"
             ]

      assert Enum.map(DelegatedTaskCohorts.get_cohort(state, "c_each").wake_history, & &1.reason) ==
               [{:child_completed, "a"}, {:child_completed, "c"}]

      assert DelegatedTaskCohorts.replay(log) == state
    end

    test ":on_failure_or_all_settled wakes early on failure and avoids trailing :all_settled wake" do
      {state, log, _} =
        dispatch!(
          DelegatedTaskCohorts.new(),
          [],
          %{
            type: :create_cohort,
            cohort_id: "c_fail",
            parent_thread_id: "thr_parent",
            child_ids: ["ok_one", "bad_one"],
            wake_policy: :on_failure_or_all_settled
          },
          0
        )

      {state, log, e1} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_fail",
            child_id: "bad_one",
            status: :failed,
            error: "crash"
          },
          1
        )

      {state, log, e2} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_fail",
            child_id: "ok_one",
            status: :completed
          },
          2
        )

      assert Enum.map(e1, & &1.type) == [
               :"delegated_task.child.failed",
               :"delegated_task.parent.woken"
             ]

      assert Enum.map(e2, & &1.type) == [:"delegated_task.child.completed"]

      assert Enum.map(DelegatedTaskCohorts.get_cohort(state, "c_fail").wake_history, & &1.reason) ==
               [{:child_failed, "bad_one"}]

      assert DelegatedTaskCohorts.replay(log) == state
    end

    test ":manual never wakes the parent automatically" do
      {state, log, _} =
        dispatch!(
          DelegatedTaskCohorts.new(),
          [],
          %{
            type: :create_cohort,
            cohort_id: "c_manual",
            parent_thread_id: "thr_parent",
            child_ids: ["m1"],
            wake_policy: :manual
          },
          0
        )

      {state, log, e1} =
        dispatch!(
          state,
          log,
          %{
            type: :record_child_terminal,
            cohort_id: "c_manual",
            child_id: "m1",
            status: :completed
          },
          1
        )

      assert Enum.map(e1, & &1.type) == [:"delegated_task.child.completed"]
      assert DelegatedTaskCohorts.get_cohort(state, "c_manual").wake_history == []
      assert DelegatedTaskCohorts.replay(log) == state
    end
  end
end
