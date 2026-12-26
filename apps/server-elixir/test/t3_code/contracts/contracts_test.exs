defmodule T3Code.Contracts.ContractsTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.{Capabilities, Domain, Failure, Ids, RuntimePolicy}
  alias T3Code.Contracts.RuntimePolicy.{ModelSelection, Redacted}
  alias T3Code.Provider.SelectionTransition

  describe "Capabilities" do
    test "defaults to conservative client-boundary runtime policy and honest capability flags" do
      caps = Capabilities.new()
      assert caps.runtime_policy.enforcement == :client_boundary
      assert caps.turns.supports_active_steering == false
      assert caps.checkpointing.provider_can_rollback_conversation == false
      assert caps.threads.can_fork_thread == false
      assert Capabilities.supports_plan_mode?(caps) == false
    end

    test "supports_plan_mode? is true only when emits_proposed_plan is true" do
      caps = Capabilities.new(planning: [emits_plan_updated: true, emits_proposed_plan: false])
      refute Capabilities.supports_plan_mode?(caps)

      caps_with_cards = Capabilities.new(planning: [emits_proposed_plan: true])
      assert Capabilities.supports_plan_mode?(caps_with_cards)
    end
  end

  describe "RuntimePolicy" do
    test "enforces exact runtime mode ranking and ceiling comparisons" do
      refute RuntimePolicy.runtime_mode_above?(:full_access, nil)
      refute RuntimePolicy.runtime_mode_above?(:approval_required, :approval_required)
      assert RuntimePolicy.runtime_mode_above?(:auto_accept_edits, :approval_required)
      assert RuntimePolicy.runtime_mode_above?(:auto, :auto_accept_edits)
      assert RuntimePolicy.runtime_mode_above?(:full_access, :auto)
      refute RuntimePolicy.runtime_mode_above?(:auto_accept_edits, :auto)
    end

    test "falls back unoffered stored modes to :approval_required (Supervised)" do
      assert RuntimePolicy.resolve_offered_runtime_mode(:full_access, [:approval_required, :auto]) ==
               :approval_required

      assert RuntimePolicy.resolve_offered_runtime_mode(:auto, [:approval_required, :auto]) ==
               :auto
    end

    test "round-trips wire runtime mode strings" do
      for {mode, wire} <- [
            {:approval_required, "approval-required"},
            {:auto_accept_edits, "auto-accept-edits"},
            {:auto, "auto"},
            {:full_access, "full-access"}
          ] do
        assert RuntimePolicy.runtime_mode_to_wire(mode) == wire
        assert RuntimePolicy.runtime_mode_from_wire(wire) == {:ok, mode}
      end
    end

    test "treats \"Default\" as UI sentinel, never a provider model ID" do
      sel = ModelSelection.new("inst-1", "Default")
      assert ModelSelection.provider_model_id(sel) == nil

      concrete = ModelSelection.new("inst-1", "synth-model-alpha")
      assert ModelSelection.provider_model_id(concrete) == "synth-model-alpha"
    end

    test "redacts workspace environment secrets in inspect and hashes deterministically for environment_key" do
      p1 =
        RuntimePolicy.new(
          environment: %{"WORKSPACE_VAR_A" => "val_alpha_99", "WORKSPACE_VAR_B" => "val_beta_77"}
        )

      p2 =
        RuntimePolicy.new(
          environment: %{"WORKSPACE_VAR_B" => "val_beta_77", "WORKSPACE_VAR_A" => "val_alpha_99"}
        )

      p3 =
        RuntimePolicy.new(
          environment: %{"WORKSPACE_VAR_A" => "val_changed", "WORKSPACE_VAR_B" => "val_beta_77"}
        )

      refute inspect(p1) =~ "val_alpha_99"
      refute inspect(p1) =~ "val_beta_77"
      assert inspect(Redacted.new("val_alpha_99")) == "#T3Code.Redacted<***>"

      assert RuntimePolicy.plain_environment(p1) == %{
               "WORKSPACE_VAR_A" => "val_alpha_99",
               "WORKSPACE_VAR_B" => "val_beta_77"
             }

      assert RuntimePolicy.environment_key(p1) == RuntimePolicy.environment_key(p2)
      assert RuntimePolicy.environment_key(p1) != RuntimePolicy.environment_key(p3)
      refute RuntimePolicy.environment_key(p1) =~ "val_alpha_99"
    end
  end

  describe "Failure" do
    test "classifies usage limits and preserves ISO reset_at only for :usage_limit" do
      f = Failure.classify("Rate limit exceeded (429)", reset_at: "2026-12-22T01:00:00Z")
      assert f.class == :usage_limit
      assert f.reset_at == "2026-12-22T01:00:00Z"
      assert f.retryable == true

      other =
        Failure.new(class: :provider_error, message: "Oops", reset_at: "2026-12-22T01:00:00Z")

      assert other.class == :provider_error
      assert other.reset_at == nil
    end

    test "creates failure and retry turn items with deterministic derived IDs" do
      failure =
        Failure.new(
          class: :usage_limit,
          message: "Quota exhausted",
          reset_at: "2026-12-22T02:00:00Z"
        )

      now = DateTime.utc_now()

      item =
        Failure.make_failure_turn_item(%{
          driver: :codex,
          thread_id: "thr_1",
          run_id: "run_1",
          node_id: "nod_1",
          provider_thread_id: "pthr_1",
          provider_turn_id: "ptrn_1",
          item_ordinal: 5,
          failure: failure,
          occurred_at: now
        })

      assert item.type == :error
      assert item.title == "Usage limit reached"
      assert item.id == Ids.derive_turn_item_id(:codex, "terminal-failure:ptrn_1")

      retry_item =
        Failure.make_retry_turn_item(%{
          driver: :codex,
          thread_id: "thr_1",
          run_id: "run_1",
          node_id: "nod_1",
          provider_thread_id: "pthr_1",
          provider_turn_id: "ptrn_1",
          item_ordinal: 5,
          failure: failure,
          retry: %Failure.ProviderRetry{attempt: 2, max_attempts: 5, retry_delay_ms: 1000},
          status: :running,
          started_at: now,
          updated_at: now
        })

      assert retry_item.title == "Provider retry"
      assert retry_item.completed_at == nil
    end
  end

  describe "SelectionTransition & Ids" do
    test "plans turn-scoped and ACP selection transitions accurately" do
      m1 = ModelSelection.new("inst-a", "model-1")
      m2 = ModelSelection.new("inst-a", "model-2")
      m3 = ModelSelection.new("inst-b", "model-1")

      caps_no_switch = Capabilities.new(sessions: [supports_model_switch_in_session: false])
      caps_switch = Capabilities.new(sessions: [supports_model_switch_in_session: true])

      assert SelectionTransition.turn_scoped(%{
               current: m1,
               target: m2,
               session_capabilities: caps_no_switch
             }) ==
               :apply_on_next_turn

      assert SelectionTransition.turn_scoped(%{
               current: m1,
               target: m3,
               session_capabilities: caps_switch
             }) ==
               :create_with_handoff

      assert {:reject, _} =
               SelectionTransition.acp_transition(%{
                 current: m1,
                 target: m2,
                 session_capabilities: caps_no_switch
               })

      assert SelectionTransition.acp_transition(%{
               current: m1,
               target: m2,
               session_capabilities: caps_switch
             }) ==
               :apply_on_next_turn
    end

    test "scopes derived IDs by driver to prevent cross-provider collisions" do
      a = Ids.derive_turn_item_id(:codex, "item-1")
      b = Ids.derive_turn_item_id(:claude, "item-1")
      assert a != b
      assert a == Ids.derive_turn_item_id(:codex, "item-1")
    end
  end

  describe "Domain run lifecycle and usage-limit queue eligibility helpers (v0.1.17)" do
    test "latest_started_run and latest_executed_run exclude queued runs and runs cancelled before start" do
      now = DateTime.utc_now()
      later = DateTime.add(now, 5, :second)
      sel = ModelSelection.new("p1", "m1")

      r1 = %Domain.Run{
        id: "r1",
        thread_id: "t1",
        ordinal: 1,
        provider_instance_id: "p1",
        model_selection: sel,
        user_message_id: "m1",
        status: :completed,
        started_at: now,
        completed_at: later
      }

      r2_cancelled_unstarted = %Domain.Run{
        id: "r2",
        thread_id: "t1",
        ordinal: 2,
        provider_instance_id: "p1",
        model_selection: sel,
        user_message_id: "m2",
        status: :cancelled,
        started_at: nil,
        completed_at: later
      }

      r3_queued = %Domain.Run{
        id: "r3",
        thread_id: "t1",
        ordinal: 3,
        provider_instance_id: "p1",
        model_selection: sel,
        user_message_id: "m3",
        status: :queued,
        started_at: nil
      }

      assert Domain.cancelled_before_start?(r2_cancelled_unstarted) == true
      assert Domain.cancelled_before_start?(r1) == false
      assert Domain.latest_started_run([r1, r2_cancelled_unstarted, r3_queued]).id == "r1"
      assert Domain.latest_executed_run([r1, r2_cancelled_unstarted, r3_queued]).id == "r1"

      # A run that actually started and was later cancelled IS included.
      r4_cancelled_after_start = %{r2_cancelled_unstarted | id: "r4", ordinal: 4, started_at: now}
      assert Domain.cancelled_before_start?(r4_cancelled_after_start) == false
      assert Domain.latest_started_run([r1, r4_cancelled_after_start]).id == "r4"
    end

    test "usage_limit_holds_queue? distinguishes manual resume (now=nil) vs automatic promotion with future reset_at" do
      now = DateTime.utc_now()
      future_reset = DateTime.add(now, 300, :second)
      past_reset = DateTime.add(now, -60, :second)
      sel1 = ModelSelection.new("p1", "m1")
      sel2 = ModelSelection.new("p2", "m2")

      thread = %Domain.AppThread{
        id: "t1",
        project_id: "proj1",
        title: "Test",
        provider_instance_id: "p1",
        model_selection: sel1
      }

      r1_limited = %Domain.Run{
        id: "r1",
        thread_id: "t1",
        ordinal: 1,
        provider_instance_id: "p1",
        model_selection: sel1,
        user_message_id: "u1",
        status: :failed,
        started_at: now,
        completed_at: now,
        failure:
          Failure.new(class: :usage_limit, message: "429 quota exceeded", reset_at: future_reset)
      }

      proj_limited = %Domain.ThreadProjection{thread: thread, runs: [r1_limited]}
      assert Domain.usage_limit_holds_queue?(proj_limited, "p1", nil) == true
      assert Domain.usage_limit_holds_queue?(proj_limited, "p1", now) == true
      assert Domain.usage_limit_holds_queue?(proj_limited, "p2", now) == false

      # Another provider ran after r1: manual resume on p1 is allowed,
      # automatic promotion still honors future reset_at, and lifts once reset_at passes.
      r2_other_provider = %Domain.Run{
        id: "r2",
        thread_id: "t1",
        ordinal: 2,
        provider_instance_id: "p2",
        model_selection: sel2,
        user_message_id: "u2",
        status: :completed,
        started_at: now,
        completed_at: DateTime.add(now, 2, :second)
      }

      proj_after_other = %Domain.ThreadProjection{
        thread: thread,
        runs: [r1_limited, r2_other_provider]
      }

      assert Domain.usage_limit_holds_queue?(proj_after_other, "p1", nil) == false
      assert Domain.usage_limit_holds_queue?(proj_after_other, "p1", now) == true

      r1_expired = %{
        r1_limited
        | failure:
            Failure.new(class: :usage_limit, message: "429 quota exceeded", reset_at: past_reset)
      }

      proj_expired = %Domain.ThreadProjection{
        thread: thread,
        runs: [r1_expired, r2_other_provider]
      }

      assert Domain.usage_limit_holds_queue?(proj_expired, "p1", now) == false
    end
  end
end
