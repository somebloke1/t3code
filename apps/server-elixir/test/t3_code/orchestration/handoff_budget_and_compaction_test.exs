defmodule T3Code.Orchestration.HandoffBudgetAndCompactionTest do
  use ExUnit.Case, async: false

  alias T3Code.Contracts.Domain.{
    AppThread,
    ContextTransfer,
    ConversationMessage,
    DomainEvent,
    ProviderRef,
    ProviderThread,
    ProviderTurn,
    Run,
    RunAttempt,
    RuntimeRequest,
    ThreadProjection,
    TurnItem
  }

  alias T3Code.Contracts.RuntimePolicy.ModelSelection

  alias T3Code.Orchestration.{
    BackgroundCompaction,
    ContextHandoffBudget,
    IdleCompaction
  }

  defp make_thread(id, opts) do
    %AppThread{
      id: id,
      project_id: "proj_1",
      title: "Thread #{id}",
      provider_instance_id: Keyword.get(opts, :provider_instance_id, "inst_1"),
      model_selection:
        Keyword.get(opts, :model_selection, ModelSelection.new("inst_1", "model-a")),
      active_provider_thread_id: Keyword.get(opts, :active_provider_thread_id),
      forked_from: Keyword.get(opts, :forked_from),
      deleted_at: Keyword.get(opts, :deleted_at),
      archived_at: Keyword.get(opts, :archived_at),
      settled_at: Keyword.get(opts, :settled_at),
      settled_override: Keyword.get(opts, :settled_override)
    }
  end

  defp make_pt(id, thread_id, opts \\ []) do
    native_ref =
      case Keyword.get(opts, :native_id) do
        nil -> nil
        nid -> %ProviderRef{native_id: nid, strength: :stable}
      end

    %ProviderThread{
      id: id,
      provider_instance_id: Keyword.get(opts, :provider_instance_id, "inst_1"),
      driver: :openai_compatible,
      app_thread_id: thread_id,
      provider_session_id: Keyword.get(opts, :provider_session_id),
      native_thread_ref: native_ref,
      status: Keyword.get(opts, :status, :active),
      forked_from: Keyword.get(opts, :forked_from)
    }
  end

  defp make_exchange(thread_id, run_id, ordinal, pt_id, user_text, assistant_text, opts \\ []) do
    u_id = "msg_u_#{run_id}"
    a_id = "msg_a_#{run_id}"
    node_id = Keyword.get(opts, :node_id, "node_#{run_id}")
    attempt_id = Keyword.get(opts, :attempt_id, "att_#{run_id}")
    turn_id = Keyword.get(opts, :turn_id, "pturn_#{run_id}")
    now = Keyword.get(opts, :completed_at, ~U[2026-12-25 12:00:00.000Z])
    started_at = Keyword.get(opts, :started_at, now)
    model_selection = Keyword.get(opts, :model_selection, ModelSelection.new("inst_1", "model-a"))
    status = Keyword.get(opts, :status, :completed)

    run = %Run{
      id: run_id,
      thread_id: thread_id,
      ordinal: ordinal,
      provider_instance_id: model_selection.instance_id,
      model_selection: model_selection,
      user_message_id: u_id,
      provider_thread_id: pt_id,
      root_node_id: node_id,
      active_attempt_id: attempt_id,
      status: status,
      started_at: started_at,
      completed_at:
        if(status == :completed, do: Keyword.get(opts, :completed_at, now), else: nil),
      checkpoint_pending: Keyword.get(opts, :checkpoint_pending, false),
      fresh_context: Keyword.get(opts, :fresh_context, false)
    }

    attempt = %RunAttempt{
      id: attempt_id,
      run_id: run_id,
      attempt_ordinal: 1,
      root_node_id: node_id,
      provider_instance_id: model_selection.instance_id,
      provider_thread_id: pt_id,
      provider_turn_id: turn_id,
      native_thread_id: Keyword.get(opts, :attempt_native_thread_id),
      status: status,
      started_at: started_at,
      completed_at: run.completed_at
    }

    turn = %ProviderTurn{
      id: turn_id,
      provider_thread_id: pt_id,
      node_id: Keyword.get(opts, :turn_node_id, node_id),
      ordinal: ordinal,
      run_attempt_id: attempt_id,
      status: status,
      started_at: started_at,
      completed_at: run.completed_at,
      token_usage: Keyword.get(opts, :token_usage),
      model: model_selection.model
    }

    msgs =
      [
        %ConversationMessage{
          id: u_id,
          thread_id: thread_id,
          run_id: run_id,
          node_id: node_id,
          role: :user,
          text: user_text,
          streaming: false,
          created_at: started_at
        }
      ] ++
        if assistant_text do
          [
            %ConversationMessage{
              id: a_id,
              thread_id: thread_id,
              run_id: run_id,
              node_id: node_id,
              role: :assistant,
              text: assistant_text,
              streaming: false,
              created_at: run.completed_at || started_at
            }
          ]
        else
          []
        end

    {run, attempt, turn, msgs}
  end

  describe "ContextHandoffBudget" do
    test "exposes constants and clamps resolve_token_cap/1 from explicit opts and env" do
      assert ContextHandoffBudget.default_token_cap() == 16_000
      assert ContextHandoffBudget.min_token_cap() == 1_024
      assert ContextHandoffBudget.max_byte_cap() == 64_000

      assert ContextHandoffBudget.resolve_token_cap(128) == 1_024
      assert ContextHandoffBudget.resolve_token_cap(120_000) == 64_000
      assert ContextHandoffBudget.resolve_token_cap(8_192) == 8_192
      assert ContextHandoffBudget.resolve_token_cap(token_cap: 500) == 1_024
      assert ContextHandoffBudget.resolve_token_cap(%{token_cap: 99_999}) == 64_000

      prev = System.get_env("T3CODE_CONTEXT_HANDOFF_TOKEN_CAP")

      try do
        System.put_env("T3CODE_CONTEXT_HANDOFF_TOKEN_CAP", "24576")
        assert ContextHandoffBudget.resolve_token_cap(nil) == 24_576
        assert ContextHandoffBudget.resolve_token_cap(token_cap: nil) == 24_576

        System.put_env("T3CODE_CONTEXT_HANDOFF_TOKEN_CAP", "42")
        assert ContextHandoffBudget.resolve_token_cap() == 1_024

        System.put_env("T3CODE_CONTEXT_HANDOFF_TOKEN_CAP", "not_an_int")
        assert ContextHandoffBudget.resolve_token_cap() == 16_000
      after
        if prev do
          System.put_env("T3CODE_CONTEXT_HANDOFF_TOKEN_CAP", prev)
        else
          System.delete_env("T3CODE_CONTEXT_HANDOFF_TOKEN_CAP")
        end
      end
    end

    test "estimate_bytes/1 and estimate_tokens/1 compute deterministic UTF-8 sizes" do
      assert ContextHandoffBudget.estimate_bytes("") == 0
      assert ContextHandoffBudget.estimate_tokens("") == 0

      assert ContextHandoffBudget.estimate_bytes("abcd") == 4
      assert ContextHandoffBudget.estimate_tokens("abcd") == 1

      assert ContextHandoffBudget.estimate_bytes("abcde") == 5
      assert ContextHandoffBudget.estimate_tokens("abcde") == 2

      # 3-byte UTF-8 character
      assert ContextHandoffBudget.estimate_bytes("€") == 3
      assert ContextHandoffBudget.estimate_tokens("€") == 1

      msgs = [%{role: :user, text: "hello"}, %{role: :assistant, text: "world!"}]
      assert ContextHandoffBudget.estimate_bytes(msgs) == 11
      assert ContextHandoffBudget.estimate_tokens(msgs) == 3
    end

    test "latest_native_context_usage/2 filters rolled-back, mismatched native_thread_id, and mismatched root_node_id" do
      pt = make_pt("pt_1", "t1", native_id: "nat_current")
      sel_a = ModelSelection.new("inst_1", "model-a")
      sel_b = ModelSelection.new("inst_1", "model-b")

      {r1, a1, t1, _} =
        make_exchange("t1", "r1", 1, "pt_1", "u1", "a1",
          attempt_native_thread_id: "nat_current",
          model_selection: sel_a,
          token_usage: %{used_tokens: 12_000, max_tokens: 128_000},
          completed_at: ~U[2026-12-25 10:00:00Z]
        )

      # Rolled back run must be ignored even though ordinal is higher.
      {r2, a2, t2, _} =
        make_exchange("t1", "r2", 2, "pt_1", "u2", "a2",
          status: :rolled_back,
          attempt_native_thread_id: "nat_current",
          model_selection: sel_b,
          token_usage: %{used_tokens: 99_000, max_tokens: 128_000}
        )

      # Mismatched native_thread_id must be ignored.
      {r3, a3, t3, _} =
        make_exchange("t1", "r3", 3, "pt_1", "u3", "a3",
          attempt_native_thread_id: "nat_stale",
          model_selection: sel_b,
          token_usage: %{used_tokens: 88_000, max_tokens: 128_000}
        )

      # Mismatched turn.node_id vs attempt.root_node_id must be ignored.
      {r4, a4, t4, _} =
        make_exchange("t1", "r4", 4, "pt_1", "u4", "a4",
          attempt_native_thread_id: "nat_current",
          turn_node_id: "other_node",
          model_selection: sel_b,
          token_usage: %{used_tokens: 77_000, max_tokens: 128_000}
        )

      proj = %ThreadProjection{
        thread: make_thread("t1", active_provider_thread_id: "pt_1"),
        provider_threads: [pt],
        runs: [r1, r2, r3, r4],
        attempts: [a1, a2, a3, a4],
        provider_turns: [t1, t2, t3, t4]
      }

      usage = ContextHandoffBudget.latest_native_context_usage(proj, pt)
      assert usage.used_tokens == 12_000
      assert usage.max_tokens == 128_000
      assert usage.model_selection == sel_a
      assert usage.reported_at == ~U[2026-12-25 10:00:00Z]
    end

    test "context_usage_for_handoff/1 preserves used_tokens on same native thread and resets max_tokens on selection change" do
      prev = %{
        used_tokens: 45_000,
        max_tokens: 128_000,
        model_selection: ModelSelection.new("inst_1", "model-a"),
        reported_at: ~U[2026-12-25 10:00:00Z]
      }

      changed =
        ContextHandoffBudget.context_usage_for_handoff(
          same_native_thread: true,
          same_selection: false,
          reuse_telemetry: true,
          previous_usage: prev,
          known_model_window: 200_000
        )

      assert changed.used_tokens == 45_000
      assert changed.max_tokens == 200_000

      fallback =
        ContextHandoffBudget.context_usage_for_handoff(
          same_native_thread: true,
          same_selection: false,
          reuse_telemetry: true,
          previous_usage: prev,
          known_model_window: nil
        )

      assert fallback.used_tokens == 45_000
      assert fallback.max_tokens == 128_000

      same_sel =
        ContextHandoffBudget.context_usage_for_handoff(
          same_native_thread: true,
          same_selection: true,
          reuse_telemetry: true,
          previous_usage: prev,
          known_model_window: 200_000
        )

      assert same_sel.max_tokens == 128_000

      assert nil ==
               ContextHandoffBudget.context_usage_for_handoff(
                 same_native_thread: false,
                 same_selection: false,
                 reuse_telemetry: true,
                 previous_usage: prev,
                 known_model_window: 200_000
               )

      assert nil ==
               ContextHandoffBudget.context_usage_for_handoff(
                 same_native_thread: true,
                 same_selection: true,
                 reuse_telemetry: false,
                 previous_usage: prev,
                 known_model_window: 200_000
               )
    end

    test "fit_handoff/2 returns verbatim under_budget and compacts over_budget strictly within token_cap and byte_cap" do
      pt = make_pt("pt_1", "t1")
      {r1, a1, t1, m1} = make_exchange("t1", "r1", 1, "pt_1", "Hello", "Hi there")
      {r2, a2, t2, m2} = make_exchange("t1", "r2", 2, "pt_1", "Next", "Done")

      small_proj = %ThreadProjection{
        thread: make_thread("t1", active_provider_thread_id: "pt_1"),
        provider_threads: [pt],
        runs: [r1, r2],
        attempts: [a1, a2],
        provider_turns: [t1, t2],
        messages: m1 ++ m2
      }

      assert {:ok, under} = ContextHandoffBudget.fit_handoff(small_proj)
      assert under.status == :under_budget
      assert under.compacted? == false
      assert under.dropped_count == 0
      assert under.summary == nil
      assert Enum.map(under.retained_messages, & &1.text) == ["Hello", "Hi there", "Next", "Done"]
      assert under.token_cap == 16_000
      assert under.byte_cap == 64_000

      # Over budget via > 1_024 tokens with clamped min token_cap (1_024)
      chunk = String.duplicate("x", 900)

      {exchanges_runs, exchanges_msgs} =
        1..6
        |> Enum.map(fn idx ->
          {r, _a, _t, msgs} =
            make_exchange(
              "t_big",
              "rb_#{idx}",
              idx,
              "pt_big",
              "U#{idx}: #{chunk}",
              "A#{idx}: #{chunk}"
            )

          {r, msgs}
        end)
        |> Enum.unzip()

      big_proj = %ThreadProjection{
        thread: make_thread("t_big", active_provider_thread_id: "pt_big"),
        provider_threads: [make_pt("pt_big", "t_big")],
        runs: exchanges_runs,
        messages: List.flatten(exchanges_msgs)
      }

      assert {:ok, over} = ContextHandoffBudget.fit_handoff(big_proj, token_cap: 500)
      assert over.token_cap == 1_024
      assert over.status == :over_budget
      assert over.compacted? == true
      assert over.dropped_count > 0
      assert is_binary(over.summary)
      assert String.valid?(over.summary)
      assert over.estimated_tokens <= over.token_cap
      assert over.estimated_bytes <= over.byte_cap
      assert length(over.retained_messages) > 0
      assert List.last(over.retained_messages).text == "A6: #{chunk}"

      # Also verify strict byte_cap clamping with multi-byte UTF-8 text
      {ru, _au, _tu, mu} =
        make_exchange(
          "t_utf8",
          "ru_1",
          1,
          "pt_u",
          String.duplicate("€", 60),
          String.duplicate("€", 60)
        )

      {ru2, _au2, _tu2, mu2} = make_exchange("t_utf8", "ru_2", 2, "pt_u", "tail-u", "tail-a")

      utf8_proj = %ThreadProjection{
        thread: make_thread("t_utf8", active_provider_thread_id: "pt_u"),
        provider_threads: [make_pt("pt_u", "t_utf8")],
        runs: [ru, ru2],
        messages: mu ++ mu2
      }

      assert {:ok, over_bytes} = ContextHandoffBudget.fit_handoff(utf8_proj, byte_cap: 120)
      assert over_bytes.status == :over_budget
      assert over_bytes.compacted? == true
      assert String.valid?(over_bytes.summary)
      assert over_bytes.estimated_bytes <= 120
      assert over_bytes.estimated_tokens <= over_bytes.token_cap
      assert Enum.map(over_bytes.retained_messages, & &1.text) == ["tail-u", "tail-a"]
    end
  end

  describe "BackgroundCompaction" do
    test "should_trigger?/3 checks ratio >= 0.65, over_budget fallback, deleted/archived, and active compaction items" do
      assert BackgroundCompaction.start_ratio() == 0.65
      pt = make_pt("pt_1", "t1", provider_session_id: "ps_1", native_id: "nat_1")

      {r_low, a_low, t_low, m_low} =
        make_exchange("t1", "r1", 1, "pt_1", "hi", "hello",
          attempt_native_thread_id: "nat_1",
          token_usage: %{used_tokens: 64_000, max_tokens: 100_000}
        )

      low_proj = %ThreadProjection{
        thread: make_thread("t1", active_provider_thread_id: "pt_1"),
        provider_threads: [pt],
        runs: [r_low],
        attempts: [a_low],
        provider_turns: [t_low],
        messages: m_low
      }

      refute BackgroundCompaction.should_trigger?(low_proj, pt)

      t_high = %{t_low | token_usage: %{used_tokens: 65_000, max_tokens: 100_000}}
      high_proj = %{low_proj | provider_turns: [t_high]}
      assert BackgroundCompaction.should_trigger?(high_proj, pt)

      # Deleted or archived thread suppresses compaction
      assert BackgroundCompaction.should_trigger?(
               %{high_proj | thread: %{high_proj.thread | deleted_at: ~U[2026-12-25 12:05:00Z]}},
               pt
             ) == false

      assert BackgroundCompaction.should_trigger?(
               %{high_proj | thread: %{high_proj.thread | archived_at: ~U[2026-12-25 12:05:00Z]}},
               pt
             ) == false

      # Active compaction turn item suppresses trigger; completed compaction item allows it
      active_compaction = %TurnItem{
        id: "ti_comp",
        thread_id: "t1",
        provider_thread_id: "pt_1",
        type: :compaction,
        ordinal: 1,
        status: :running
      }

      refute BackgroundCompaction.should_trigger?(
               %{high_proj | turn_items: [active_compaction]},
               pt
             )

      assert BackgroundCompaction.should_trigger?(
               %{high_proj | turn_items: [%{active_compaction | status: :completed}]},
               pt
             )

      # Also triggers when fit_handoff reports :over_budget even without native telemetry
      over_proj = %{low_proj | provider_turns: []}
      assert BackgroundCompaction.should_trigger?(over_proj, pt, byte_cap: 4)
    end

    test "prepare/3 and apply_if_valid/3 validate against clean and invalidating events" do
      sel_a = ModelSelection.new("inst_1", "model-a")
      sel_b = ModelSelection.new("inst_1", "model-b")

      pt =
        make_pt("pt_1", "t1",
          provider_session_id: "ps_1",
          native_id: "nat_1"
        )

      {r1, a1, t1, m1} = make_exchange("t1", "r1", 1, "pt_1", "First prompt", "First reply")
      {r2, a2, t2, m2} = make_exchange("t1", "r2", 2, "pt_1", "Second prompt", "Second reply")

      proj = %ThreadProjection{
        thread: make_thread("t1", active_provider_thread_id: "pt_1", model_selection: sel_a),
        provider_threads: [pt],
        runs: [r1, r2],
        attempts: [a1, a2],
        provider_turns: [t1, t2],
        messages: m1 ++ m2
      }

      prepared = BackgroundCompaction.prepare(proj, pt, byte_cap: 30)
      assert prepared.source.app_thread_id == "t1"
      assert prepared.source.provider_thread_id == "pt_1"
      assert prepared.source.provider_session_id == "ps_1"
      assert prepared.source.source_native_thread_id == "nat_1"
      assert prepared.compacted? == true
      assert prepared.estimated_bytes <= 30

      # Clean / unrelated events keep prepared compaction valid
      unrelated_events = [
        %DomainEvent{
          type: :"thread.deleted",
          thread_id: "other_thread",
          payload: %{}
        },
        %DomainEvent{
          type: :"thread.model-selection-updated",
          thread_id: "t1",
          payload: %{model_selection: sel_a}
        },
        %DomainEvent{
          type: :"run.created",
          thread_id: "t1",
          payload: %Run{
            id: "rq",
            thread_id: "t1",
            ordinal: 3,
            provider_instance_id: "inst_1",
            model_selection: sel_a,
            user_message_id: "u3",
            provider_thread_id: "pt_1",
            status: :queued
          }
        },
        %DomainEvent{
          type: :"turn-item.updated",
          thread_id: "t1",
          payload: %TurnItem{
            id: "ti_other",
            thread_id: "t1",
            provider_thread_id: "pt_other",
            type: :compaction,
            ordinal: 1,
            status: :running
          }
        }
      ]

      assert {:ok, ^prepared} = BackgroundCompaction.apply_if_valid(prepared, unrelated_events)

      # Each of the 5 invalidating event kinds rejects apply_if_valid/2
      invalidating_events = [
        %DomainEvent{
          type: :"run.created",
          thread_id: "t1",
          payload: %Run{
            id: "r3",
            thread_id: "t1",
            ordinal: 3,
            provider_instance_id: "inst_1",
            model_selection: sel_a,
            user_message_id: "u3",
            provider_thread_id: "pt_1",
            status: :starting
          }
        },
        %DomainEvent{
          type: :"thread.model-selection-updated",
          thread_id: "t1",
          payload: %{model_selection: sel_b}
        },
        %DomainEvent{
          type: :"provider-session.detached",
          thread_id: "t1",
          payload: %{provider_session_id: "ps_1"}
        },
        %DomainEvent{
          type: :"turn-item.updated",
          thread_id: "t1",
          payload: %TurnItem{
            id: "ti_comp",
            thread_id: "t1",
            provider_thread_id: "pt_1",
            type: :compaction,
            ordinal: 1,
            status: :running
          }
        },
        %DomainEvent{
          type: :"thread.deleted",
          thread_id: "t1",
          payload: %{deleted_at: ~U[2026-12-25 12:10:00Z]}
        }
      ]

      for ev <- invalidating_events do
        assert BackgroundCompaction.invalidated_by_event?(prepared.source, ev)

        assert {:error, :compaction_invalidated} =
                 BackgroundCompaction.apply_if_valid(prepared, [ev])
      end
    end
  end

  describe "IdleCompaction" do
    test "window timing, eligibility guards, and sweep/3" do
      assert IdleCompaction.lead_ms() == 120_000
      assert IdleCompaction.default_min_context_tokens() == 100_000
      assert IdleCompaction.default_cache_ttl_ms() == 3_600_000

      completed_at = ~U[2026-12-25 12:00:00.000Z]
      completed_ms = DateTime.to_unix(completed_at, :millisecond)

      pt = make_pt("pt_1", "t1", native_id: "nat_1")

      {r1, a1, t1, m1} =
        make_exchange("t1", "r1", 1, "pt_1", "Please analyze", "Analysis complete",
          attempt_native_thread_id: "nat_1",
          completed_at: completed_at,
          token_usage: %{used_tokens: 110_000, max_tokens: 200_000}
        )

      # Cancelled-before-start higher-ordinal run does not displace r1
      cancelled_before_start = %Run{
        id: "r2_cancelled",
        thread_id: "t1",
        ordinal: 2,
        provider_instance_id: "inst_1",
        model_selection: ModelSelection.new("inst_1", "model-a"),
        user_message_id: "msg_u_cancel",
        status: :cancelled,
        started_at: nil
      }

      base_proj = %ThreadProjection{
        thread: make_thread("t1", active_provider_thread_id: "pt_1"),
        provider_threads: [pt],
        runs: [r1, cancelled_before_start],
        attempts: [a1],
        provider_turns: [t1],
        messages: m1
      }

      expected_start = completed_ms + 3_600_000 - 120_000
      expected_end = completed_ms + 3_600_000

      assert %{run_id: "r1", start_ms: ^expected_start, end_ms: ^expected_end} =
               IdleCompaction.idle_compaction_window(base_proj, expected_start)

      # 5-minute API-key cache window override
      assert %{
               run_id: "r1",
               start_ms: completed_ms + 300_000 - 120_000,
               end_ms: completed_ms + 300_000
             } ==
               IdleCompaction.idle_compaction_window(base_proj, completed_ms,
                 cache_ttl_ms: 300_000
               )

      # Sweep respects before / inside / after window
      assert [] == IdleCompaction.sweep([base_proj], expected_start - 1)
      assert [plan] = IdleCompaction.sweep([base_proj], expected_start)
      assert plan.thread_id == "t1"
      assert plan.run_id == "r1"

      assert Enum.map(plan.retained_messages, & &1.text) == [
               "Please analyze",
               "Analysis complete"
             ]

      assert [%{thread_id: "t1"}] = IdleCompaction.sweep([base_proj], expected_end)
      assert [] == IdleCompaction.sweep([base_proj], expected_end + 1)

      # Guard 1: "/compact" user message
      compact_msg = %ConversationMessage{
        id: "msg_compact",
        thread_id: "t1",
        role: :user,
        text: "  /CoMpAcT \n",
        created_at: ~U[2026-12-25 12:01:00.000Z]
      }

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | messages: m1 ++ [compact_msg]},
                 expected_start
               )

      # Guard 2: pending runtime request
      pending_req = %RuntimeRequest{
        id: "req_1",
        node_id: "node_r1",
        kind: :permission,
        response_capability: :message,
        status: :pending
      }

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | runtime_requests: [pending_req]},
                 expected_start
               )

      # Guard 3: pending merge_back context transfer
      pending_merge = %ContextTransfer{
        id: "ct_1",
        type: :merge_back,
        source_thread_id: "child",
        target_thread_id: "t1",
        status: :pending
      }

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | context_transfers: [pending_merge]},
                 expected_start
               )

      # Guard 4: deleted / archived / settled / snoozed / checkpoint_pending / low usage
      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | thread: %{base_proj.thread | deleted_at: completed_at}},
                 expected_start
               )

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | thread: %{base_proj.thread | archived_at: completed_at}},
                 expected_start
               )

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | thread: %{base_proj.thread | settled_at: completed_at}},
                 expected_start
               )

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 base_proj,
                 expected_start,
                 snoozed_until_ms: expected_start + 10_000
               )

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | runs: [%{r1 | checkpoint_pending: true}]},
                 expected_start
               )

      low_turn = %{t1 | token_usage: %{used_tokens: 99_999, max_tokens: 200_000}}

      assert nil ==
               IdleCompaction.idle_compaction_window(
                 %{base_proj | provider_turns: [low_turn]},
                 expected_start
               )
    end
  end

  describe "fork inheritance and fresh_context boundary invariants" do
    test "retains eligible fork-inherited history and NEVER restores cleared fresh_context history across fit_handoff, BackgroundCompaction.prepare, and IdleCompaction.sweep" do
      completed_at = ~U[2026-12-25 12:00:00.000Z]
      completed_ms = DateTime.to_unix(completed_at, :millisecond)
      in_window_ms = completed_ms + 3_600_000 - 60_000

      pt_parent = make_pt("pt_parent", "parent", native_id: "nat_parent")

      {p1, pa1, pt1_turn, p1_msgs} =
        make_exchange("parent", "p1", 1, "pt_parent", "Inherited Q1", "Inherited A1",
          attempt_native_thread_id: "nat_parent",
          completed_at: ~U[2026-12-25 10:00:00.000Z],
          token_usage: %{used_tokens: 20_000, max_tokens: 200_000}
        )

      {p2, pa2, pt2_turn, p2_msgs} =
        make_exchange(
          "parent",
          "p2",
          2,
          "pt_parent",
          "Post-fork parent Q2",
          "Post-fork parent A2",
          attempt_native_thread_id: "nat_parent",
          completed_at: ~U[2026-12-25 10:30:00.000Z],
          token_usage: %{used_tokens: 30_000, max_tokens: 200_000}
        )

      parent_proj = %ThreadProjection{
        thread: make_thread("parent", active_provider_thread_id: "pt_parent"),
        provider_threads: [pt_parent],
        runs: [p1, p2],
        attempts: [pa1, pa2],
        provider_turns: [pt1_turn, pt2_turn],
        messages: p1_msgs ++ p2_msgs
      }

      fork_point = %{
        type: :run,
        thread_id: "parent",
        run_id: "p1",
        run_ordinal: 1,
        provider_thread_id: "pt_parent",
        source_run_ids: ["p1"]
      }

      pt_child = make_pt("pt_child", "child", native_id: "nat_child", forked_from: fork_point)

      {c1, ca1, ct1, c1_msgs} =
        make_exchange("child", "c1", 1, "pt_child", "Child Q1", "Child A1",
          attempt_native_thread_id: "nat_child",
          completed_at: completed_at,
          token_usage: %{used_tokens: 120_000, max_tokens: 200_000}
        )

      child_proj = %ThreadProjection{
        thread:
          make_thread("child",
            active_provider_thread_id: "pt_child",
            forked_from: fork_point
          ),
        provider_threads: [pt_child],
        runs: [c1],
        attempts: [ca1],
        provider_turns: [ct1],
        messages: c1_msgs
      }

      lookup = %{"parent" => parent_proj, "child" => child_proj}

      # 1. Eligible fork-inherited history is retained (and post-fork parent runs are excluded).
      expected_inherited_texts = ["Inherited Q1", "Inherited A1", "Child Q1", "Child A1"]

      assert {:ok, fit_inherited} =
               ContextHandoffBudget.fit_handoff(child_proj, projection_lookup: lookup)

      assert Enum.map(fit_inherited.retained_messages, & &1.text) == expected_inherited_texts

      prep_inherited =
        BackgroundCompaction.prepare(child_proj, pt_child, projection_lookup: lookup)

      assert Enum.map(prep_inherited.retained_messages, & &1.text) == expected_inherited_texts

      assert [sweep_inherited] =
               IdleCompaction.sweep([parent_proj, child_proj], in_window_ms,
                 projection_lookup: lookup
               )

      assert sweep_inherited.thread_id == "child"
      assert Enum.map(sweep_inherited.retained_messages, & &1.text) == expected_inherited_texts

      # 2. After a started fresh_context: true run, cleared inherited + pre-reset history is NEVER restored.
      pt_fresh = make_pt("pt_fresh", "child", native_id: "nat_fresh", forked_from: nil)

      {c2_fresh, ca2_fresh, ct2_fresh, c2_msgs} =
        make_exchange("child", "c2", 2, "pt_fresh", "Fresh Q2", "Fresh A2",
          attempt_native_thread_id: "nat_fresh",
          fresh_context: true,
          completed_at: completed_at,
          token_usage: %{used_tokens: 130_000, max_tokens: 200_000}
        )

      child_after_fresh = %ThreadProjection{
        thread:
          make_thread("child",
            active_provider_thread_id: "pt_fresh",
            forked_from: fork_point
          ),
        provider_threads: [pt_child, pt_fresh],
        runs: [c1, c2_fresh],
        attempts: [ca1, ca2_fresh],
        provider_turns: [ct1, ct2_fresh],
        messages: c1_msgs ++ c2_msgs
      }

      lookup_after_fresh = %{"parent" => parent_proj, "child" => child_after_fresh}
      expected_fresh_only = ["Fresh Q2", "Fresh A2"]

      assert {:ok, fit_fresh} =
               ContextHandoffBudget.fit_handoff(child_after_fresh,
                 projection_lookup: lookup_after_fresh
               )

      assert Enum.map(fit_fresh.retained_messages, & &1.text) == expected_fresh_only
      assert fit_fresh.summary == nil

      prep_fresh =
        BackgroundCompaction.prepare(child_after_fresh, pt_fresh,
          projection_lookup: lookup_after_fresh
        )

      assert Enum.map(prep_fresh.retained_messages, & &1.text) == expected_fresh_only
      assert prep_fresh.summary == nil

      assert [sweep_fresh] =
               IdleCompaction.sweep([parent_proj, child_after_fresh], in_window_ms,
                 projection_lookup: lookup_after_fresh
               )

      assert sweep_fresh.thread_id == "child"
      assert Enum.map(sweep_fresh.retained_messages, & &1.text) == expected_fresh_only
      assert sweep_fresh.summary == nil
    end
  end
end
