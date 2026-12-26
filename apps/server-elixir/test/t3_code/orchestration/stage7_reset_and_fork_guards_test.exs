defmodule T3Code.Orchestration.Stage7ResetAndForkGuardsTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.{Capabilities, Ids}
  alias T3Code.Contracts.Domain.{ContextHandoff, DomainEvent}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.{EffectWorker, Orchestrator, Runtime}
  alias T3Code.Provider.{OpenAiCompatibleAdapter, SessionManager}
  alias T3Code.ProviderTesting.{AdapterHarness, ScriptedAdapter}

  defmodule FakeOpenAiServer do
    @moduledoc false

    def start(handler) when is_function(handler, 2) do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

      {:ok, port} = :inet.port(listen)
      pid = spawn(fn -> accept_loop(listen, handler) end)
      %{port: port, base_url: "http://127.0.0.1:#{port}/v1", listen: listen, pid: pid}
    end

    def stop(%{listen: listen, pid: pid}) do
      Process.exit(pid, :kill)
      :gen_tcp.close(listen)
    end

    defp accept_loop(listen, handler) do
      case :gen_tcp.accept(listen) do
        {:ok, sock} ->
          spawn(fn -> handle_conn(sock, handler) end)
          accept_loop(listen, handler)

        {:error, _} ->
          :ok
      end
    end

    defp handle_conn(sock, handler) do
      case read_http_request(sock) do
        {:ok, headers, body} ->
          req = JSON.decode!(body)
          {:json, status, extra_headers, resp_map} = handler.(headers, req)
          send_response(sock, status, "application/json", extra_headers, JSON.encode!(resp_map))

        _ ->
          :ok
      end

      :gen_tcp.close(sock)
    end

    defp read_http_request(sock) do
      with {:ok, raw_headers, rest} <- read_until_header_end(sock, ""),
           headers <- parse_headers(raw_headers),
           content_len <- String.to_integer(Map.get(headers, "content-length", "0")),
           {:ok, body} <- read_exact(sock, rest, content_len) do
        {:ok, headers, body}
      end
    end

    defp read_until_header_end(sock, buf) do
      case :binary.split(buf, "\r\n\r\n") do
        [hdrs, rest] ->
          {:ok, hdrs, rest}

        [_] ->
          case :gen_tcp.recv(sock, 0, 5_000) do
            {:ok, data} -> read_until_header_end(sock, buf <> data)
            err -> err
          end
      end
    end

    defp read_exact(_sock, buf, len) when byte_size(buf) >= len do
      {:ok, binary_part(buf, 0, len)}
    end

    defp read_exact(sock, buf, len) do
      case :gen_tcp.recv(sock, 0, 5_000) do
        {:ok, data} -> read_exact(sock, buf <> data, len)
        err -> err
      end
    end

    defp parse_headers(raw) do
      raw
      |> String.split("\r\n")
      |> Enum.drop(1)
      |> Enum.reduce(%{}, fn line, acc ->
        case String.split(line, ":", parts: 2) do
          [k, v] -> Map.put(acc, String.downcase(String.trim(k)), String.trim(v))
          _ -> acc
        end
      end)
    end

    defp send_response(sock, status, content_type, extra_headers, body) do
      extra = Enum.map_join(extra_headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

      response =
        "HTTP/1.1 #{status} OK\r\n" <>
          "Content-Type: #{content_type}\r\n" <>
          "Content-Length: #{byte_size(body)}\r\n" <>
          "Connection: close\r\n" <>
          extra <>
          "\r\n" <>
          body

      :gen_tcp.send(sock, response)
    end
  end

  defp text_completion(text) do
    {:json, 200, [],
     %{"choices" => [%{"finish_reason" => "stop", "message" => %{"content" => text}}]}}
  end

  defp extract_prompt(content) do
    case String.split(content, "\n\nUser request:\n", parts: 2) do
      [_banner, prompt] -> prompt
      [prompt] -> prompt
    end
  end

  defp start_openai_server(test_pid, tag, custom_handler \\ nil) do
    server =
      FakeOpenAiServer.start(fn headers, %{"messages" => messages} = req ->
        if custom_handler do
          custom_handler.(headers, req)
        else
          prompt = extract_prompt(List.last(messages)["content"])
          send(test_pid, {:wire_messages, tag, prompt, messages})
          text_completion("Reply to #{prompt}")
        end
      end)

    on_exit(fn -> FakeOpenAiServer.stop(server) end)
    server
  end

  defp start_runtime(adapter_specs, opts \\ []) do
    base_opts = [adapters: adapter_specs, capture_checkpoints: false]
    {:ok, rt} = AdapterHarness.start(Keyword.merge(base_opts, opts))
    on_exit(fn -> Runtime.stop(rt) end)
    rt
  end

  defp no_fork_capabilities do
    caps = OpenAiCompatibleAdapter.capabilities()
    %{caps | threads: %{caps.threads | can_fork_thread: false}}
  end

  defp wait_for_run(rt, thread_id, run_id, status \\ :completed) do
    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == run_id and &1.status == status and not &1.checkpoint_pending))
    end)
  end

  defp serialized_messages(messages) do
    Enum.map_join(messages, "\n", &"#{&1["role"]}:#{&1["content"]}")
  end

  defp refute_leaks(messages, forbidden_substrings) do
    wire = serialized_messages(messages)

    for forbidden <- forbidden_substrings do
      refute wire =~ forbidden,
             "Expected outgoing messages not to contain #{inspect(forbidden)}, got:\n#{wire}"
    end
  end

  test "portable fork + fresh_context: true supersedes transfer and handoff across turns and detach/return" do
    test_pid = self()
    server = start_openai_server(test_pid, :portable)

    rt =
      start_runtime([
        {OpenAiCompatibleAdapter,
         %{
           instance_id: "prov-portable",
           base_url: server.base_url,
           model: "test-model",
           capabilities: no_fork_capabilities()
         }}
      ])

    {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-portable")
    {:ok, %{result: %{run_id: r_a}}} = AdapterHarness.send_message(rt, source, "A")
    assert_receive {:wire_messages, :portable, "A", _}, 3_000
    wait_for_run(rt, source, r_a)

    assert {:ok,
            %{
              result: %{
                thread_id: fork,
                resolution: :handoff,
                transfer_id: transfer_id,
                handoff_id: handoff_id
              }
            }} = Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    initial_proj = Runtime.get_projection(rt, fork)
    assert Enum.find(initial_proj.context_transfers, &(&1.id == transfer_id)).status == :pending
    assert Enum.find(initial_proj.context_handoffs, &(&1.id == handoff_id)).status == :ready

    # Turn 1: fresh_context: true ("Reset")
    {:ok, %{result: %{run_id: r1}}} =
      AdapterHarness.send_message(rt, fork, "Reset", fresh_context: true)

    assert_receive {:wire_messages, :portable, "Reset", msgs1}, 3_000
    assert msgs1 == [%{"role" => "user", "content" => "Reset"}]
    refute_leaks(msgs1, ["A", "Reply to A", "Context handoff from previous provider"])
    proj1 = wait_for_run(rt, fork, r1)
    assert Enum.find(proj1.context_transfers, &(&1.id == transfer_id)).status == :superseded
    assert Enum.find(proj1.context_handoffs, &(&1.id == handoff_id)).status == :superseded

    # Turn 2: normal turn ("Next")
    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, fork, "Next")
    assert_receive {:wire_messages, :portable, "Next", msgs2}, 3_000

    assert msgs2 == [
             %{"role" => "user", "content" => "Reset"},
             %{"role" => "assistant", "content" => "Reply to Reset"},
             %{"role" => "user", "content" => "Next"}
           ]

    refute_leaks(msgs2, ["A", "Reply to A", "Context handoff from previous provider"])
    wait_for_run(rt, fork, r2)

    # Turn 3: normal turn ("Later")
    {:ok, %{result: %{run_id: r3}}} = AdapterHarness.send_message(rt, fork, "Later")
    assert_receive {:wire_messages, :portable, "Later", msgs3}, 3_000
    refute_leaks(msgs3, ["A", "Reply to A", "Context handoff from previous provider"])
    wait_for_run(rt, fork, r3)

    # Detach provider session and return for Turn 4 ("Return")
    [session] = SessionManager.list_sessions(rt.session_manager)

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: fork,
               provider_session_id: session.id
             })

    AdapterHarness.wait_for_projection(rt, fork, fn p ->
      Enum.any?(p.provider_sessions, &(&1.id == session.id and &1.status == :closed))
    end)

    {:ok, %{result: %{run_id: r4}}} = AdapterHarness.send_message(rt, fork, "Return")
    assert_receive {:wire_messages, :portable, "Return", msgs4}, 3_000

    assert msgs4 == [
             %{"role" => "user", "content" => "Reset"},
             %{"role" => "assistant", "content" => "Reply to Reset"},
             %{"role" => "user", "content" => "Next"},
             %{"role" => "assistant", "content" => "Reply to Next"},
             %{"role" => "user", "content" => "Later"},
             %{"role" => "assistant", "content" => "Reply to Later"},
             %{"role" => "user", "content" => "Return"}
           ]

    refute_leaks(msgs4, ["A", "Reply to A", "Context handoff from previous provider"])
    proj4 = wait_for_run(rt, fork, r4)
    assert Enum.find(proj4.context_transfers, &(&1.id == transfer_id)).status == :superseded
    assert Enum.find(proj4.context_handoffs, &(&1.id == handoff_id)).status == :superseded
  end

  test "cross-provider provider.switch + fresh_context: true supersedes switch handoff and excludes prior context" do
    test_pid = self()
    server_a = start_openai_server(test_pid, :prov_a)
    server_b = start_openai_server(test_pid, :prov_b)

    rt =
      start_runtime([
        {OpenAiCompatibleAdapter,
         %{instance_id: "prov-a", base_url: server_a.base_url, model: "model-a"}},
        {OpenAiCompatibleAdapter,
         %{instance_id: "prov-b", base_url: server_b.base_url, model: "model-b"}}
      ])

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-a")
    {:ok, %{result: %{run_id: r_a}}} = AdapterHarness.send_message(rt, thread_id, "A")
    assert_receive {:wire_messages, :prov_a, "A", _}, 3_000
    wait_for_run(rt, thread_id, r_a)

    assert {:ok, %{result: %{handoff_id: handoff_id}}} =
             Runtime.dispatch(rt, %{
               type: :"provider.switch",
               thread_id: thread_id,
               target_provider_instance_id: "prov-b",
               model_selection: ModelSelection.new("prov-b", "model-b")
             })

    assert Enum.find(
             Runtime.get_projection(rt, thread_id).context_handoffs,
             &(&1.id == handoff_id)
           ).status ==
             :ready

    {:ok, %{result: %{run_id: r_reset}}} =
      AdapterHarness.send_message(rt, thread_id, "Reset", fresh_context: true)

    assert_receive {:wire_messages, :prov_b, "Reset", reset_msgs}, 3_000
    assert reset_msgs == [%{"role" => "user", "content" => "Reset"}]
    refute_leaks(reset_msgs, ["A", "Reply to A", "Context handoff from previous provider"])

    proj_reset = wait_for_run(rt, thread_id, r_reset)
    assert Enum.find(proj_reset.context_handoffs, &(&1.id == handoff_id)).status == :superseded

    {:ok, %{result: %{run_id: r_next}}} = AdapterHarness.send_message(rt, thread_id, "Next")
    assert_receive {:wire_messages, :prov_b, "Next", next_msgs}, 3_000

    assert next_msgs == [
             %{"role" => "user", "content" => "Reset"},
             %{"role" => "assistant", "content" => "Reply to Reset"},
             %{"role" => "user", "content" => "Next"}
           ]

    refute_leaks(next_msgs, ["A", "Reply to A", "Context handoff from previous provider"])
    wait_for_run(rt, thread_id, r_next)
  end

  test "intentional handoff preserved after fresh_context: true, applied once, and not re-injected on turn 2" do
    test_pid = self()
    server_a = start_openai_server(test_pid, :prov_a)
    server_b = start_openai_server(test_pid, :prov_b)

    rt =
      start_runtime([
        {OpenAiCompatibleAdapter,
         %{instance_id: "prov-a", base_url: server_a.base_url, model: "model-a"}},
        {OpenAiCompatibleAdapter,
         %{instance_id: "prov-b", base_url: server_b.base_url, model: "model-b"}}
      ])

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-a")
    {:ok, %{result: %{run_id: r_a}}} = AdapterHarness.send_message(rt, thread_id, "A")
    assert_receive {:wire_messages, :prov_a, "A", _}, 3_000
    wait_for_run(rt, thread_id, r_a)

    assert {:ok, %{result: %{handoff_id: handoff1_id}}} =
             Runtime.dispatch(rt, %{
               type: :"provider.switch",
               thread_id: thread_id,
               target_provider_instance_id: "prov-b",
               model_selection: ModelSelection.new("prov-b", "model-b")
             })

    {:ok, %{result: %{run_id: r_reset}}} =
      AdapterHarness.send_message(rt, thread_id, "Reset", fresh_context: true)

    assert_receive {:wire_messages, :prov_b, "Reset", _}, 3_000
    wait_for_run(rt, thread_id, r_reset)

    {:ok, %{result: %{run_id: r_next}}} = AdapterHarness.send_message(rt, thread_id, "Next")
    assert_receive {:wire_messages, :prov_b, "Next", _}, 3_000
    wait_for_run(rt, thread_id, r_next)

    # Switch back to prov-a -> intentional handoff must carry Reset + Next, not A
    assert {:ok, %{result: %{handoff_id: handoff2_id}}} =
             Runtime.dispatch(rt, %{
               type: :"provider.switch",
               thread_id: thread_id,
               target_provider_instance_id: "prov-a",
               model_selection: ModelSelection.new("prov-a", "model-a")
             })

    proj_switched = Runtime.get_projection(rt, thread_id)

    assert Enum.find(proj_switched.context_handoffs, &(&1.id == handoff1_id)).status ==
             :superseded

    handoff2 = Enum.find(proj_switched.context_handoffs, &(&1.id == handoff2_id))
    assert handoff2.status == :ready
    assert handoff2.summary =~ "Reset"
    assert handoff2.summary =~ "Next"
    refute handoff2.summary =~ "A"

    # Turn 1 on prov-a applies handoff2 once
    {:ok, %{result: %{run_id: r_back1}}} = AdapterHarness.send_message(rt, thread_id, "Continue")
    assert_receive {:wire_messages, :prov_a, "Continue", [msg_back1]}, 3_000
    assert msg_back1["content"] =~ "Context handoff from previous provider:"
    assert msg_back1["content"] =~ "Reset"
    assert msg_back1["content"] =~ "Next"
    assert msg_back1["content"] =~ "User request:\nContinue"
    refute msg_back1["content"] =~ "[user] A"
    refute msg_back1["content"] =~ "Reply to A"

    proj_back1 = wait_for_run(rt, thread_id, r_back1)
    assert Enum.find(proj_back1.context_handoffs, &(&1.id == handoff2_id)).status == :applied

    # Turn 2 on prov-a does NOT re-inject the handoff banner
    {:ok, %{result: %{run_id: r_back2}}} = AdapterHarness.send_message(rt, thread_id, "Followup")
    assert_receive {:wire_messages, :prov_a, "Followup", msgs_back2}, 3_000
    refute_leaks(msgs_back2, ["Reply to A"])

    assert Enum.count(msgs_back2, &(&1["content"] =~ "Context handoff from previous provider")) ==
             1

    assert List.last(msgs_back2) == %{"role" => "user", "content" => "Followup"}
    wait_for_run(rt, thread_id, r_back2)
  end

  test "queued and deferred fresh_context: true supersede ready handoffs, and resolve_handoff_and_fork ignores legacy superseded/bound handoffs" do
    test_pid = self()

    controllable_handler = fn _headers, %{"messages" => messages} ->
      prompt = extract_prompt(List.last(messages)["content"])
      send(test_pid, {:wire_messages, :ctrl, prompt, messages, self()})

      if prompt == "Hold" do
        receive do
          :release_hold -> text_completion("Reply to Hold")
        after
          5_000 -> text_completion("Timed out")
        end
      else
        text_completion("Reply to #{prompt}")
      end
    end

    server_a = start_openai_server(test_pid, :prov_a, controllable_handler)
    server_b = start_openai_server(test_pid, :prov_b)

    rt =
      start_runtime([
        {OpenAiCompatibleAdapter,
         %{
           instance_id: "prov-a",
           base_url: server_a.base_url,
           model: "model-a",
           capabilities: no_fork_capabilities()
         }},
        {OpenAiCompatibleAdapter,
         %{instance_id: "prov-b", base_url: server_b.base_url, model: "model-b"}}
      ])

    # 1. defer_start + prepared-run.release supersedes ready handoff
    {:ok, t_defer} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-a")
    {:ok, %{result: %{run_id: r_a}}} = AdapterHarness.send_message(rt, t_defer, "A")
    assert_receive {:wire_messages, :ctrl, "A", _, _}, 3_000
    wait_for_run(rt, t_defer, r_a)

    assert {:ok, %{result: %{handoff_id: h_defer_id}}} =
             Runtime.dispatch(rt, %{
               type: :"provider.switch",
               thread_id: t_defer,
               target_provider_instance_id: "prov-b",
               model_selection: ModelSelection.new("prov-b", "model-b")
             })

    {:ok, %{result: %{run_id: r_defer, status: :preparing}}} =
      AdapterHarness.send_message(rt, t_defer, "Deferred Reset",
        fresh_context: true,
        dispatch_mode: %{
          type: :defer_start,
          workspace_strategy: %{type: :worktree, base_ref: "main"}
        }
      )

    # Not started yet, so handoff remains :ready until prepared-run.release
    assert Enum.find(Runtime.get_projection(rt, t_defer).context_handoffs, &(&1.id == h_defer_id)).status ==
             :ready

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"prepared-run.release",
               thread_id: t_defer,
               run_id: r_defer
             })

    assert_receive {:wire_messages, :prov_b, "Deferred Reset", defer_msgs}, 3_000
    assert defer_msgs == [%{"role" => "user", "content" => "Deferred Reset"}]
    refute_leaks(defer_msgs, ["A", "Reply to A", "Context handoff from previous provider"])
    proj_defer = wait_for_run(rt, t_defer, r_defer)
    assert Enum.find(proj_defer.context_handoffs, &(&1.id == h_defer_id)).status == :superseded

    # 2. Queued promotion supersedes ready handoff
    {:ok, t_queue} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-a")
    {:ok, %{result: %{run_id: r_hold}}} = AdapterHarness.send_message(rt, t_queue, "Hold")
    assert_receive {:wire_messages, :ctrl, "Hold", _, hold_pid}, 3_000

    {:ok, %{result: %{run_id: r_queued, status: :queued}}} =
      AdapterHarness.send_message(rt, t_queue, "Queued Reset",
        fresh_context: true,
        dispatch_mode: %{type: :queue_after_active}
      )

    stale_q_handoff = %ContextHandoff{
      id: Ids.context_handoff_id(),
      thread_id: t_queue,
      source_provider_instance_id: "prov-b",
      target_provider_instance_id: "prov-a",
      summary: "[user] Stale queued secret",
      messages: [%{role: :user, text: "Stale queued secret"}],
      status: :ready,
      created_at: DateTime.utc_now(),
      updated_at: DateTime.utc_now()
    }

    assert {:ok, _} =
             Orchestrator.commit_under_lock(rt.orchestrator, t_queue, fn _proj ->
               %{
                 events: [
                   %DomainEvent{
                     type: :"context-handoff.updated",
                     thread_id: t_queue,
                     provider_instance_id: "prov-a",
                     occurred_at: DateTime.utc_now(),
                     payload: stale_q_handoff
                   }
                 ],
                 effects: []
               }
             end)

    send(hold_pid, :release_hold)
    wait_for_run(rt, t_queue, r_hold)

    assert_receive {:wire_messages, :ctrl, "Queued Reset", queued_msgs, _}, 3_000
    assert queued_msgs == [%{"role" => "user", "content" => "Queued Reset"}]

    refute_leaks(queued_msgs, [
      "Hold",
      "Stale queued secret",
      "Context handoff from previous provider"
    ])

    proj_queue = wait_for_run(rt, t_queue, r_queued)

    assert Enum.find(proj_queue.context_handoffs, &(&1.id == stale_q_handoff.id)).status ==
             :superseded

    # 3a. resolve_handoff_and_fork/2 ignores legacy :ready handoff referenced by :superseded ContextTransfer
    {:ok,
     %{
       result: %{
         thread_id: fork_legacy,
         resolution: :handoff,
         transfer_id: xfr_legacy_id,
         handoff_id: h_legacy_id
       }
     }} = Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: t_queue})

    assert {:ok, _} =
             Orchestrator.commit_under_lock(rt.orchestrator, fork_legacy, fn proj ->
               xfr = Enum.find(proj.context_transfers, &(&1.id == xfr_legacy_id))

               %{
                 events: [
                   %DomainEvent{
                     type: :"context-transfer.updated",
                     thread_id: fork_legacy,
                     provider_instance_id: "prov-a",
                     occurred_at: DateTime.utc_now(),
                     payload: %{
                       xfr
                       | status: :superseded,
                         error: "Legacy pre-fix reset",
                         updated_at: DateTime.utc_now()
                     }
                   }
                 ],
                 effects: []
               }
             end)

    {:ok, %{result: %{run_id: r_legacy}}} =
      AdapterHarness.send_message(rt, fork_legacy, "After legacy")

    assert_receive {:wire_messages, :ctrl, "After legacy", legacy_msgs, _}, 3_000
    assert legacy_msgs == [%{"role" => "user", "content" => "After legacy"}]
    refute_leaks(legacy_msgs, ["Queued Reset", "Context handoff from previous provider"])
    proj_legacy = wait_for_run(rt, fork_legacy, r_legacy)
    assert Enum.find(proj_legacy.context_handoffs, &(&1.id == h_legacy_id)).status == :ready

    # 3b. resolve_handoff_and_fork/2 and load_provider_thread/8 ignore :ready handoff when existing_pt is bound
    {:ok, t_bound} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-b")
    {:ok, %{result: %{run_id: r_b1}}} = AdapterHarness.send_message(rt, t_bound, "Bound 1")
    assert_receive {:wire_messages, :prov_b, "Bound 1", _}, 3_000
    wait_for_run(rt, t_bound, r_b1)

    stale_bound_handoff = %ContextHandoff{
      id: Ids.context_handoff_id(),
      thread_id: t_bound,
      source_provider_instance_id: "prov-a",
      target_provider_instance_id: "prov-b",
      summary: "[user] Secret bound leak",
      messages: [%{role: :user, text: "Secret bound leak"}],
      status: :ready,
      created_at: DateTime.utc_now(),
      updated_at: DateTime.utc_now()
    }

    assert {:ok, _} =
             Orchestrator.commit_under_lock(rt.orchestrator, t_bound, fn _proj ->
               %{
                 events: [
                   %DomainEvent{
                     type: :"context-handoff.updated",
                     thread_id: t_bound,
                     provider_instance_id: "prov-b",
                     occurred_at: DateTime.utc_now(),
                     payload: stale_bound_handoff
                   }
                 ],
                 effects: []
               }
             end)

    # Loaded existing_pt path
    {:ok, %{result: %{run_id: r_b2}}} = AdapterHarness.send_message(rt, t_bound, "Bound 2")
    assert_receive {:wire_messages, :prov_b, "Bound 2", b2_msgs}, 3_000
    refute_leaks(b2_msgs, ["Secret bound leak", "Context handoff from previous provider"])
    proj_b2 = wait_for_run(rt, t_bound, r_b2)

    assert Enum.find(proj_b2.context_handoffs, &(&1.id == stale_bound_handoff.id)).status ==
             :ready

    # Resumed existing_pt path (after detach)
    bound_session =
      Enum.find(
        SessionManager.list_sessions(rt.session_manager),
        &(&1.instance_id == "prov-b" and MapSet.member?(&1.thread_ids, t_bound))
      )

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: t_bound,
               provider_session_id: bound_session.id
             })

    AdapterHarness.wait_for_projection(rt, t_bound, fn p ->
      Enum.any?(p.provider_sessions, &(&1.id == bound_session.id and &1.status == :closed))
    end)

    {:ok, %{result: %{run_id: r_b3}}} = AdapterHarness.send_message(rt, t_bound, "Bound 3")
    assert_receive {:wire_messages, :prov_b, "Bound 3", b3_msgs}, 3_000
    refute_leaks(b3_msgs, ["Secret bound leak", "Context handoff from previous provider"])
    proj_b3 = wait_for_run(rt, t_bound, r_b3)

    assert Enum.find(proj_b3.context_handoffs, &(&1.id == stale_bound_handoff.id)).status ==
             :ready
  end

  test "thread.fork rejects while source run checkpoint_pending: true, allows from_checkpoint_id, and succeeds once captured" do
    caps =
      Capabilities.new(
        sessions: [supports_provider_switching_via_handoff: true],
        threads: [can_fork_thread: true, can_fork_from_turn: true],
        checkpointing: [app_can_checkpoint_filesystem: true]
      )

    {:ok, rt} =
      AdapterHarness.start(
        adapters: [
          {ScriptedAdapter, %{instance_id: "prov-cp", driver: :claude, capabilities: caps}}
        ],
        auto_run_workers: false
      )

    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, src} = AdapterHarness.create_thread(rt, provider_instance_id: "prov-cp")

    # Run 1 completes and captures checkpoint cp1
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, src, "Turn 1")
    assert EffectWorker.run_once(rt.workers.turns) == true

    AdapterHarness.wait_for_projection(rt, src, fn p ->
      Enum.any?(p.runs, &(&1.id == r1 and &1.status == :completed))
    end)

    assert EffectWorker.run_once(rt.workers.housekeeping) == true

    proj1 =
      AdapterHarness.wait_for_projection(rt, src, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    [cp1] = proj1.checkpoints
    assert cp1.run_id == r1

    # Run 2 completes on :turns lane, leaving checkpoint_pending: true
    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, src, "Turn 2")
    assert EffectWorker.run_once(rt.workers.turns) == true

    proj2 =
      AdapterHarness.wait_for_projection(rt, src, fn p ->
        Enum.any?(p.runs, &(&1.id == r2 and &1.status == :completed))
      end)

    assert Enum.find(proj2.runs, &(&1.id == r2)).checkpoint_pending == true

    # Default fork and from_run_id targeting r2 both fail with :source_checkpoint_pending
    assert {:error, :source_checkpoint_pending} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: src})

    assert {:error, :source_checkpoint_pending} =
             Runtime.dispatch(rt, %{
               type: :"thread.fork",
               source_thread_id: src,
               from_run_id: r2
             })

    # from_checkpoint_id pointing at earlier captured run r1 succeeds
    assert {:ok, %{result: %{thread_id: fork_cp1}}} =
             Runtime.dispatch(rt, %{
               type: :"thread.fork",
               source_thread_id: src,
               from_checkpoint_id: cp1.id
             })

    fork_cp1_proj = Runtime.get_projection(rt, fork_cp1)
    assert [xfr1] = fork_cp1_proj.context_transfers
    assert xfr1.source_point.run_id == r1

    # Run :housekeeping to emit :"checkpoint.captured" for r2 -> clears checkpoint_pending
    assert EffectWorker.run_once(rt.workers.housekeeping) == true

    proj2_captured =
      AdapterHarness.wait_for_projection(rt, src, fn p ->
        Enum.any?(p.runs, &(&1.id == r2 and not &1.checkpoint_pending))
      end)

    assert Enum.find(proj2_captured.runs, &(&1.id == r2)).checkpoint_pending == false

    # Default fork now succeeds and points at r2
    assert {:ok, %{result: %{thread_id: fork_default}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: src})

    fork_default_proj = Runtime.get_projection(rt, fork_default)
    assert [xfr2] = fork_default_proj.context_transfers
    assert xfr2.source_point.run_id == r2
  end
end
