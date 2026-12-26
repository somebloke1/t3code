defmodule T3Code.Provider.OpenAiCompatibleAdapterContractTest do
  use ExUnit.Case, async: true
  use T3Code.ProviderTesting.AdapterContract

  alias T3Code.Orchestration.{EventSink, Runtime}
  alias T3Code.Provider.{AcpAdapter, OpenAiCompatibleAdapter, SessionManager}
  alias T3Code.ProviderTesting.AdapterHarness

  @fake_acp_script Path.expand("../../support/fake_acp_agent.mjs", __DIR__)
  @tool_definitions [
    %{
      type: "function",
      function: %{name: "echo_value", parameters: %{"type" => "object"}}
    }
  ]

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

          case handler.(headers, req) do
            {:json, status, extra_headers, resp_map} ->
              resp_body = JSON.encode!(resp_map)
              send_response(sock, status, "application/json", extra_headers, resp_body)

            {:sse, chunks} ->
              send_sse_response(sock, chunks)
          end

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
      extra =
        Enum.map_join(extra_headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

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

    defp send_sse_response(sock, chunks) do
      body =
        Enum.map_join(chunks, "", fn
          :done -> "data: [DONE]\n\n"
          map when is_map(map) -> "data: #{JSON.encode!(map)}\n\n"
        end)

      response =
        "HTTP/1.1 200 OK\r\n" <>
          "Content-Type: text/event-stream\r\n" <>
          "Content-Length: #{byte_size(body)}\r\n" <>
          "Connection: close\r\n" <>
          "\r\n" <>
          body

      :gen_tcp.send(sock, response)
    end
  end

  @impl true
  def adapter_spec do
    server =
      FakeOpenAiServer.start(fn _headers, req ->
        last_user =
          req["messages"]
          |> Enum.reverse()
          |> Enum.find(&(&1["role"] == "user"))

        {:json, 200, [],
         %{
           "id" => "chatcmpl_contract",
           "choices" => [
             %{
               "index" => 0,
               "finish_reason" => "stop",
               "message" => %{
                 "role" => "assistant",
                 "content" => "OpenAI(#{last_user["content"]})"
               }
             }
           ]
         }}
      end)

    on_exit(fn -> FakeOpenAiServer.stop(server) end)

    {OpenAiCompatibleAdapter,
     %{
       instance_id: "openai-compat-contract",
       driver: :openai_compatible,
       base_url: server.base_url,
       default_model: "qwen-stub"
     }}
  end

  test "supports SSE streaming with reasoning_content, incremental assistant text, and authorization header" do
    test_pid = self()

    server =
      FakeOpenAiServer.start(fn headers, req ->
        send(test_pid, {:http_req, headers, req})

        {:sse,
         [
           %{"choices" => [%{"delta" => %{"reasoning_content" => "Step 1. "}}]},
           %{"choices" => [%{"delta" => %{"content" => "Hello "}}]},
           %{"choices" => [%{"delta" => %{"content" => "stream!"}, "finish_reason" => "stop"}]},
           :done
         ]}
      end)

    on_exit(fn -> FakeOpenAiServer.stop(server) end)

    cfg =
      %{
        instance_id: "openai-sse",
        driver: :openai_compatible,
        base_url: server.base_url,
        default_model: "qwen-sse",
        stream: true
      }
      |> Map.put(:api_key, "test-cred-123")

    {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "openai-sse",
        model: "Default"
      )

    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Stream this")

    assert_receive {:http_req, headers, req}, 3_000
    assert headers["authorization"] == "Bearer" <> " " <> "test-cred-123"
    assert req["stream"] == true
    assert req["model"] == "qwen-sse"

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    assert Enum.any?(
             proj.messages,
             &(&1.run_id == r1 and &1.role == :assistant and &1.text == "Hello stream!" and
                 not &1.streaming)
           )

    assert Enum.any?(
             proj.turn_items,
             &(&1.run_id == r1 and &1.type == :reasoning and &1.payload[:text] == "Step 1. ")
           )
  end

  test "maps OpenAI tool_calls to dynamic_tool turn items and runs multi-step tool loop with tool_executor" do
    server =
      FakeOpenAiServer.start(fn _headers, req ->
        has_tool_result? = Enum.any?(req["messages"], &(&1["role"] == "tool"))

        if not has_tool_result? do
          {:json, 200, [],
           %{
             "choices" => [
               %{
                 "index" => 0,
                 "finish_reason" => "tool_calls",
                 "message" => %{
                   "role" => "assistant",
                   "content" => "",
                   "tool_calls" => [
                     %{
                       "id" => "call_add_1",
                       "type" => "function",
                       "function" => %{
                         "name" => "add_numbers",
                         "arguments" => ~s({"a":20,"b":22})
                       }
                     }
                   ]
                 }
               }
             ]
           }}
        else
          tool_msg = Enum.find(req["messages"], &(&1["role"] == "tool"))

          {:json, 200, [],
           %{
             "choices" => [
               %{
                 "index" => 0,
                 "finish_reason" => "stop",
                 "message" => %{
                   "role" => "assistant",
                   "content" => "Sum is #{tool_msg["content"]}"
                 }
               }
             ]
           }}
        end
      end)

    on_exit(fn -> FakeOpenAiServer.stop(server) end)

    tools = [
      %{
        "type" => "function",
        "function" => %{
          "name" => "add_numbers",
          "description" => "Adds two integers",
          "parameters" => %{
            "type" => "object",
            "properties" => %{"a" => %{"type" => "integer"}, "b" => %{"type" => "integer"}},
            "required" => ["a", "b"]
          }
        }
      }
    ]

    cfg = %{
      instance_id: "openai-tools",
      driver: :openai_compatible,
      base_url: server.base_url,
      default_model: "qwen-tools",
      tools: tools,
      tool_executor: fn "add_numbers", %{"a" => a, "b" => b} -> {:ok, %{sum: a + b}} end
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "openai-tools")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Add 20 and 22")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    tool_item =
      Enum.find(proj.turn_items, &(&1.type == :dynamic_tool and &1.title == "add_numbers"))

    assert tool_item != nil
    assert tool_item.status == :completed
    assert tool_item.payload.arguments == %{"a" => 20, "b" => 22}
    assert tool_item.payload.output == %{sum: 42}

    assert Enum.any?(
             proj.messages,
             &(&1.run_id == r1 and &1.role == :assistant and &1.text =~ ~s("sum":42))
           )
  end

  test "asks once per declared tool call and returns rejected calls to the provider" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      case Enum.filter(messages, &(&1["role"] == "tool")) do
        [] ->
          tool_completion([
            tool_call("unknown", "other_function", "{}"),
            Map.put(tool_call("non_function", "echo_value", "{}"), "type", "custom"),
            tool_call("invalid", "echo_value", "[]"),
            tool_call("malformed", "echo_value", "{"),
            tool_call("approved", "echo_value", ~s({"value":1})),
            tool_call("denied", "echo_value", ~s({"value":2}))
          ])

        outputs ->
          send(test_pid, {:tool_outputs, outputs})
          text_completion("Finished")
      end
    end

    {rt, instance_id} = start_tool_runtime(server)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Use tools")
    approval = wait_for_approval(rt, thread_id)
    assert approval.native_request_ref.native_id == "approved"
    assert approval.prompt =~ ~s({"value":1})
    assert [:accept, :decline] == Enum.map(approval.options, & &1.decision)
    assert [%{status: :waiting}] = Runtime.get_projection(rt, thread_id).runs

    [session] = SessionManager.list_sessions(rt.session_manager)

    assert {:error, :runtime_request_not_pending} =
             OpenAiCompatibleAdapter.respond_to_runtime_request(session.pid, %{
               thread_id: "another-thread",
               request_id: approval.id,
               decision: :accept
             })

    refute_received {:tool_executed, _, _}
    assert {:ok, _} = respond_to_approval(rt, thread_id, approval.id, :accept)
    assert_receive {:tool_executed, "echo_value", %{"value" => 1}}, 3_000

    decline = wait_for_approval(rt, thread_id)
    assert decline.id != approval.id
    assert decline.native_request_ref.native_id == "denied"

    assert {:error, {:runtime_request_not_pending, :resolved}} =
             respond_to_approval(rt, thread_id, approval.id, :accept)

    assert {:ok, _} = respond_to_approval(rt, thread_id, decline.id, :decline)
    assert_receive {:tool_outputs, outputs}, 3_000

    assert Enum.map(outputs, & &1["tool_call_id"]) ==
             ~w(unknown non_function invalid malformed approved denied)

    assert Enum.map(outputs, &JSON.decode!(&1["content"])) == [
             %{"error" => "Tool is not a declared function."},
             %{"error" => "Tool is not a declared function."},
             %{"error" => "Tool arguments must be a JSON object."},
             %{"error" => "Tool arguments must be a JSON object."},
             %{"value" => 1},
             %{"error" => "Tool call was declined."}
           ]

    projection = wait_for_run(rt, thread_id, run_id, :completed)
    assert Enum.map(projection.runtime_requests, & &1.decision) == [:accept, :decline]
    refute_received {:tool_executed, _, _}
  end

  test "interrupts a tool awaiting approval and rejects a late decision" do
    server = fn _headers, _req -> tool_completion([tool_call("blocked", "echo_value", "{}")]) end
    {rt, instance_id} = start_tool_runtime(server)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt, provider_instance_id: instance_id, runtime_mode: :auto)

    {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Wait")
    request = wait_for_approval(rt, thread_id)
    %{pid: worker_pid} = active_worker(rt)
    monitor = Process.monitor(worker_pid)

    assert {:ok, _} =
             Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: run_id})

    assert_receive {:DOWN, ^monitor, :process, ^worker_pid, :killed}, 3_000
    projection = wait_for_run(rt, thread_id, run_id, :interrupted)
    assert [%{id: id, status: :cancelled}] = projection.runtime_requests
    assert id == request.id

    assert Enum.any?(
             projection.turn_items,
             &(&1.type == :dynamic_tool and &1.status == :interrupted)
           )

    assert {:error, {:runtime_request_not_pending, :cancelled}} =
             respond_to_approval(rt, thread_id, request.id, :accept)

    refute_received {:tool_executed, _, _}
  end

  test "deletion cancels an approval response still queued for delivery" do
    server = fn _headers, _req -> tool_completion([tool_call("approved", "echo_value", "{}")]) end
    {rt, instance_id} = start_tool_runtime(server, %{}, auto_run_workers: false)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, _} = AdapterHarness.send_message(rt, thread_id, "Approve then delete")
    Runtime.drain_effects(rt)
    request = wait_for_approval(rt, thread_id)
    assert {:ok, _} = respond_to_approval(rt, thread_id, request.id, :accept)
    assert {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.delete", thread_id: thread_id})

    assert Enum.any?(
             Runtime.list_effects(rt, thread_id: thread_id, status: :cancelled),
             &(&1.request.type == :"runtime-request.respond" and
                 &1.request.request_id == request.id)
           )

    Runtime.drain_effects(rt)
    assert SessionManager.list_sessions(rt.session_manager) == []
    refute_received {:tool_executed, _, _}
  end

  test "only delivers committed approvals and consumes a response queued behind Stop" do
    server = fn _headers, _req -> tool_completion([tool_call("pending", "echo_value", "{}")]) end
    {rt, instance_id} = start_tool_runtime(server, %{}, auto_run_workers: false)

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Use a tool")
    Runtime.drain_effects(rt)
    request = wait_for_approval(rt, thread_id)
    {:live, session_id, _} = request.response_capability

    assert {:ok, _} =
             EventSink.write_with_effects(rt.event_sink, %{
               thread_id: thread_id,
               effects: [
                 %{
                   request: %{
                     type: :"runtime-request.respond",
                     provider_session_id: session_id,
                     request_id: request.id,
                     decision: :accept
                   }
                 }
               ]
             })

    Runtime.drain_effects(rt)
    assert %{pending_approval: %{request: ^request}} = active_worker(rt)
    refute_received {:tool_executed, _, _}

    assert {:ok, _} =
             Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: run_id})

    assert {:ok, _} = respond_to_approval(rt, thread_id, request.id, :accept)
    Runtime.drain_effects(rt)
    wait_for_run(rt, thread_id, run_id, :interrupted)

    responses =
      Runtime.list_effects(rt, thread_id: thread_id)
      |> Enum.filter(&(&1.request.type == :"runtime-request.respond"))

    assert Enum.map(responses, &{&1.status, &1.attempt_count}) == [
             {:completed, 1},
             {:completed, 1}
           ]

    refute_received {:tool_executed, _, _}
  end

  for timing <- [:before_detach, :after_detach] do
    @tag release: timing
    test "rejects a late HTTP tool call on a deleted thread (#{timing})", %{release: timing} do
      test_pid = self()

      server = fn _headers, _req ->
        send(test_pid, {:http_paused, self()})

        receive do
          :release -> tool_completion([tool_call("late", "echo_value", "{}")])
        after
          5_000 -> text_completion("Fixture timed out")
        end
      end

      {rt, instance_id} = start_tool_runtime(server, %{}, auto_run_workers: false)
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
      {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Pause")
      Runtime.drain_effects(rt)

      assert_receive {:http_paused, http_pid}, 3_000
      [session] = SessionManager.list_sessions(rt.session_manager)
      %{pid: worker_pid} = active_worker(rt)
      session_monitor = Process.monitor(session.pid)
      worker_monitor = Process.monitor(worker_pid)

      assert {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.delete", thread_id: thread_id})
      assert [%{id: ^run_id, status: :cancelled}] = Runtime.get_projection(rt, thread_id).runs

      case timing do
        :before_detach ->
          send(http_pid, :release)
          assert_receive {:DOWN, ^worker_monitor, :process, ^worker_pid, :normal}, 3_000
          assert Process.alive?(session.pid)
          Runtime.drain_effects(rt)
          assert_receive {:DOWN, ^session_monitor, :process, _, :normal}, 3_000

        :after_detach ->
          Runtime.drain_effects(rt)
          assert_receive {:DOWN, ^session_monitor, :process, _, :normal}, 3_000
          assert_receive {:DOWN, ^worker_monitor, :process, ^worker_pid, :killed}, 3_000
          send(http_pid, :release)
      end

      assert SessionManager.list_sessions(rt.session_manager) == []
      refute_received {:tool_executed, _, _}
    end
  end

  for closing <- [:normal, :crash] do
    @tag closing: closing
    test "session exit stops an already executing callback (#{closing})", %{closing: closing} do
      test_pid = self()

      server = fn _headers, _req ->
        tool_completion([tool_call("running", "echo_value", "{}")])
      end

      executor = fn "echo_value", %{} ->
        send(test_pid, {:tool_running, self()})

        receive do
          :continue ->
            send(test_pid, :tool_continued)
            {:ok, %{}}
        after
          5_000 -> {:error, :fixture_timed_out}
        end
      end

      {rt, instance_id} = start_tool_runtime(server, %{tool_executor: executor})
      {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
      {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, "Run tool")
      assert_receive {:tool_running, worker}, 3_000
      [session] = SessionManager.list_sessions(rt.session_manager)
      worker_monitor = Process.monitor(worker)

      case closing do
        :normal ->
          assert :ok = OpenAiCompatibleAdapter.close_session(session.pid)

        :crash ->
          Process.exit(session.pid, :kill)
      end

      assert_receive {:DOWN, ^worker_monitor, :process, ^worker, :killed}, 3_000
      wait_for_run(rt, thread_id, run_id, :failed)
      refute_received :tool_continued
    end
  end

  test "deletion cancels only the departing thread's approval in a shared session" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      cond do
        Enum.any?(messages, &(&1["role"] == "tool")) ->
          text_completion("Finished")

        List.last(messages)["content"] == "Keep working" ->
          send(test_pid, {:survivor_http_paused, self()})

          receive do
            :release ->
              tool_completion([
                tool_call("unknown", "other_function", "{}"),
                tool_call("surviving", "echo_value", ~s({"value":"surviving"}))
              ])
          after
            5_000 -> text_completion("Fixture timed out")
          end

        true ->
          tool_completion([tool_call("departing", "echo_value", ~s({"value":"departing"}))])
      end
    end

    {rt, instance_id} = start_tool_runtime(server, %{}, auto_run_workers: false)
    {:ok, survivor} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    {:ok, %{result: %{run_id: surviving_run}}} =
      AdapterHarness.send_message(rt, survivor, "Keep working")

    Runtime.drain_effects(rt)
    assert_receive {:survivor_http_paused, http_pid}, 3_000

    {:ok, departing} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, _} = AdapterHarness.send_message(rt, departing, "Await approval")
    Runtime.drain_effects(rt)
    request = wait_for_approval(rt, departing)
    assert request.native_request_ref.native_id == "departing"

    [session] = SessionManager.list_sessions(rt.session_manager)
    assert session.thread_ids == MapSet.new([survivor, departing])

    departing_worker =
      :sys.get_state(session.pid).active_workers
      |> Map.fetch!(request.provider_turn_id)
      |> Map.fetch!(:pid)

    departing_monitor = Process.monitor(departing_worker)
    assert {:ok, _} = Runtime.dispatch(rt, %{type: :"thread.delete", thread_id: departing})
    Runtime.drain_effects(rt)
    assert_receive {:DOWN, ^departing_monitor, :process, ^departing_worker, :killed}, 3_000
    assert {:ok, remaining_session} = SessionManager.get_session(rt.session_manager, session.id)
    assert remaining_session.pid == session.pid
    assert remaining_session.thread_ids == MapSet.new([survivor])

    assert {:error, {:runtime_request_not_pending, :cancelled}} =
             respond_to_approval(rt, departing, request.id, :accept)

    assert Enum.any?(
             Runtime.get_projection(rt, departing).turn_items,
             &(&1.type == :dynamic_tool and &1.status == :cancelled)
           )

    send(http_pid, :release)
    assert_receive {:tool_executed, "echo_value", %{"value" => "surviving"}}, 3_000
    projection = wait_for_run(rt, survivor, surviving_run, :completed)
    assert projection.runtime_requests == []

    assert Enum.any?(
             projection.turn_items,
             &(&1.title == "other_function" and &1.status == :failed)
           )

    refute_received {:tool_executed, _, _}
  end

  test "an HTTP thread detaches during approval and reloads its completed conversation" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})

      if prompt == "Wait for approval" do
        tool_completion([tool_call("abandoned", "echo_value", "{}")])
      else
        text_completion("Reply to #{prompt}")
      end
    end

    {rt, instance_id} = start_tool_runtime(server)

    {:ok, departing} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, survivor} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

    for {thread_id, text} <- [{departing, "Departing context"}, {survivor, "Surviving context"}] do
      {:ok, %{result: %{run_id: run_id}}} = AdapterHarness.send_message(rt, thread_id, text)
      assert_receive {:wire_messages, ^text, [%{"role" => "user", "content" => ^text}]}, 3_000
      wait_for_run(rt, thread_id, run_id, :completed)
    end

    [session] = SessionManager.list_sessions(rt.session_manager)
    initial = Runtime.get_projection(rt, departing)

    {:ok, %{result: %{run_id: interrupted_run}}} =
      AdapterHarness.send_message(rt, departing, "Wait for approval")

    request = wait_for_approval(rt, departing)
    %{pid: worker_pid} = active_worker(rt)
    worker_monitor = Process.monitor(worker_pid)

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: departing,
               provider_session_id: session.id
             })

    assert_receive {:DOWN, ^worker_monitor, :process, ^worker_pid, :killed}, 3_000

    detached =
      AdapterHarness.wait_for_projection(rt, departing, fn p ->
        match?([%{status: :closed}], p.provider_sessions)
      end)

    assert %{status: :interrupted} = Enum.find(detached.runs, &(&1.id == interrupted_run))
    assert [%{id: request_id, status: :cancelled}] = detached.runtime_requests
    assert request_id == request.id
    refute_received {:tool_executed, _, _}

    assert {:ok, remaining} = SessionManager.get_session(rt.session_manager, session.id)
    assert remaining.pid == session.pid
    assert remaining.thread_ids == MapSet.new([survivor])

    {:ok, %{result: %{run_id: return_run}}} = AdapterHarness.send_message(rt, departing, "Return")

    assert_receive {:wire_messages, "Return",
                    [
                      %{"role" => "user", "content" => "Departing context"},
                      %{"role" => "assistant", "content" => "Reply to Departing context"},
                      %{"role" => "user", "content" => "Return"}
                    ]},
                   3_000

    returned = wait_for_run(rt, departing, return_run, :completed)
    assert returned.thread.active_provider_thread_id == initial.thread.active_provider_thread_id
    assert [%{id: session_id, status: :ready, detached_at: nil}] = returned.provider_sessions
    assert session_id == session.id

    {:ok, %{result: %{run_id: survivor_run}}} =
      AdapterHarness.send_message(rt, survivor, "Continue")

    assert_receive {:wire_messages, "Continue",
                    [
                      %{"role" => "user", "content" => "Surviving context"},
                      %{"role" => "assistant", "content" => "Reply to Surviving context"},
                      %{"role" => "user", "content" => "Continue"}
                    ]},
                   3_000

    wait_for_run(rt, survivor, survivor_run, :completed)

    assert [%{status: :completed, attempt_count: 1}] =
             Enum.filter(
               Runtime.list_effects(rt, thread_id: departing),
               &match?(%{type: :"provider-turn.start", run_id: ^return_run}, &1.request)
             )
  end

  test "switching a native fork to ACP keeps the source's streamed tool history" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(Enum.filter(messages, &(&1["role"] == "user")))["content"]
      send(test_pid, {:wire_messages, prompt, messages})

      case messages do
        [%{"role" => "user", "content" => "Original"}] ->
          {:sse,
           [
             %{
               "choices" => [
                 %{
                   "delta" => %{
                     "tool_calls" => [
                       Map.put(tool_call("streamed", "echo_", ~s({"value":)), "index", 0)
                     ]
                   }
                 }
               ]
             },
             %{
               "choices" => [
                 %{
                   "delta" => %{
                     "tool_calls" => [
                       %{"index" => 0, "function" => %{"name" => "value", "arguments" => ~s(42})}}
                     ]
                   },
                   "finish_reason" => "tool_calls"
                 }
               ]
             },
             :done
           ]}

        _ ->
          {:sse,
           [
             %{
               "choices" => [
                 %{"delta" => %{"content" => "Reply: #{prompt}"}, "finish_reason" => "stop"}
               ]
             },
             :done
           ]}
      end
    end

    {rt, instance_id} = start_tool_runtime(server, %{stream: true}, auto_run_workers: false)

    assert :ok =
             Runtime.register_adapter(rt, AcpAdapter, %{
               instance_id: "local-acp",
               command: System.find_executable("node"),
               args: [@fake_acp_script]
             })

    {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, %{result: %{run_id: source_run}}} = AdapterHarness.send_message(rt, source, "Original")
    Runtime.drain_effects(rt)
    assert_receive {:tool_executed, "echo_value", %{"value" => 42}}, 3_000
    wait_for_run(rt, source, source_run, :completed)

    assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: fork_run}}} = AdapterHarness.send_message(rt, fork, "Fork only")
    Runtime.drain_effects(rt)
    assert_receive {:wire_messages, "Fork only", fork_messages}, 3_000

    assert {shared_history, [%{"role" => "user", "content" => "Fork only"}]} =
             Enum.split(fork_messages, 4)

    assert Enum.map(shared_history, & &1["role"]) == ~w(user assistant tool assistant)
    assert Enum.at(shared_history, 2)["tool_call_id"] == "streamed"
    assert JSON.decode!(Enum.at(shared_history, 2)["content"]) == %{"value" => 42}
    assert List.last(shared_history)["content"] == "Reply: Original"
    wait_for_run(rt, fork, fork_run, :completed)

    [session] = SessionManager.list_sessions(rt.session_manager)
    assert session.thread_ids == MapSet.new([source, fork])

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider.switch",
               thread_id: fork,
               target_provider_instance_id: "local-acp"
             })

    Runtime.drain_effects(rt)
    assert {:ok, remaining_session} = SessionManager.get_session(rt.session_manager, session.id)
    assert remaining_session.pid == session.pid
    assert remaining_session.thread_ids == MapSet.new([source])

    {:ok, %{result: %{run_id: acp_run}}} = AdapterHarness.send_message(rt, fork, "Use ACP")
    Runtime.drain_effects(rt)
    acp_projection = wait_for_run(rt, fork, acp_run, :completed)
    assert Enum.any?(acp_projection.messages, &(&1.run_id == acp_run and &1.text =~ "ACP("))

    {:ok, %{result: %{run_id: next_source_run}}} =
      AdapterHarness.send_message(rt, source, "Continue original")

    Runtime.drain_effects(rt)
    assert_receive {:wire_messages, "Continue original", source_messages}, 3_000

    assert source_messages ==
             shared_history ++ [%{"role" => "user", "content" => "Continue original"}]

    wait_for_run(rt, source, next_source_run, :completed)
    refute_received {:tool_executed, _, _}
  end

  test "classifies HTTP 429 with Retry-After as :usage_limit and holds queued turns" do
    server =
      FakeOpenAiServer.start(fn _headers, _req ->
        {:json, 429, [{"Retry-After", "120"}],
         %{"error" => %{"message" => "Rate limit exceeded"}}}
      end)

    on_exit(fn -> FakeOpenAiServer.stop(server) end)

    cfg = %{
      instance_id: "openai-429",
      driver: :openai_compatible,
      base_url: server.base_url,
      default_model: "qwen-429"
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "openai-429")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Trigger 429")

    proj =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r1 and &1.status == :failed))
      end)

    run = Enum.find(proj.runs, &(&1.id == r1))
    assert run.failure.class == :usage_limit
    assert run.failure.code == "429"
    assert {:ok, %DateTime{}, 0} = DateTime.from_iso8601(run.failure.reset_at)
  end

  test "interrupts an in-flight HTTP completion and settles the run as :interrupted" do
    test_pid = self()

    server =
      FakeOpenAiServer.start(fn _headers, _req ->
        send(test_pid, :http_started)
        Process.sleep(5_000)

        {:json, 200, [],
         %{
           "choices" => [
             %{
               "finish_reason" => "stop",
               "message" => %{"role" => "assistant", "content" => "late"}
             }
           ]
         }}
      end)

    on_exit(fn -> FakeOpenAiServer.stop(server) end)

    cfg = %{
      instance_id: "openai-slow",
      driver: :openai_compatible,
      base_url: server.base_url,
      default_model: "qwen-slow"
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: "openai-slow")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Slow turn")
    assert_receive :http_started, 3_000

    {:ok, _} = Runtime.dispatch(rt, %{type: :"run.interrupt", thread_id: thread_id, run_id: r1})

    settled =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runs, &(&1.id == r1 and &1.status == :interrupted))
      end)

    assert Enum.find(settled.runs, &(&1.id == r1)).status == :interrupted
  end

  test "restores the kept conversation after rollback and full session close" do
    test_pid = self()

    server =
      FakeOpenAiServer.start(fn _headers, req ->
        send(test_pid, {:seen_messages, req["messages"]})
        last_user = req["messages"] |> Enum.reverse() |> Enum.find(&(&1["role"] == "user"))

        {:json, 200, [],
         %{
           "choices" => [
             %{
               "finish_reason" => "stop",
               "message" => %{"role" => "assistant", "content" => "Ack: #{last_user["content"]}"}
             }
           ]
         }}
      end)

    on_exit(fn -> FakeOpenAiServer.stop(server) end)

    cfg = %{
      instance_id: "openai-fork-rb",
      driver: :openai_compatible,
      base_url: server.base_url,
      default_model: "qwen-fork"
    }

    {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
    on_exit(fn -> Runtime.stop(rt) end)

    {:ok, t1} = AdapterHarness.create_thread(rt, provider_instance_id: "openai-fork-rb")
    {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, t1, "Fact one")
    assert_receive {:seen_messages, _}, 3_000

    p1 =
      AdapterHarness.wait_for_projection(rt, t1, fn p ->
        Enum.any?(
          p.runs,
          &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
        )
      end)

    cp1 = hd(p1.checkpoints)

    {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, t1, "Fact two")
    assert_receive {:seen_messages, msgs_r2}, 3_000
    assert Enum.any?(msgs_r2, &(&1["content"] == "Fact one"))

    AdapterHarness.wait_for_projection(rt, t1, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending))
    end)

    # Rollback to checkpoint 1 trims "Fact two" from conversation history
    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"checkpoint.rollback",
        thread_id: t1,
        checkpoint_id: cp1.id
      })

    AdapterHarness.wait_for_projection(rt, t1, fn p ->
      Enum.any?(p.runs, &(&1.id == r2 and &1.status == :rolled_back))
    end)

    {:ok, %{result: %{run_id: r3}}} = AdapterHarness.send_message(rt, t1, "After rollback")
    assert_receive {:seen_messages, msgs_r3}, 3_000
    assert Enum.any?(msgs_r3, &(&1["content"] == "Fact one"))
    refute Enum.any?(msgs_r3, &(&1["content"] == "Fact two"))

    AdapterHarness.wait_for_projection(rt, t1, fn p ->
      Enum.any?(p.runs, &(&1.id == r3 and &1.status == :completed and not &1.checkpoint_pending))
    end)

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: t1,
               provider_session_id: session_id
             })

    AdapterHarness.wait_for_projection(rt, t1, fn p ->
      match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
    end)

    assert SessionManager.list_sessions(rt.session_manager) == []

    {:ok, %{result: %{run_id: r4}}} = AdapterHarness.send_message(rt, t1, "After detach")
    assert_receive {:seen_messages, messages}, 3_000

    assert Enum.map(messages, & &1["content"]) == [
             "Fact one",
             "Ack: Fact one",
             "After rollback",
             "Ack: After rollback",
             "After detach"
           ]

    wait_for_run(rt, t1, r4, :completed)
  end

  test "a native HTTP fork preserves inherited conversation across detach and return without leaking subsequent source turns" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})
      text_completion("Reply to #{prompt}")
    end

    {rt, instance_id} = start_tool_runtime(server)

    {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, %{result: %{run_id: r_fact}}} = AdapterHarness.send_message(rt, source, "Fact")
    assert_receive {:wire_messages, "Fact", [%{"role" => "user", "content" => "Fact"}]}, 3_000
    wait_for_run(rt, source, r_fact, :completed)

    assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: r_child}}} = AdapterHarness.send_message(rt, fork, "Child")

    assert_receive {:wire_messages, "Child",
                    [
                      %{"role" => "user", "content" => "Fact"},
                      %{"role" => "assistant", "content" => "Reply to Fact"},
                      %{"role" => "user", "content" => "Child"}
                    ]},
                   3_000

    wait_for_run(rt, fork, r_child, :completed)

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: fork,
               provider_session_id: session_id
             })

    AdapterHarness.wait_for_projection(rt, fork, fn p ->
      match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
    end)

    {:ok, %{result: %{run_id: r_source_only}}} =
      AdapterHarness.send_message(rt, source, "Source only")

    assert_receive {:wire_messages, "Source only",
                    [
                      %{"role" => "user", "content" => "Fact"},
                      %{"role" => "assistant", "content" => "Reply to Fact"},
                      %{"role" => "user", "content" => "Source only"}
                    ]},
                   3_000

    wait_for_run(rt, source, r_source_only, :completed)

    {:ok, %{result: %{run_id: r_return}}} = AdapterHarness.send_message(rt, fork, "Return")

    assert_receive {:wire_messages, "Return",
                    [
                      %{"role" => "user", "content" => "Fact"},
                      %{"role" => "assistant", "content" => "Reply to Fact"},
                      %{"role" => "user", "content" => "Child"},
                      %{"role" => "assistant", "content" => "Reply to Child"},
                      %{"role" => "user", "content" => "Return"}
                    ]},
                   3_000

    wait_for_run(rt, fork, r_return, :completed)

    # A second detach + return keeps all inherited and local exchanges separate from source.
    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: fork,
               provider_session_id: session_id
             })

    AdapterHarness.wait_for_projection(rt, fork, fn p ->
      match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
    end)

    {:ok, %{result: %{run_id: r_source_again}}} =
      AdapterHarness.send_message(rt, source, "Source again")

    assert_receive {:wire_messages, "Source again", _}, 3_000
    wait_for_run(rt, source, r_source_again, :completed)

    {:ok, %{result: %{run_id: r_return2}}} = AdapterHarness.send_message(rt, fork, "Return 2")

    assert_receive {:wire_messages, "Return 2",
                    [
                      %{"role" => "user", "content" => "Fact"},
                      %{"role" => "assistant", "content" => "Reply to Fact"},
                      %{"role" => "user", "content" => "Child"},
                      %{"role" => "assistant", "content" => "Reply to Child"},
                      %{"role" => "user", "content" => "Return"},
                      %{"role" => "assistant", "content" => "Reply to Return"},
                      %{"role" => "user", "content" => "Return 2"}
                    ]},
                   3_000

    wait_for_run(rt, fork, r_return2, :completed)

    # A fresh-context reset on the fork starts a new provider thread that does not re-inherit Fact.
    {:ok, %{result: %{run_id: r_fresh}}} =
      AdapterHarness.send_message(rt, fork, "Fresh", fresh_context: true)

    assert_receive {:wire_messages, "Fresh", [%{"role" => "user", "content" => "Fresh"}]}, 3_000
    wait_for_run(rt, fork, r_fresh, :completed)

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: fork,
               provider_session_id: session_id
             })

    AdapterHarness.wait_for_projection(rt, fork, fn p ->
      match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
    end)

    {:ok, %{result: %{run_id: r_after_fresh}}} =
      AdapterHarness.send_message(rt, fork, "After fresh")

    assert_receive {:wire_messages, "After fresh",
                    [
                      %{"role" => "user", "content" => "Fresh"},
                      %{"role" => "assistant", "content" => "Reply to Fresh"},
                      %{"role" => "user", "content" => "After fresh"}
                    ]},
                   3_000

    wait_for_run(rt, fork, r_after_fresh, :completed)
  end

  test "a native HTTP fork honors its fork point when source advances or detaches before the fork's first turn" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})
      text_completion("Reply to #{prompt}")
    end

    {rt, instance_id} = start_tool_runtime(server)

    {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, %{result: %{run_id: r_fact}}} = AdapterHarness.send_message(rt, source, "Fact")
    assert_receive {:wire_messages, "Fact", _}, 3_000
    wait_for_run(rt, source, r_fact, :completed)

    # Fork A is created at Fact; source then advances before Fork A sends its first turn.
    assert {:ok, %{result: %{thread_id: fork_a, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: r_source_only}}} =
      AdapterHarness.send_message(rt, source, "Source only")

    assert_receive {:wire_messages, "Source only", _}, 3_000
    wait_for_run(rt, source, r_source_only, :completed)

    {:ok, %{result: %{run_id: r_a}}} = AdapterHarness.send_message(rt, fork_a, "Child A")

    assert_receive {:wire_messages, "Child A",
                    [
                      %{"role" => "user", "content" => "Fact"},
                      %{"role" => "assistant", "content" => "Reply to Fact"},
                      %{"role" => "user", "content" => "Child A"}
                    ]},
                   3_000

    wait_for_run(rt, fork_a, r_a, :completed)

    # Fork B is created at Fact + Source only; source is then detached before Fork B's first turn.
    assert {:ok, %{result: %{thread_id: fork_b, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: source,
               provider_session_id: session_id
             })

    AdapterHarness.wait_for_projection(rt, source, fn p ->
      match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
    end)

    {:ok, %{result: %{run_id: r_b}}} = AdapterHarness.send_message(rt, fork_b, "Child B")

    assert_receive {:wire_messages, "Child B",
                    [
                      %{"role" => "user", "content" => "Fact"},
                      %{"role" => "assistant", "content" => "Reply to Fact"},
                      %{"role" => "user", "content" => "Source only"},
                      %{"role" => "assistant", "content" => "Reply to Source only"},
                      %{"role" => "user", "content" => "Child B"}
                    ]},
                   3_000

    wait_for_run(rt, fork_b, r_b, :completed)
  end

  test "chained native HTTP forks preserve multi-level ancestor history across detach while keeping branches isolated" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})
      text_completion("Reply to #{prompt}")
    end

    {rt, instance_id} = start_tool_runtime(server)

    {:ok, gp} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, %{result: %{run_id: r_gp}}} = AdapterHarness.send_message(rt, gp, "Grandparent")
    assert_receive {:wire_messages, "Grandparent", _}, 3_000
    wait_for_run(rt, gp, r_gp, :completed)

    assert {:ok, %{result: %{thread_id: parent, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: gp})

    {:ok, %{result: %{run_id: r_parent}}} = AdapterHarness.send_message(rt, parent, "Parent")
    assert_receive {:wire_messages, "Parent", _}, 3_000
    wait_for_run(rt, parent, r_parent, :completed)

    {:ok, %{result: %{run_id: r_gp_only}}} = AdapterHarness.send_message(rt, gp, "GP only")
    assert_receive {:wire_messages, "GP only", _}, 3_000
    wait_for_run(rt, gp, r_gp_only, :completed)

    assert {:ok, %{result: %{thread_id: child, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: parent})

    {:ok, %{result: %{run_id: r_child}}} = AdapterHarness.send_message(rt, child, "Child")
    assert_receive {:wire_messages, "Child", _}, 3_000
    wait_for_run(rt, child, r_child, :completed)

    {:ok, %{result: %{run_id: r_parent_only}}} =
      AdapterHarness.send_message(rt, parent, "Parent only")

    assert_receive {:wire_messages, "Parent only", _}, 3_000
    wait_for_run(rt, parent, r_parent_only, :completed)

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: child,
               provider_session_id: session_id
             })

    AdapterHarness.wait_for_projection(rt, child, fn p ->
      match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
    end)

    {:ok, %{result: %{run_id: r_return}}} = AdapterHarness.send_message(rt, child, "Child return")

    assert_receive {:wire_messages, "Child return",
                    [
                      %{"role" => "user", "content" => "Grandparent"},
                      %{"role" => "assistant", "content" => "Reply to Grandparent"},
                      %{"role" => "user", "content" => "Parent"},
                      %{"role" => "assistant", "content" => "Reply to Parent"},
                      %{"role" => "user", "content" => "Child"},
                      %{"role" => "assistant", "content" => "Reply to Child"},
                      %{"role" => "user", "content" => "Child return"}
                    ]},
                   3_000

    wait_for_run(rt, child, r_return, :completed)
  end

  test "native HTTP fork survives rollback on fork and post-fork rollback on source across detach and return" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})
      text_completion("Reply to #{prompt}")
    end

    {rt, instance_id} = start_tool_runtime(server, %{}, capture_checkpoints: true)

    {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, %{result: %{run_id: sr1}}} = AdapterHarness.send_message(rt, source, "Fact 1")
    assert_receive {:wire_messages, "Fact 1", _}, 3_000
    sp1 = wait_for_run(rt, source, sr1, :completed)
    source_cp1 = hd(sp1.checkpoints)

    {:ok, %{result: %{run_id: sr2}}} = AdapterHarness.send_message(rt, source, "Fact 2")
    assert_receive {:wire_messages, "Fact 2", _}, 3_000
    wait_for_run(rt, source, sr2, :completed)

    # Native fork from earlier run sr1 excludes Fact 2 both initially and after detach
    assert {:ok, %{result: %{thread_id: earlier_fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{
               type: :"thread.fork",
               source_thread_id: source,
               from_run_id: sr1
             })

    {:ok, %{result: %{run_id: er1}}} =
      AdapterHarness.send_message(rt, earlier_fork, "Early child")

    assert_receive {:wire_messages, "Early child",
                    [
                      %{"role" => "user", "content" => "Fact 1"},
                      %{"role" => "assistant", "content" => "Reply to Fact 1"},
                      %{"role" => "user", "content" => "Early child"}
                    ]},
                   3_000

    wait_for_run(rt, earlier_fork, er1, :completed)

    # Native fork from latest (Fact 1 + Fact 2)
    assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: fr1}}} = AdapterHarness.send_message(rt, fork, "Child 1")
    assert_receive {:wire_messages, "Child 1", _}, 3_000
    fp1 = wait_for_run(rt, fork, fr1, :completed)
    fork_cp1 = hd(fp1.checkpoints)

    {:ok, %{result: %{run_id: fr2}}} = AdapterHarness.send_message(rt, fork, "Child 2")
    assert_receive {:wire_messages, "Child 2", _}, 3_000
    wait_for_run(rt, fork, fr2, :completed)

    # Source rolls back Fact 2 AFTER fork was created; fork rolls back Child 2 to fork_cp1.
    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"checkpoint.rollback",
        thread_id: source,
        checkpoint_id: source_cp1.id
      })

    wait_for_run(rt, source, sr2, :rolled_back)

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"checkpoint.rollback",
        thread_id: fork,
        checkpoint_id: fork_cp1.id
      })

    wait_for_run(rt, fork, fr2, :rolled_back)

    {:ok, %{result: %{run_id: fr3}}} = AdapterHarness.send_message(rt, fork, "After rollback")

    assert_receive {:wire_messages, "After rollback",
                    [
                      %{"role" => "user", "content" => "Fact 1"},
                      %{"role" => "assistant", "content" => "Reply to Fact 1"},
                      %{"role" => "user", "content" => "Fact 2"},
                      %{"role" => "assistant", "content" => "Reply to Fact 2"},
                      %{"role" => "user", "content" => "Child 1"},
                      %{"role" => "assistant", "content" => "Reply to Child 1"},
                      %{"role" => "user", "content" => "After rollback"}
                    ]},
                   3_000

    wait_for_run(rt, fork, fr3, :completed)

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    for tid <- [fork, earlier_fork] do
      assert {:ok, _} =
               Runtime.dispatch(rt, %{
                 type: :"provider-session.detach",
                 thread_id: tid,
                 provider_session_id: session_id
               })

      AdapterHarness.wait_for_projection(rt, tid, fn p ->
        match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
      end)
    end

    {:ok, %{result: %{run_id: fr4}}} = AdapterHarness.send_message(rt, fork, "After detach")

    assert_receive {:wire_messages, "After detach",
                    [
                      %{"role" => "user", "content" => "Fact 1"},
                      %{"role" => "assistant", "content" => "Reply to Fact 1"},
                      %{"role" => "user", "content" => "Fact 2"},
                      %{"role" => "assistant", "content" => "Reply to Fact 2"},
                      %{"role" => "user", "content" => "Child 1"},
                      %{"role" => "assistant", "content" => "Reply to Child 1"},
                      %{"role" => "user", "content" => "After rollback"},
                      %{"role" => "assistant", "content" => "Reply to After rollback"},
                      %{"role" => "user", "content" => "After detach"}
                    ]},
                   3_000

    wait_for_run(rt, fork, fr4, :completed)

    {:ok, %{result: %{run_id: er2}}} =
      AdapterHarness.send_message(rt, earlier_fork, "Early return")

    assert_receive {:wire_messages, "Early return",
                    [
                      %{"role" => "user", "content" => "Fact 1"},
                      %{"role" => "assistant", "content" => "Reply to Fact 1"},
                      %{"role" => "user", "content" => "Early child"},
                      %{"role" => "assistant", "content" => "Reply to Early child"},
                      %{"role" => "user", "content" => "Early return"}
                    ]},
                   3_000

    wait_for_run(rt, earlier_fork, er2, :completed)
  end

  test "a native HTTP fork detached during its first turn approval still preserves inherited source history on return" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})

      if prompt == "Wait for approval" do
        tool_completion([tool_call("abandoned_fork", "echo_value", "{}")])
      else
        text_completion("Reply to #{prompt}")
      end
    end

    {rt, instance_id} = start_tool_runtime(server)

    {:ok, source} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: instance_id,
        runtime_mode: :approval_required
      )

    {:ok, %{result: %{run_id: r_fact}}} = AdapterHarness.send_message(rt, source, "Fact")
    assert_receive {:wire_messages, "Fact", _}, 3_000
    wait_for_run(rt, source, r_fact, :completed)

    assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: r_interrupted}}} =
      AdapterHarness.send_message(rt, fork, "Wait for approval")

    assert_receive {:wire_messages, "Wait for approval", _}, 3_000
    _req = wait_for_approval(rt, fork)

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: fork,
               provider_session_id: session_id
             })

    detached =
      AdapterHarness.wait_for_projection(rt, fork, fn p ->
        match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
      end)

    assert %{status: :interrupted} = Enum.find(detached.runs, &(&1.id == r_interrupted))

    {:ok, %{result: %{run_id: r_source_only}}} =
      AdapterHarness.send_message(rt, source, "Source only")

    assert_receive {:wire_messages, "Source only", _}, 3_000
    wait_for_run(rt, source, r_source_only, :completed)

    {:ok, %{result: %{run_id: r_return}}} = AdapterHarness.send_message(rt, fork, "Return")

    assert_receive {:wire_messages, "Return",
                    [
                      %{"role" => "user", "content" => "Fact"},
                      %{"role" => "assistant", "content" => "Reply to Fact"},
                      %{"role" => "user", "content" => "Return"}
                    ]},
                   3_000

    wait_for_run(rt, fork, r_return, :completed)
  end

  test "switching a native HTTP fork to ACP carries inherited source conversation and excludes later source turns" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})
      text_completion("Reply to #{prompt}")
    end

    {rt, instance_id} = start_tool_runtime(server)

    assert :ok =
             Runtime.register_adapter(rt, AcpAdapter, %{
               instance_id: "local-acp-handoff",
               command: System.find_executable("node"),
               args: [@fake_acp_script]
             })

    {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, %{result: %{run_id: r_fact}}} = AdapterHarness.send_message(rt, source, "Fact")
    assert_receive {:wire_messages, "Fact", _}, 3_000
    wait_for_run(rt, source, r_fact, :completed)

    assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: r_child}}} = AdapterHarness.send_message(rt, fork, "Child")
    assert_receive {:wire_messages, "Child", _}, 3_000
    wait_for_run(rt, fork, r_child, :completed)

    {:ok, %{result: %{run_id: r_source_only}}} =
      AdapterHarness.send_message(rt, source, "Source only")

    assert_receive {:wire_messages, "Source only", _}, 3_000
    wait_for_run(rt, source, r_source_only, :completed)

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider.switch",
               thread_id: fork,
               target_provider_instance_id: "local-acp-handoff"
             })

    {:ok, %{result: %{run_id: acp_run}}} =
      AdapterHarness.send_message(rt, fork, "Continue on ACP")

    acp_proj = wait_for_run(rt, fork, acp_run, :completed)

    assert [assistant] =
             Enum.filter(acp_proj.messages, &(&1.run_id == acp_run and &1.role == :assistant))

    assert assistant.text =~ "[user] Fact"
    assert assistant.text =~ "[assistant] Reply to Fact"
    assert assistant.text =~ "[user] Child"
    assert assistant.text =~ "[assistant] Reply to Child"
    refute assistant.text =~ "Source only"

    # Switching a newly-forked thread BEFORE its first turn also converts the pending native fork
    # into a portable handoff with the source history at the fork point.
    assert {:ok, %{result: %{thread_id: untouched_fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: r_after_untouched}}} =
      AdapterHarness.send_message(rt, source, "Later still")

    assert_receive {:wire_messages, "Later still", _}, 3_000
    wait_for_run(rt, source, r_after_untouched, :completed)

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider.switch",
               thread_id: untouched_fork,
               target_provider_instance_id: "local-acp-handoff"
             })

    {:ok, %{result: %{run_id: untouched_acp_run}}} =
      AdapterHarness.send_message(rt, untouched_fork, "Start on ACP")

    untouched_proj = wait_for_run(rt, untouched_fork, untouched_acp_run, :completed)

    assert [%{resolution: :handoff, status: :completed}] = untouched_proj.context_transfers

    assert [untouched_assistant] =
             Enum.filter(
               untouched_proj.messages,
               &(&1.run_id == untouched_acp_run and &1.role == :assistant)
             )

    assert untouched_assistant.text =~ "[user] Fact"
    assert untouched_assistant.text =~ "[user] Source only"
    refute untouched_assistant.text =~ "Later still"
  end

  test "forking after a fresh-context reset on the HTTP source excludes pre-reset source turns across detach and return" do
    test_pid = self()

    server = fn _headers, %{"messages" => messages} ->
      prompt = List.last(messages)["content"]
      send(test_pid, {:wire_messages, prompt, messages})
      text_completion("Reply to #{prompt}")
    end

    {rt, instance_id} = start_tool_runtime(server)

    {:ok, source} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
    {:ok, %{result: %{run_id: r_old}}} = AdapterHarness.send_message(rt, source, "Old fact")
    assert_receive {:wire_messages, "Old fact", _}, 3_000
    wait_for_run(rt, source, r_old, :completed)

    {:ok, %{result: %{run_id: r_fresh}}} =
      AdapterHarness.send_message(rt, source, "Fresh fact", fresh_context: true)

    assert_receive {:wire_messages, "Fresh fact",
                    [%{"role" => "user", "content" => "Fresh fact"}]},
                   3_000

    wait_for_run(rt, source, r_fresh, :completed)

    assert {:ok, %{result: %{thread_id: fork, resolution: :native_fork}}} =
             Runtime.dispatch(rt, %{type: :"thread.fork", source_thread_id: source})

    {:ok, %{result: %{run_id: r_child}}} = AdapterHarness.send_message(rt, fork, "Child")

    assert_receive {:wire_messages, "Child",
                    [
                      %{"role" => "user", "content" => "Fresh fact"},
                      %{"role" => "assistant", "content" => "Reply to Fresh fact"},
                      %{"role" => "user", "content" => "Child"}
                    ]},
                   3_000

    wait_for_run(rt, fork, r_child, :completed)

    [session] = SessionManager.list_sessions(rt.session_manager)
    session_id = session.id

    assert {:ok, _} =
             Runtime.dispatch(rt, %{
               type: :"provider-session.detach",
               thread_id: fork,
               provider_session_id: session_id
             })

    AdapterHarness.wait_for_projection(rt, fork, fn p ->
      match?([%{id: ^session_id, status: :closed}], p.provider_sessions)
    end)

    {:ok, %{result: %{run_id: r_return}}} = AdapterHarness.send_message(rt, fork, "Return")

    assert_receive {:wire_messages, "Return",
                    [
                      %{"role" => "user", "content" => "Fresh fact"},
                      %{"role" => "assistant", "content" => "Reply to Fresh fact"},
                      %{"role" => "user", "content" => "Child"},
                      %{"role" => "assistant", "content" => "Reply to Child"},
                      %{"role" => "user", "content" => "Return"}
                    ]},
                   3_000

    wait_for_run(rt, fork, r_return, :completed)
  end

  defp start_tool_runtime(handler, config_overrides \\ %{}, runtime_opts \\ []) do
    test_pid = self()
    server = FakeOpenAiServer.start(handler)
    on_exit(fn -> FakeOpenAiServer.stop(server) end)

    config = %{
      instance_id: "openai-tools",
      base_url: server.base_url,
      tools: @tool_definitions,
      tool_executor: fn name, arguments ->
        send(test_pid, {:tool_executed, name, arguments})
        {:ok, arguments}
      end
    }

    opts = [
      adapters: [{OpenAiCompatibleAdapter, Map.merge(config, config_overrides)}],
      capture_checkpoints: false
    ]

    {:ok, rt} = AdapterHarness.start(Keyword.merge(opts, runtime_opts))
    on_exit(fn -> Runtime.stop(rt) end)
    {rt, config.instance_id}
  end

  defp tool_call(id, name, arguments) do
    %{"id" => id, "type" => "function", "function" => %{"name" => name, "arguments" => arguments}}
  end

  defp tool_completion(calls) do
    {:json, 200, [],
     %{"choices" => [%{"finish_reason" => "tool_calls", "message" => %{"tool_calls" => calls}}]}}
  end

  defp text_completion(text) do
    {:json, 200, [],
     %{"choices" => [%{"finish_reason" => "stop", "message" => %{"content" => text}}]}}
  end

  defp active_worker(rt) do
    [session] = SessionManager.list_sessions(rt.session_manager)
    [worker] = Map.values(:sys.get_state(session.pid).active_workers)
    worker
  end

  defp wait_for_approval(rt, thread_id) do
    projection =
      AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
        Enum.any?(p.runtime_requests, &(&1.kind == :permission and &1.status == :pending))
      end)

    Enum.find(projection.runtime_requests, &(&1.kind == :permission and &1.status == :pending))
  end

  defp respond_to_approval(rt, thread_id, id, decision) do
    Runtime.dispatch(rt, %{
      type: :"runtime-request.respond",
      thread_id: thread_id,
      request_id: id,
      decision: decision
    })
  end

  defp wait_for_run(rt, thread_id, run_id, status) do
    AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
      Enum.any?(p.runs, &(&1.id == run_id and &1.status == status and not &1.checkpoint_pending))
    end)
  end
end
