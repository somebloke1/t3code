defmodule T3Code.Provider.LiteLLMMcpConformanceTest do
  use ExUnit.Case, async: false

  alias T3Code.Orchestration.Runtime
  alias T3Code.Provider.{LiteLLMConfig, McpClient, OpenAiCompatibleAdapter}
  alias T3Code.ProviderTesting.AdapterHarness

  @live_skip if System.get_env("RUN_LIVE_LITELLM") == "1",
               do: false,
               else: "Set RUN_LIVE_LITELLM=1 to run live LiteLLM/MCP conformance tests"

  defmodule LocalStubHttpServer do
    @moduledoc false

    def start(handler) when is_function(handler, 3) do
      {:ok, listen} =
        :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

      {:ok, port} = :inet.port(listen)
      pid = spawn(fn -> accept_loop(listen, handler) end)
      %{port: port, base_url: "http://127.0.0.1:#{port}", listen: listen, pid: pid}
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
        {:ok, method_path, headers, body} ->
          case handler.(method_path, headers, body) do
            {:raw, status, reason, content_type, extra_headers, resp_body} ->
              send_response(sock, status, reason, content_type, extra_headers, resp_body)

            {:json, status, extra_headers, resp_map} ->
              send_response(
                sock,
                status,
                status_text(status),
                "application/json",
                extra_headers,
                JSON.encode!(resp_map)
              )

            {:sse, status, extra_headers, chunks} ->
              resp_body =
                Enum.map_join(chunks, "", fn
                  :done ->
                    "data: [DONE]\n\n"

                  {:event, event_name, map} when is_map(map) ->
                    "event: #{event_name}\ndata: #{JSON.encode!(map)}\n\n"

                  map when is_map(map) ->
                    "data: #{JSON.encode!(map)}\n\n"
                end)

              send_response(
                sock,
                status,
                status_text(status),
                "text/event-stream",
                extra_headers,
                resp_body
              )
          end

        _ ->
          :ok
      end

      :gen_tcp.close(sock)
    end

    defp read_http_request(sock) do
      with {:ok, raw_headers, rest} <- read_until_header_end(sock, ""),
           {method_path, headers} <- parse_request_headers(raw_headers),
           content_len <- parse_content_length(headers),
           {:ok, body} <- read_exact(sock, rest, content_len) do
        {:ok, method_path, headers, body}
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

    defp parse_request_headers(raw) do
      [request_line | header_lines] = String.split(raw, "\r\n")

      method_path =
        case String.split(request_line, " ") do
          [method, path | _] -> {method, path}
          _ -> {"GET", "/"}
        end

      headers =
        Enum.reduce(header_lines, %{}, fn line, acc ->
          case String.split(line, ":", parts: 2) do
            [k, v] -> Map.put(acc, String.downcase(String.trim(k)), String.trim(v))
            _ -> acc
          end
        end)

      {method_path, headers}
    end

    defp parse_content_length(headers) do
      case Integer.parse(Map.get(headers, "content-length", "0")) do
        {n, ""} when n >= 0 -> n
        _ -> 0
      end
    end

    defp send_response(sock, status, reason, content_type, extra_headers, body) do
      extra = Enum.map_join(extra_headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

      content_type_line =
        if is_binary(content_type) and content_type != "" do
          "Content-Type: #{content_type}\r\n"
        else
          ""
        end

      response =
        "HTTP/1.1 #{status} #{reason}\r\n" <>
          content_type_line <>
          "Content-Length: #{byte_size(body)}\r\n" <>
          "Connection: close\r\n" <>
          extra <>
          "\r\n" <>
          body

      :gen_tcp.send(sock, response)
    end

    defp status_text(200), do: "OK"
    defp status_text(202), do: "Accepted"
    defp status_text(204), do: "No Content"
    defp status_text(400), do: "Bad Request"
    defp status_text(401), do: "Unauthorized"
    defp status_text(404), do: "Not Found"
    defp status_text(500), do: "Internal Server Error"
    defp status_text(_), do: "Status"
  end

  defp with_env(vars, fun) when is_map(vars) and is_function(fun, 0) do
    keys = Map.keys(vars)
    previous = Map.new(keys, fn k -> {k, System.get_env(k)} end)

    Enum.each(vars, fn
      {k, nil} -> System.delete_env(k)
      {k, v} -> System.put_env(k, v)
    end)

    try do
      fun.()
    after
      Enum.each(previous, fn
        {k, nil} -> System.delete_env(k)
        {k, v} -> System.put_env(k, v)
      end)
    end
  end

  # --- Offline Fixture Tests ---

  describe "LiteLLMConfig.resolve/1 and redact/1" do
    @tag :fixture
    test "resolves env fallbacks, normalizes trailing slashes, enforces max_tokens floor, and preserves options" do
      with_env(
        %{
          "LITELLM_BASE_URL" => nil,
          "LITELLM_MODEL" => nil,
          "LITELLM_API_KEY" => nil,
          "QWEN_BASE_URL" => "http://127.0.0.1:4000/v1///",
          "QWEN_MODEL" => "qwen-fallback",
          "QWEN_API_KEY" => "qwen-secret-token"
        },
        fn ->
          {:ok, from_qwen} = LiteLLMConfig.resolve()
          assert from_qwen.base_url == "http://127.0.0.1:4000/v1"
          assert from_qwen.default_model == "qwen-fallback"
          assert from_qwen.api_key == "qwen-secret-token"
          assert from_qwen.max_tokens == 512
          assert from_qwen.stream == true
        end
      )

      with_env(
        %{
          "LITELLM_BASE_URL" => "http://127.0.0.1:3333/v1/",
          "LITELLM_MODEL" => "glm-5.3-flash",
          "LITELLM_API_KEY" => "litellm-secret-token",
          "QWEN_BASE_URL" => "http://127.0.0.1:4000/v1",
          "QWEN_MODEL" => "qwen-fallback",
          "QWEN_API_KEY" => "qwen-secret-token"
        },
        fn ->
          {:ok, from_litellm} =
            LiteLLMConfig.resolve(
              max_tokens: 32,
              temperature: 0.2,
              system_prompt: "Be concise.",
              request_timeout_ms: 45_000,
              instance_id: "litellm-test"
            )

          assert from_litellm.base_url == "http://127.0.0.1:3333/v1"
          assert from_litellm.default_model == "glm-5.3-flash"
          assert from_litellm.api_key == "litellm-secret-token"
          assert from_litellm.max_tokens == 512
          assert from_litellm.temperature == 0.2
          assert from_litellm.system_prompt == "Be concise."
          assert from_litellm.request_timeout_ms == 45_000
          assert from_litellm.instance_id == "litellm-test"

          redacted = LiteLLMConfig.redact(from_litellm)
          assert redacted.api_key == "[REDACTED]"
          assert redacted.base_url == "http://127.0.0.1:3333/v1"
          refute inspect(redacted) =~ "litellm-secret-token"
        end
      )

      {:ok, stub_cfg} =
        LiteLLMConfig.resolve(
          base_url: "http://127.0.0.1:9999/v1/",
          model: "stub-non-reasoning",
          stream: false,
          max_tokens: 64,
          min_max_tokens: 1
        )

      assert stub_cfg.base_url == "http://127.0.0.1:9999/v1"
      assert stub_cfg.default_model == "stub-non-reasoning"
      assert stub_cfg.stream == false
      assert stub_cfg.max_tokens == 64
    end

    @tag :fixture
    test "returns validation errors without leaking secrets" do
      with_env(
        %{
          "LITELLM_BASE_URL" => nil,
          "QWEN_BASE_URL" => nil,
          "LITELLM_MODEL" => nil,
          "QWEN_MODEL" => nil
        },
        fn ->
          assert {:error, :missing_base_url} =
                   LiteLLMConfig.resolve(model: "glm-5.3-flash", api_key: "secret-abc")

          assert {:error, :missing_model} =
                   LiteLLMConfig.resolve(
                     base_url: "http://127.0.0.1:3333/v1",
                     api_key: "secret-abc"
                   )
        end
      )
    end
  end

  describe "LiteLLMConfig.verify_readiness/1" do
    @tag :fixture
    test "verifies GET /models HTTP 200 and model membership without leaking credentials" do
      test_pid = self()

      server =
        LocalStubHttpServer.start(fn {method, path}, headers, _body ->
          send(test_pid, {:models_req, method, path, headers})

          case headers["authorization"] do
            "Bearer valid-token-xyz" ->
              {:json, 200, [],
               %{
                 "object" => "list",
                 "data" => [
                   %{"id" => "other-model"},
                   %{"id" => "glm-5.3-flash"}
                 ]
               }}

            _ ->
              {:json, 401, [], %{"error" => %{"message" => "Unauthorized"}}}
          end
        end)

      on_exit(fn -> LocalStubHttpServer.stop(server) end)

      assert {:ok, summary} =
               LiteLLMConfig.verify_readiness(
                 base_url: "#{server.base_url}/v1/",
                 default_model: "glm-5.3-flash",
                 api_key: "valid-token-xyz"
               )

      assert_receive {:models_req, "GET", "/v1/models", headers}, 2_000
      assert headers["authorization"] == "Bearer valid-token-xyz"

      assert summary == %{
               base_url: "#{server.base_url}/v1",
               model: "glm-5.3-flash",
               available_models_count: 2
             }

      assert {:error, {:model_not_available, "missing-model", ["other-model", "glm-5.3-flash"]}} =
               LiteLLMConfig.verify_readiness(
                 base_url: "#{server.base_url}/v1",
                 default_model: "missing-model",
                 api_key: "valid-token-xyz"
               )

      err_result =
        LiteLLMConfig.verify_readiness(
          base_url: "#{server.base_url}/v1",
          default_model: "glm-5.3-flash",
          api_key: "wrong-secret-token"
        )

      assert {:error, {:http_error, 401, "Unauthorized"}} = err_result
      refute inspect(err_result) =~ "wrong-secret-token"
    end
  end

  describe "McpClient.parse_rpc_response/2" do
    @tag :fixture
    test "parses application/json and FastMCP multi-line/multi-event text/event-stream responses" do
      json_body = JSON.encode!(%{"jsonrpc" => "2.0", "id" => 1, "result" => %{"ok" => true}})

      assert {:ok, %{"jsonrpc" => "2.0", "id" => 1, "result" => %{"ok" => true}}} =
               McpClient.parse_rpc_response(json_body, "application/json; charset=utf-8")

      sse_single = """
      event: message
      data: {"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"governance_list"}]}}

      """

      assert {:ok, %{"id" => 2, "result" => %{"tools" => [%{"name" => "governance_list"}]}}} =
               McpClient.parse_rpc_response(sse_single, [
                 {~c"content-type", ~c"text/event-stream; charset=utf-8"}
               ])

      sse_multiline_and_multievent = """
      : keepalive comment
      event: message
      data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}}

      event: message
      data: {"jsonrpc": "2.0",
      data:  "id": 3,
      data:  "result": {"content": [{"type": "text", "text": "done"}]}}

      """

      assert {:ok,
              %{"id" => 3, "result" => %{"content" => [%{"type" => "text", "text" => "done"}]}}} =
               McpClient.parse_rpc_response(sse_multiline_and_multievent, "text/event-stream")

      assert {:error, :empty_sse_stream} =
               McpClient.parse_rpc_response(": comment only\n\n", "text/event-stream")
    end
  end

  describe "End-to-end offline LiteLLM + McpClient bridge through Runtime" do
    @tag :fixture
    test "executes streamed reasoning, MCP Streamable-HTTP tool bridge call, and final answer" do
      test_pid = self()

      mcp_server =
        LocalStubHttpServer.start(fn {"POST", "/mcp"}, headers, body ->
          assert headers["accept"] =~ "application/json"
          assert headers["accept"] =~ "text/event-stream"
          assert headers["content-type"] =~ "application/json"

          msg = JSON.decode!(body)
          send(test_pid, {:mcp_req, msg["method"], headers["mcp-session-id"], msg})

          case msg["method"] do
            "initialize" ->
              {:sse, 200, [{"mcp-session-id", "mcp-sess-fixture-1"}],
               [
                 {:event, "message",
                  %{
                    "jsonrpc" => "2.0",
                    "id" => msg["id"],
                    "result" => %{
                      "protocolVersion" => "2025-03-26",
                      "capabilities" => %{"tools" => %{}},
                      "serverInfo" => %{"name" => "stub-mcp", "version" => "1.0.0"}
                    }
                  }}
               ]}

            "notifications/initialized" ->
              assert headers["mcp-session-id"] == "mcp-sess-fixture-1"
              {:raw, 202, "Accepted", nil, [], ""}

            "tools/list" ->
              assert headers["mcp-session-id"] == "mcp-sess-fixture-1"

              {:sse, 200, [],
               [
                 {:event, "message",
                  %{
                    "jsonrpc" => "2.0",
                    "id" => msg["id"],
                    "result" => %{
                      "tools" => [
                        %{
                          "name" => "governance_list",
                          "description" => "List governance records",
                          "inputSchema" => %{
                            "type" => "object",
                            "properties" => %{
                              "repo" => %{"type" => "string"},
                              "ledger" => %{"type" => "string"}
                            },
                            "required" => ["repo", "ledger"]
                          }
                        },
                        %{
                          "name" => "governance_write",
                          "description" => "Mutating write tool that allowlist should exclude",
                          "inputSchema" => %{"type" => "object", "properties" => %{}}
                        }
                      ]
                    }
                  }}
               ]}

            "tools/call" ->
              assert headers["mcp-session-id"] == "mcp-sess-fixture-1"
              name = get_in(msg, ["params", "name"])
              args = get_in(msg, ["params", "arguments"])

              if name == "governance_list" and args["ledger"] == "open-questions" do
                payload =
                  JSON.encode!(%{
                    "items" => [
                      %{"id" => "oq-20261221-0001", "title" => "Check LiteLLM parity"}
                    ]
                  })

                {:sse, 200, [],
                 [
                   {:event, "message",
                    %{
                      "jsonrpc" => "2.0",
                      "id" => msg["id"],
                      "result" => %{
                        "content" => [%{"type" => "text", "text" => payload}],
                        "isError" => false
                      }
                    }}
                 ]}
              else
                {:sse, 200, [],
                 [
                   {:event, "message",
                    %{
                      "jsonrpc" => "2.0",
                      "id" => msg["id"],
                      "result" => %{
                        "content" => [%{"type" => "text", "text" => "Tool rejected arguments"}],
                        "isError" => true
                      }
                    }}
                 ]}
              end
          end
        end)

      on_exit(fn -> LocalStubHttpServer.stop(mcp_server) end)

      openai_server =
        LocalStubHttpServer.start(fn {"POST", "/v1/chat/completions"}, headers, body ->
          req = JSON.decode!(body)
          send(test_pid, {:openai_req, headers, req})

          assert req["model"] == "glm-5.3-flash"
          assert req["stream"] == true
          assert req["max_tokens"] >= 512

          tool_msg = Enum.find(req["messages"], &(&1["role"] == "tool"))

          if is_nil(tool_msg) do
            {:sse, 200, [],
             [
               %{
                 "choices" => [
                   %{"delta" => %{"reasoning_content" => "Need to call governance_list. "}}
                 ]
               },
               %{
                 "choices" => [
                   %{
                     "delta" => %{
                       "tool_calls" => [
                         %{
                           "index" => 0,
                           "id" => "call_mcp_1",
                           "type" => "function",
                           "function" => %{
                             "name" => "governance_list",
                             "arguments" => ~s({"repo":"/tmp/repo","ledger":"open-questions"})
                           }
                         }
                       ]
                     },
                     "finish_reason" => "tool_calls"
                   }
                 ]
               },
               :done
             ]}
          else
            send(test_pid, {:tool_msg_forwarded, tool_msg})

            {:sse, 200, [],
             [
               %{"choices" => [%{"delta" => %{"content" => "Found oq-20261221-0001: "}}]},
               %{
                 "choices" => [
                   %{
                     "delta" => %{"content" => "Check LiteLLM parity."},
                     "finish_reason" => "stop"
                   }
                 ]
               },
               :done
             ]}
          end
        end)

      on_exit(fn -> LocalStubHttpServer.stop(openai_server) end)

      {:ok, bridge} =
        McpClient.openai_tool_bridge("#{mcp_server.base_url}/mcp",
          allowlist: ["governance_list"]
        )

      assert length(bridge.tools) == 1

      assert [%{"type" => "function", "function" => %{"name" => "governance_list"}}] =
               bridge.tools

      # Verify MCP isError: true maps to {:error, reason} in bridged tool_executor
      assert {:error, "Tool rejected arguments"} =
               bridge.tool_executor.("governance_list", %{
                 "repo" => "/tmp/repo",
                 "ledger" => "bad"
               })

      assert {:error, {:disallowed_tool, "governance_write"}} =
               bridge.tool_executor.("governance_write", %{})

      {:ok, cfg} =
        LiteLLMConfig.resolve(
          base_url: "#{openai_server.base_url}/v1",
          default_model: "glm-5.3-flash",
          api_key: "fixture-litellm-key",
          tools: bridge.tools,
          tool_executor: bridge.tool_executor
        )

      {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
      on_exit(fn -> Runtime.stop(rt) end)

      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: cfg.instance_id,
          model: "Default",
          runtime_mode: :full_access
        )

      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(rt, thread_id, "Inspect open-questions via MCP")

      assert_receive {:mcp_req, "initialize", nil, _}, 3_000
      assert_receive {:mcp_req, "notifications/initialized", "mcp-sess-fixture-1", _}, 3_000
      assert_receive {:mcp_req, "tools/list", "mcp-sess-fixture-1", _}, 3_000
      assert_receive {:tool_msg_forwarded, tool_msg}, 3_000
      assert tool_msg["tool_call_id"] == "call_mcp_1"
      assert tool_msg["content"] =~ "oq-20261221-0001"

      proj =
        AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
          Enum.any?(
            p.runs,
            &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
          )
        end)

      reasoning_item =
        Enum.find(proj.turn_items, &(&1.run_id == r1 and &1.type == :reasoning))

      assert reasoning_item != nil
      assert reasoning_item.payload[:text] == "Need to call governance_list. "

      tool_item =
        Enum.find(
          proj.turn_items,
          &(&1.run_id == r1 and &1.type == :dynamic_tool and &1.title == "governance_list")
        )

      assert tool_item != nil
      assert tool_item.status == :completed

      assert tool_item.payload[:arguments] == %{
               "repo" => "/tmp/repo",
               "ledger" => "open-questions"
             }

      assert tool_item.payload[:output] =~ "oq-20261221-0001"

      assistant_msg =
        Enum.find(
          proj.messages,
          &(&1.run_id == r1 and &1.role == :assistant and not &1.streaming)
        )

      assert assistant_msg != nil
      assert assistant_msg.text == "Found oq-20261221-0001: Check LiteLLM parity."
    end
  end

  # --- Live Conformance Tests (gated by RUN_LIVE_LITELLM=1) ---

  describe "Live LiteLLM + ContextForge MCP conformance" do
    @tag :live_litellm
    @tag skip: @live_skip
    test "LiteLLMConfig.verify_readiness/1 confirms glm-5.3-flash availability" do
      base_url = System.get_env("LITELLM_BASE_URL") || "http://127.0.0.1:3333/v1"
      model = System.get_env("LITELLM_MODEL") || "glm-5.3-flash"

      assert {:ok, readiness} =
               LiteLLMConfig.verify_readiness(
                 base_url: base_url,
                 default_model: model,
                 api_key: System.get_env("LITELLM_API_KEY")
               )

      assert readiness.model == model
      assert readiness.available_models_count >= 1
    end

    @tag :live_litellm
    @tag skip: @live_skip
    test "streamed turn via OpenAiCompatibleAdapter returns LITELLM_STREAM_OK" do
      {:ok, cfg} =
        LiteLLMConfig.resolve(
          base_url: System.get_env("LITELLM_BASE_URL") || "http://127.0.0.1:3333/v1",
          default_model: System.get_env("LITELLM_MODEL") || "glm-5.3-flash",
          api_key: System.get_env("LITELLM_API_KEY"),
          stream: true,
          max_tokens: 512,
          request_timeout_ms: 60_000
        )

      {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
      on_exit(fn -> Runtime.stop(rt) end)

      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: cfg.instance_id,
          model: "Default",
          runtime_mode: :full_access
        )

      {:ok, %{result: %{run_id: r1}}} =
        AdapterHarness.send_message(
          rt,
          thread_id,
          "Reply with the exact token LITELLM_STREAM_OK and nothing else."
        )

      proj =
        AdapterHarness.wait_for_projection(
          rt,
          thread_id,
          fn p ->
            Enum.any?(
              p.runs,
              &(&1.id == r1 and &1.status in [:completed, :failed] and not &1.checkpoint_pending)
            )
          end,
          60_000
        )

      assert Enum.any?(proj.runs, &(&1.id == r1 and &1.status == :completed))

      assert Enum.any?(
               proj.messages,
               &(&1.run_id == r1 and &1.role == :assistant and not &1.streaming and
                   String.contains?(&1.text, "LITELLM_STREAM_OK"))
             )
    end

    @tag :live_litellm
    @tag skip: @live_skip
    test "McpClient.openai_tool_bridge/2 round-trips read-only governance_list through glm-5.3-flash" do
      mcp_url = System.get_env("MCP_URL") || "http://127.0.0.1:9100/mcp"

      {:ok, bridge} =
        McpClient.openai_tool_bridge(mcp_url,
          allowlist: ["governance_list"],
          timeout_ms: 30_000
        )

      assert Enum.any?(bridge.tools, fn tool ->
               get_in(tool, ["function", "name"]) == "governance_list"
             end)

      {:ok, cfg} =
        LiteLLMConfig.resolve(
          base_url: System.get_env("LITELLM_BASE_URL") || "http://127.0.0.1:3333/v1",
          default_model: System.get_env("LITELLM_MODEL") || "glm-5.3-flash",
          api_key: System.get_env("LITELLM_API_KEY"),
          stream: true,
          max_tokens: 1024,
          request_timeout_ms: 60_000,
          tools: bridge.tools,
          tool_executor: bridge.tool_executor
        )

      {:ok, rt} = AdapterHarness.start(adapters: [{OpenAiCompatibleAdapter, cfg}])
      on_exit(fn -> Runtime.stop(rt) end)

      {:ok, thread_id} =
        AdapterHarness.create_thread(rt,
          provider_instance_id: cfg.instance_id,
          model: "Default",
          runtime_mode: :full_access
        )

      repo = System.get_env("T3_MCP_TEST_REPO") || File.cwd!()

      prompt =
        "Call the governance_list tool with repo=\"#{repo}\" " <>
          "and ledger=\"open-questions\", then summarize entry oq-20261221-0001 concisely."

      {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, prompt)

      proj =
        AdapterHarness.wait_for_projection(
          rt,
          thread_id,
          fn p ->
            Enum.any?(
              p.runs,
              &(&1.id == r1 and &1.status in [:completed, :failed] and not &1.checkpoint_pending)
            )
          end,
          60_000
        )

      assert Enum.any?(proj.runs, &(&1.id == r1 and &1.status == :completed))

      tool_item =
        Enum.find(
          proj.turn_items,
          &(&1.run_id == r1 and &1.type == :dynamic_tool and &1.title == "governance_list")
        )

      assert tool_item != nil
      assert tool_item.status == :completed
      assert inspect(tool_item.payload[:output]) =~ "oq-20261221-0001"

      assert Enum.any?(
               proj.messages,
               &(&1.run_id == r1 and &1.role == :assistant and not &1.streaming and
                   String.trim(&1.text) != "")
             )
    end
  end
end
