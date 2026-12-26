defmodule T3CodeWeb.ServerAndWsTest do
  use ExUnit.Case, async: true

  import Bitwise

  alias T3Code.Contracts.Capabilities

  alias T3Code.Contracts.Domain.{
    ConversationMessage,
    DomainEvent,
    Run,
    StoredEvent,
    TurnItem
  }

  alias T3Code.Contracts.Ids
  alias T3Code.Orchestration.{Runtime, Store}
  alias T3Code.ProviderTesting.{AdapterHarness, ScriptedAdapter}
  alias T3CodeWeb.{Auth, CommandOutputHub, Server, ThreadLiveEventCoalescer}

  # ---------------------------------------------------------------------------
  # Pure-OTP :gen_tcp HTTP & RFC 6455 WebSocket Test Client
  # ---------------------------------------------------------------------------

  defmodule HttpClient do
    def request(port, method, path, headers \\ [], body \\ "") do
      {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false, packet: :raw])

      try do
        content_length_hdr =
          if byte_size(body) > 0 do
            [{"content-length", Integer.to_string(byte_size(body))}]
          else
            []
          end

        all_headers =
          [{"host", "127.0.0.1:#{port}"}, {"connection", "close"}] ++
            headers ++ content_length_hdr

        raw_headers =
          Enum.map_join(all_headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)

        req = "#{method} #{path} HTTP/1.1\r\n#{raw_headers}\r\n#{body}"
        :ok = :gen_tcp.send(sock, req)

        raw = recv_all(sock, "")
        parse_http_response(raw)
      after
        :gen_tcp.close(sock)
      end
    end

    defp recv_all(sock, acc) do
      case :gen_tcp.recv(sock, 0, 5_000) do
        {:ok, data} -> recv_all(sock, acc <> data)
        {:error, :closed} -> acc
      end
    end

    defp parse_http_response(raw) do
      [head, body] = String.split(raw, "\r\n\r\n", parts: 2)
      [status_line | header_lines] = String.split(head, "\r\n")
      [_, status_str | _] = String.split(status_line, " ", parts: 3)

      headers =
        Map.new(header_lines, fn line ->
          [k, v] = String.split(line, ":", parts: 2)
          {String.downcase(String.trim(k)), String.trim(v)}
        end)

      %{status: String.to_integer(status_str), headers: headers, body: body}
    end
  end

  defmodule WsClient do
    @ws_guid "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    defstruct [:sock, buffer: <<>>]

    def connect(port, path, headers \\ []) do
      {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false, packet: :raw])
      key = :crypto.strong_rand_bytes(16) |> Base.encode64()

      req_headers =
        [
          {"host", "127.0.0.1:#{port}"},
          {"upgrade", "websocket"},
          {"connection", "Upgrade"},
          {"sec-websocket-key", key},
          {"sec-websocket-version", "13"}
        ] ++ headers

      raw_headers = Enum.map_join(req_headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)
      req = "GET #{path} HTTP/1.1\r\n#{raw_headers}\r\n"
      :ok = :gen_tcp.send(sock, req)

      case read_http_head(sock, <<>>) do
        {:ok, status, resp_headers, rest} ->
          if status == 101 do
            expected_accept =
              :crypto.hash(:sha, key <> @ws_guid) |> Base.encode64()

            if Map.get(resp_headers, "sec-websocket-accept") != expected_accept do
              :gen_tcp.close(sock)
              {:error, {:invalid_accept, resp_headers}}
            else
              {:ok, %__MODULE__{sock: sock, buffer: rest}}
            end
          else
            body = drain_rest(sock, rest)
            :gen_tcp.close(sock)
            {:rejected, %{status: status, headers: resp_headers, body: body}}
          end

        {:error, reason} ->
          :gen_tcp.close(sock)
          {:error, reason}
      end
    end

    def send_json(%__MODULE__{} = ws, payload) do
      send_text(ws, JSON.encode!(payload))
    end

    def send_text(%__MODULE__{sock: sock}, text) when is_binary(text) do
      :gen_tcp.send(sock, encode_masked_frame(0x1, text))
    end

    def close(%__MODULE__{sock: sock}) do
      _ = :gen_tcp.send(sock, encode_masked_frame(0x8, <<1000::16>>))
      :gen_tcp.close(sock)
    end

    def recv_json(%__MODULE__{} = ws, timeout \\ 5_000) do
      case recv_frame(ws, timeout) do
        {:text, payload, ws} -> {:ok, JSON.decode!(payload), ws}
        other -> other
      end
    end

    def recv_frame(%__MODULE__{} = ws, timeout \\ 5_000) do
      with {:ok, ws} <- ensure_bytes(ws, 2, timeout) do
        <<_fin::1, _rsv::3, opcode::4, masked::1, len7::7, rest::binary>> = ws.buffer

        with {:ok, payload_len, ws} <- read_payload_length(%{ws | buffer: rest}, len7, timeout),
             {:ok, mask_key, ws} <- read_mask_key(ws, masked, timeout),
             {:ok, payload, ws} <- read_exact(ws, payload_len, timeout) do
          unmasked = if mask_key, do: xor_mask(payload, mask_key), else: payload

          case opcode do
            0x1 ->
              {:text, unmasked, ws}

            0x8 ->
              {:close, unmasked, ws}

            0x9 ->
              _ = :gen_tcp.send(ws.sock, encode_masked_frame(0xA, unmasked))
              recv_frame(ws, timeout)

            0xA ->
              recv_frame(ws, timeout)

            other ->
              {:other, other, unmasked, ws}
          end
        end
      end
    end

    defp read_payload_length(ws, len7, _timeout) when len7 < 126, do: {:ok, len7, ws}

    defp read_payload_length(ws, 126, timeout) do
      with {:ok, <<len16::16>>, ws} <- read_exact(ws, 2, timeout) do
        {:ok, len16, ws}
      end
    end

    defp read_payload_length(ws, 127, timeout) do
      with {:ok, <<len64::64>>, ws} <- read_exact(ws, 8, timeout) do
        {:ok, len64, ws}
      end
    end

    defp read_mask_key(ws, 0, _timeout), do: {:ok, nil, ws}
    defp read_mask_key(ws, 1, timeout), do: read_exact(ws, 4, timeout)

    defp read_exact(ws, 0, _timeout), do: {:ok, <<>>, ws}

    defp read_exact(ws, n, timeout) do
      with {:ok, ws} <- ensure_bytes(ws, n, timeout) do
        <<chunk::binary-size(n), rest::binary>> = ws.buffer
        {:ok, chunk, %{ws | buffer: rest}}
      end
    end

    defp ensure_bytes(%__MODULE__{buffer: buf} = ws, n, _timeout) when byte_size(buf) >= n do
      {:ok, ws}
    end

    defp ensure_bytes(%__MODULE__{sock: sock, buffer: buf} = ws, n, timeout) do
      case :gen_tcp.recv(sock, 0, timeout) do
        {:ok, data} -> ensure_bytes(%{ws | buffer: buf <> data}, n, timeout)
        {:error, reason} -> {:error, reason}
      end
    end

    defp encode_masked_frame(opcode, payload) do
      len = byte_size(payload)
      mask_key = :crypto.strong_rand_bytes(4)
      masked_payload = xor_mask(payload, mask_key)

      len_header =
        cond do
          len < 126 -> <<1::1, len::7>>
          len <= 65_535 -> <<1::1, 126::7, len::16>>
          true -> <<1::1, 127::7, len::64>>
        end

      <<1::1, 0::3, opcode::4, len_header::binary, mask_key::binary, masked_payload::binary>>
    end

    defp xor_mask(data, <<m0, m1, m2, m3>>), do: xor_mask(data, {m0, m1, m2, m3}, 0, <<>>)

    defp xor_mask(<<>>, _mask, _idx, acc), do: acc

    defp xor_mask(<<byte, rest::binary>>, mask, idx, acc) do
      masked = bxor(byte, elem(mask, rem(idx, 4)))
      xor_mask(rest, mask, idx + 1, <<acc::binary, masked>>)
    end

    defp read_http_head(sock, acc) do
      case :binary.split(acc, "\r\n\r\n") do
        [head, rest] ->
          [status_line | header_lines] = String.split(head, "\r\n")
          [_, status_str | _] = String.split(status_line, " ", parts: 3)

          headers =
            Map.new(header_lines, fn line ->
              [k, v] = String.split(line, ":", parts: 2)
              {String.downcase(String.trim(k)), String.trim(v)}
            end)

          {:ok, String.to_integer(status_str), headers, rest}

        [_] ->
          case :gen_tcp.recv(sock, 0, 5_000) do
            {:ok, data} -> read_http_head(sock, acc <> data)
            {:error, reason} -> {:error, reason}
          end
      end
    end

    defp drain_rest(sock, acc) do
      case :gen_tcp.recv(sock, 0, 200) do
        {:ok, data} -> drain_rest(sock, acc <> data)
        {:error, _} -> acc
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp start_stack(opts \\ []) do
    adapter_cfg =
      Keyword.get(opts, :adapter_cfg, %{
        instance_id: "prov-1",
        driver: :scripted,
        capabilities: Capabilities.new(threads: [can_fork_thread: true])
      })

    rt_opts =
      [adapters: [{ScriptedAdapter, adapter_cfg}], capture_checkpoints: false]
      |> Keyword.merge(Keyword.get(opts, :runtime_opts, []))

    {:ok, rt} = Runtime.start_link(rt_opts)
    token = Keyword.get(opts, :auth_token, "super-secret-w1-token")
    coalesce_ms = Keyword.get(opts, :coalesce_ms, 25)
    hub_opts = Keyword.get(opts, :hub_opts)

    server_opts =
      [runtime: rt, auth_token: token, coalesce_ms: coalesce_ms] ++
        if(hub_opts, do: [command_output_hub: start_hub!(hub_opts)], else: [])

    {:ok, server} = Server.start_link(server_opts)

    on_exit(fn ->
      Server.stop(server)
      Runtime.stop(rt)
    end)

    %{rt: rt, server: server, port: Server.port(server), token: token}
  end

  defp start_hub!(hub_opts) do
    {:ok, hub} = CommandOutputHub.start_link(hub_opts)
    on_exit(fn -> if Process.alive?(hub), do: GenServer.stop(hub, :normal) end)
    hub
  end

  defp recv_until_match(ws, predicate, seen \\ [], timeout \\ 5_000) do
    case WsClient.recv_json(ws, timeout) do
      {:ok, msg, ws} ->
        if predicate.(msg) do
          {:ok, msg, Enum.reverse(seen), ws}
        else
          recv_until_match(ws, predicate, [msg | seen], timeout)
        end

      other ->
        {:error, other, Enum.reverse(seen)}
    end
  end

  defp collect_json_frames(ws, count, acc \\ [])
  defp collect_json_frames(ws, 0, acc), do: {Enum.reverse(acc), ws}

  defp collect_json_frames(ws, count, acc) do
    {:ok, msg, ws} = WsClient.recv_json(ws)
    collect_json_frames(ws, count - 1, [msg | acc])
  end

  # ---------------------------------------------------------------------------
  # 1. Health & Auth Tests (HTTP + WS Upgrade Rejection)
  # ---------------------------------------------------------------------------

  test "GET /health succeeds without token; all protected HTTP and WS routes return 401 when unauthorized" do
    %{port: port, token: token, rt: rt} = start_stack()

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "prov-1",
        title: "Auth check"
      )

    # Constant-time helper checks (including differing lengths)
    assert Auth.valid_token?(token, token)
    refute Auth.valid_token?("short", token)
    refute Auth.valid_token?(token <> "x", token)
    refute Auth.valid_token?("", token)
    refute Auth.valid_token?(nil, token)

    # /health works without token
    health = HttpClient.request(port, "GET", "/health")
    assert health.status == 200
    assert JSON.decode!(health.body) == %{"ok" => true}

    # Protected HTTP routes return 401 without token and with wrong token
    for {method, path, body} <- [
          {"GET", "/api/v2/shell", ""},
          {"GET", "/api/v2/threads/#{thread_id}", ""},
          {"POST", "/api/v2/rpc", ~s({"id":1,"method":"orchestration.v2.getShellSnapshot"})}
        ] do
      unauth = HttpClient.request(port, method, path, [], body)
      assert unauth.status == 401
      assert JSON.decode!(unauth.body) == %{"error" => "unauthorized"}

      wrong =
        HttpClient.request(
          port,
          method,
          path,
          [{"authorization", "Bearer wrong-token"}],
          body
        )

      assert wrong.status == 401
      assert JSON.decode!(wrong.body) == %{"error" => "unauthorized"}
    end

    # Unauthenticated WS upgrade is rejected with HTTP 401 BEFORE upgrade
    assert {:rejected, %{status: 401, body: body}} = WsClient.connect(port, "/ws")
    assert JSON.decode!(body) == %{"error" => "unauthorized"}

    assert {:rejected, %{status: 401, body: body2}} =
             WsClient.connect(port, "/ws?token=invalid-token")

    assert JSON.decode!(body2) == %{"error" => "unauthorized"}
  end

  # ---------------------------------------------------------------------------
  # 2. Authenticated HTTP Shell / Projection / RPC Dispatch
  # ---------------------------------------------------------------------------

  test "authenticated HTTP shell, thread projection, and RPC dispatch work with Bearer and x-t3-token" do
    %{port: port, token: token, server: server} = start_stack()

    assert Server.base_url(server) == "http://127.0.0.1:#{port}"
    assert Server.ws_url(server) == "ws://127.0.0.1:#{port}/ws"

    # Dispatch thread.create via POST /api/v2/rpc with x-t3-token
    create_rpc =
      JSON.encode!(%{
        id: "req-create",
        method: "orchestration.v2.dispatchCommand",
        params: %{
          command: %{
            type: "thread.create",
            projectId: "proj-http",
            providerInstanceId: "prov-1",
            title: "HTTP Created Thread",
            runtimeMode: "full-access"
          }
        }
      })

    rpc_resp =
      HttpClient.request(
        port,
        "POST",
        "/api/v2/rpc",
        [{"x-t3-token", token}, {"content-type", "application/json"}],
        create_rpc
      )

    assert rpc_resp.status == 200
    decoded_rpc = JSON.decode!(rpc_resp.body)
    assert decoded_rpc["id"] == "req-create"
    thread_id = decoded_rpc["result"]["result"]["threadId"]
    assert is_binary(thread_id)

    # GET /api/v2/shell via Authorization: Bearer
    shell_resp =
      HttpClient.request(port, "GET", "/api/v2/shell", [{"authorization", "Bearer #{token}"}])

    assert shell_resp.status == 200
    shell = JSON.decode!(shell_resp.body)
    assert [thread_summary] = shell["threads"]
    assert thread_summary["id"] == thread_id
    assert thread_summary["title"] == "HTTP Created Thread"
    assert thread_summary["runtimeMode"] == "full_access"
    assert thread_summary["activeProviderInstanceId"] == "prov-1"
    assert thread_summary["runCount"] == 0
    assert thread_summary["latestRunStatus"] == nil
    assert shell["archivedThreads"] == []
    assert is_binary(shell["generatedAt"])

    # GET /api/v2/threads/:thread_id (200 and 404)
    proj_resp =
      HttpClient.request(port, "GET", "/api/v2/threads/#{thread_id}", [{"x-t3-token", token}])

    assert proj_resp.status == 200
    proj = JSON.decode!(proj_resp.body)
    assert proj["thread"]["id"] == thread_id
    assert proj["thread"]["title"] == "HTTP Created Thread"
    assert proj["runs"] == []

    missing_resp =
      HttpClient.request(port, "GET", "/api/v2/threads/missing-thread", [{"x-t3-token", token}])

    assert missing_resp.status == 404

    # Malformed JSON & unknown method on /api/v2/rpc
    bad_json =
      HttpClient.request(port, "POST", "/api/v2/rpc", [{"x-t3-token", token}], "{not-json")

    assert bad_json.status == 400
    assert JSON.decode!(bad_json.body)["error"]["code"] == -32_700

    unknown_method =
      HttpClient.request(
        port,
        "POST",
        "/api/v2/rpc",
        [{"x-t3-token", token}],
        ~s({"id":99,"method":"no.such.method"})
      )

    assert unknown_method.status == 200
    assert JSON.decode!(unknown_method.body)["error"]["code"] == -32_601
  end

  # ---------------------------------------------------------------------------
  # 3. Authenticated WS subscribeThread + dispatchCommand + Coalesced Live Push
  # ---------------------------------------------------------------------------

  test "authenticated WS subscribeThread + dispatchCommand delivers ordered coalesced live push frames" do
    test_pid = self()

    adapter_cfg = %{
      instance_id: "prov-1",
      driver: :scripted,
      capabilities: Capabilities.new(),
      default_behavior: {:hold_open, []},
      observer: test_pid
    }

    %{port: port, token: token, rt: rt} =
      start_stack(adapter_cfg: adapter_cfg, coalesce_ms: 80)

    {:ok, ws} = WsClient.connect(port, "/ws?token=#{token}")

    # Create thread over WS RPC
    :ok =
      WsClient.send_json(ws, %{
        id: 1,
        method: "orchestration.v2.dispatchCommand",
        params: %{
          command: %{
            type: "thread.create",
            projectId: "proj-ws",
            providerInstanceId: "prov-1",
            title: "WS Live Thread"
          }
        }
      })

    {:ok, create_ack, ws} = WsClient.recv_json(ws)
    assert create_ack["id"] == 1
    thread_id = create_ack["result"]["result"]["threadId"]

    # Subscribe to thread (replays existing thread.created event)
    :ok =
      WsClient.send_json(ws, %{
        id: 2,
        method: "orchestration.v2.subscribeThread",
        params: %{threadId: thread_id, afterSequence: 0}
      })

    {:ok, sub_ack, ws} = WsClient.recv_json(ws)
    assert sub_ack["id"] == 2
    assert sub_ack["result"]["replayedCount"] == 1
    assert sub_ack["result"]["lastSequence"] == 1

    {:ok, replayed_ev, ws} = WsClient.recv_json(ws)
    assert replayed_ev["type"] == "orchestration.event"
    assert replayed_ev["sequence"] == 1
    assert replayed_ev["event"]["type"] == "thread.created"

    # Dispatch message over WS -> starts run on ScriptedAdapter
    :ok =
      WsClient.send_json(ws, %{
        id: 3,
        method: "orchestration.v2.dispatchCommand",
        params: %{
          command: %{
            type: "message.dispatch",
            threadId: thread_id,
            text: "Stream me a reply"
          }
        }
      })

    {:ok, msg_ack, _, ws} =
      recv_until_match(ws, fn frame -> frame["id"] == 3 end)

    run_id = msg_ack["result"]["result"]["runId"]
    assert is_binary(run_id)

    # Grab session pid & turn input from observer
    assert_receive {:scripted_adapter, {:session_opened, _ps_id, session_pid}}, 2_000
    assert_receive {:scripted_adapter, {:start_turn, turn_input}}, 2_000

    # Wait until run is running in projection
    Enum.reduce_while(1..50, nil, fn _, _ ->
      proj = Runtime.get_projection(rt, thread_id)

      if Enum.any?(proj.runs, &(&1.id == run_id and &1.status == :running)) do
        {:halt, :ok}
      else
        Process.sleep(10)
        {:cont, nil}
      end
    end)

    # Emit 3 consecutive streaming message deltas + final non-streaming message + terminal
    msg_id = Ids.message_id()
    now = DateTime.utc_now()

    for partial <- ["Hello", "Hello, world", "Hello, world! Streaming"] do
      :ok =
        GenServer.call(
          session_pid,
          {:emit_custom,
           %{
             type: :"message.updated",
             driver: :scripted,
             message: %ConversationMessage{
               id: msg_id,
               thread_id: thread_id,
               run_id: run_id,
               node_id: turn_input.root_node_id,
               role: :assistant,
               text: partial,
               streaming: true,
               created_at: now,
               updated_at: now
             }
           }}
        )
    end

    # Non-streaming message immediately flushes the coalesced deltas first!
    :ok =
      GenServer.call(
        session_pid,
        {:emit_custom,
         %{
           type: :"message.updated",
           driver: :scripted,
           message: %ConversationMessage{
             id: msg_id,
             thread_id: thread_id,
             run_id: run_id,
             node_id: turn_input.root_node_id,
             role: :assistant,
             text: "Hello, world! Streaming complete.",
             streaming: false,
             created_at: now,
             updated_at: now
           }
         }}
      )

    :ok =
      GenServer.call(
        session_pid,
        {:emit_custom,
         %{
           type: :"turn.terminal",
           driver: :scripted,
           thread_id: thread_id,
           provider_thread_id: turn_input.provider_thread.id,
           provider_turn_id: turn_input.provider_turn_id,
           run_ordinal: turn_input.run_ordinal,
           status: :completed,
           failure: nil,
           thread_disposition: :reusable
         }}
      )

    # Receive until we observe the completed run.updated push frame
    {:ok, _terminal_push, prior_frames, ws} =
      recv_until_match(ws, fn frame ->
        frame["type"] == "orchestration.event" and
          frame["event"]["type"] == "run.updated" and
          frame["event"]["payload"]["status"] == "completed"
      end)

    all_events = Enum.filter(prior_frames, &(&1["type"] == "orchestration.event"))

    # Verify strict monotonic sequence ordering across all pushed events
    sequences = Enum.map(all_events, & &1["sequence"])
    assert sequences == Enum.sort(sequences)
    assert Enum.uniq(sequences) == sequences

    # Verify streaming deltas coalesced into fewer frames with coalescedCount == 3
    coalesced_streaming =
      Enum.find(all_events, fn ev ->
        ev["event"]["type"] == "message.updated" and
          ev["event"]["payload"]["id"] == msg_id and
          ev["event"]["payload"]["streaming"] == true
      end)

    assert coalesced_streaming != nil
    assert coalesced_streaming["coalescedCount"] == 3
    assert coalesced_streaming["firstSequence"] < coalesced_streaming["lastSequence"]
    assert coalesced_streaming["event"]["payload"]["text"] == "Hello, world! Streaming"

    # Final non-streaming message arrived strictly AFTER the coalesced streaming frame
    final_msg =
      Enum.find(all_events, fn ev ->
        ev["event"]["type"] == "message.updated" and
          ev["event"]["payload"]["id"] == msg_id and
          ev["event"]["payload"]["streaming"] == false
      end)

    assert final_msg["sequence"] > coalesced_streaming["lastSequence"]

    # Fetch projection over WS RPC (also exercises >126-byte WS server frames)
    :ok =
      WsClient.send_json(ws, %{
        id: 4,
        method: "orchestration.v2.getThreadProjection",
        params: %{threadId: thread_id}
      })

    {:ok, proj_ack, ws} = WsClient.recv_json(ws)
    assert proj_ack["id"] == 4
    assert hd(proj_ack["result"]["runs"])["status"] == "completed"

    assert Enum.any?(
             proj_ack["result"]["messages"],
             &(&1["id"] == msg_id and &1["text"] == "Hello, world! Streaming complete.")
           )

    # Malformed JSON and unknown method over WS return JSON-RPC error envelopes cleanly
    :ok = WsClient.send_text(ws, "{bad-json")
    {:ok, parse_err, ws} = WsClient.recv_json(ws)
    assert parse_err["id"] == nil
    assert parse_err["error"]["code"] == -32_700

    :ok = WsClient.send_json(ws, %{id: 5, method: "unknown.ws.method", params: %{}})
    {:ok, method_err, ws} = WsClient.recv_json(ws)
    assert method_err["id"] == 5
    assert method_err["error"]["code"] == -32_601

    WsClient.close(ws)
  end

  # ---------------------------------------------------------------------------
  # 4. Authenticated WS CommandOutputHub Catch-Up, Live Stream, and Eviction
  # ---------------------------------------------------------------------------

  test "authenticated WS subscribeCommandOutput delivers catch-up, live frames, done: true, and honors bounded eviction" do
    %{port: port, token: token, server: server} =
      start_stack(hub_opts: [max_bytes_per_item: 12])

    hub = Server.command_output_hub(server)
    thread_id = "thr-cmd-1"
    item_id = "item-cmd-1"

    # Append 3 chunks of 5 bytes each -> 15 bytes > 12 => oldest chunk (seq 1) evicted!
    {:ok, _} = CommandOutputHub.append(hub, thread_id, item_id, "aaaaa")
    {:ok, _} = CommandOutputHub.append(hub, thread_id, item_id, "bbbbb")
    {:ok, _} = CommandOutputHub.append(hub, thread_id, item_id, "ccccc")

    snapshot = CommandOutputHub.snapshot(hub, thread_id, item_id)
    assert Enum.map(snapshot, & &1.seq) == [2, 3]
    assert Enum.map(snapshot, & &1.chunk) == ["bbbbb", "ccccc"]

    {:ok, ws} = WsClient.connect(port, "/ws?token=#{token}")

    :ok =
      WsClient.send_json(ws, %{
        id: 10,
        method: "orchestration.v2.subscribeCommandOutput",
        params: %{threadId: thread_id, itemId: item_id, afterSeq: 0}
      })

    {:ok, sub_ack, ws} = WsClient.recv_json(ws)
    assert sub_ack["id"] == 10
    assert sub_ack["result"]["replayedCount"] == 2
    assert sub_ack["result"]["lastSeq"] == 3

    {[c2, c3], ws} = collect_json_frames(ws, 2)
    assert %{"type" => "command.output", "seq" => 2, "chunk" => "bbbbb", "done" => false} = c2
    assert %{"type" => "command.output", "seq" => 3, "chunk" => "ccccc", "done" => false} = c3

    # Live chunk + completion
    {:ok, _} = CommandOutputHub.append(hub, thread_id, item_id, "ddddd")
    {:ok, _} = CommandOutputHub.complete(hub, thread_id, item_id, 0)

    {[c4, c5], ws} = collect_json_frames(ws, 2)
    assert %{"type" => "command.output", "seq" => 4, "chunk" => "ddddd", "done" => false} = c4

    assert %{
             "type" => "command.output",
             "seq" => 5,
             "chunk" => "",
             "done" => true,
             "exitCode" => 0
           } = c5

    WsClient.close(ws)
  end

  # ---------------------------------------------------------------------------
  # 5. Disconnect & Reconnect Catch-Up via Store.list_events
  # ---------------------------------------------------------------------------

  test "disconnect and reconnect with afterSequence replays every missed committed event in exact monotonic order" do
    %{port: port, token: token, rt: rt} = start_stack()

    {:ok, thread_id} =
      AdapterHarness.create_thread(rt,
        provider_instance_id: "prov-1",
        title: "Reconnect"
      )

    # Client 1 connects and catches up to seq N
    {:ok, ws1} = WsClient.connect(port, "/ws?token=#{token}")

    :ok =
      WsClient.send_json(ws1, %{
        id: 1,
        method: "orchestration.v2.subscribeThread",
        params: %{threadId: thread_id, afterSequence: 0}
      })

    {:ok, ack1, ws1} = WsClient.recv_json(ws1)
    seq_n = ack1["result"]["lastSequence"]
    assert ack1["result"]["replayedCount"] == 1
    {:ok, _ev1, ws1} = WsClient.recv_json(ws1)

    # Disconnect Client 1
    WsClient.close(ws1)

    # Commit 3 new events while disconnected
    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"thread.metadata.update",
        thread_id: thread_id,
        title: "Title Two"
      })

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"thread.runtime-mode.set",
        thread_id: thread_id,
        runtime_mode: :auto
      })

    {:ok, _} =
      Runtime.dispatch(rt, %{
        type: :"thread.metadata.update",
        thread_id: thread_id,
        title: "Title Three"
      })

    expected_missed = Store.list_events(rt.store, thread_id: thread_id, after_sequence: seq_n)
    assert length(expected_missed) == 3

    # Client 2 reconnects with afterSequence: seq_n
    {:ok, ws2} = WsClient.connect(port, "/ws?token=#{token}")

    :ok =
      WsClient.send_json(ws2, %{
        id: 2,
        method: "orchestration.v2.subscribeThread",
        params: %{threadId: thread_id, afterSequence: seq_n}
      })

    {:ok, ack2, ws2} = WsClient.recv_json(ws2)
    assert ack2["id"] == 2
    assert ack2["result"]["replayedCount"] == 3
    assert ack2["result"]["lastSequence"] == List.last(expected_missed).sequence

    {replayed_frames, ws2} = collect_json_frames(ws2, 3)

    assert Enum.map(replayed_frames, & &1["sequence"]) ==
             Enum.map(expected_missed, & &1.sequence)

    assert Enum.map(replayed_frames, & &1["event"]["id"]) ==
             Enum.map(expected_missed, & &1.event.id)

    WsClient.close(ws2)
  end

  # ---------------------------------------------------------------------------
  # 6. Direct Unit Test of ThreadLiveEventCoalescer
  # ---------------------------------------------------------------------------

  test "ThreadLiveEventCoalescer merges consecutive streaming deltas and flushes before structural events" do
    coalescer = ThreadLiveEventCoalescer.new(window_ms: 50)
    thread_id = "thr-coal-1"
    msg_id = "msg-1"
    item_id = "item-1"
    now = DateTime.utc_now()

    msg_ev = fn seq, text, streaming ->
      %StoredEvent{
        sequence: seq,
        event: %DomainEvent{
          id: "ev-#{seq}",
          type: :"message.updated",
          thread_id: thread_id,
          occurred_at: now,
          payload: %ConversationMessage{
            id: msg_id,
            thread_id: thread_id,
            role: :assistant,
            text: text,
            streaming: streaming,
            created_at: now,
            updated_at: now
          }
        }
      }
    end

    item_ev = fn seq, status, output ->
      %StoredEvent{
        sequence: seq,
        event: %DomainEvent{
          id: "ev-#{seq}",
          type: :"turn-item.updated",
          thread_id: thread_id,
          occurred_at: now,
          payload: %TurnItem{
            id: item_id,
            thread_id: thread_id,
            type: :command_execution,
            ordinal: 1,
            status: status,
            payload: %{output: output},
            updated_at: now
          }
        }
      }
    end

    run_ev = fn seq ->
      %StoredEvent{
        sequence: seq,
        event: %DomainEvent{
          id: "ev-#{seq}",
          type: :"run.updated",
          thread_id: thread_id,
          run_id: "run-1",
          occurred_at: now,
          payload: %Run{
            id: "run-1",
            thread_id: thread_id,
            ordinal: 1,
            provider_instance_id: "prov-1",
            model_selection:
              T3Code.Contracts.RuntimePolicy.ModelSelection.new("prov-1", "Default"),
            user_message_id: "u-1",
            status: :completed
          }
        }
      }
    end

    # Push 3 streaming message deltas within window -> buffered, nothing emitted yet
    {e1, coalescer} = ThreadLiveEventCoalescer.push(coalescer, msg_ev.(10, "A", true), 1000)
    {e2, coalescer} = ThreadLiveEventCoalescer.push(coalescer, msg_ev.(11, "AB", true), 1010)
    {e3, coalescer} = ThreadLiveEventCoalescer.push(coalescer, msg_ev.(12, "ABC", true), 1020)
    assert e1 == []
    assert e2 == []
    assert e3 == []

    # Non-streaming message.updated flushes 10..12 BEFORE emitting seq 13
    {e4, coalescer} = ThreadLiveEventCoalescer.push(coalescer, msg_ev.(13, "ABCD", false), 1030)

    assert [
             %{
               firstSequence: 10,
               lastSequence: 12,
               coalescedCount: 3,
               stored_event: %StoredEvent{sequence: 12}
             },
             %{
               firstSequence: 13,
               lastSequence: 13,
               coalescedCount: 1,
               stored_event: %StoredEvent{sequence: 13}
             }
           ] = e4

    # Push 2 running turn-item deltas -> buffered
    {e5, coalescer} =
      ThreadLiveEventCoalescer.push(coalescer, item_ev.(14, :running, "out1"), 1040)

    {e6, coalescer} =
      ThreadLiveEventCoalescer.push(coalescer, item_ev.(15, :running, "out2"), 1045)

    assert e5 == []
    assert e6 == []

    # Structural run.updated event flushes 14..15 BEFORE emitting seq 16
    {e7, coalescer} = ThreadLiveEventCoalescer.push(coalescer, run_ev.(16), 1050)

    assert [
             %{firstSequence: 14, lastSequence: 15, coalescedCount: 2},
             %{firstSequence: 16, lastSequence: 16, coalescedCount: 1}
           ] = e7

    # Window expiry via flush_due/2
    {[], coalescer} = ThreadLiveEventCoalescer.push(coalescer, msg_ev.(17, "X", true), 2000)
    {[], coalescer} = ThreadLiveEventCoalescer.flush_due(coalescer, 2040)

    {[%{firstSequence: 17, lastSequence: 17, coalescedCount: 1}], coalescer} =
      ThreadLiveEventCoalescer.flush_due(coalescer, 2050)

    # flush/1 on empty coalescer is a no-op
    assert {[], ^coalescer} = ThreadLiveEventCoalescer.flush(coalescer)
  end
end
