defmodule T3CodeServer.ServerBootTest do
  use ExUnit.Case, async: false

  import Bitwise

  alias T3Code.Provider.CodexAdapter

  @fake_native_script Path.expand("../../../../test/support/fake_native_providers.mjs", __DIR__)

  defmodule MiniHttp do
    def request(port, method, path, headers \\ [], body \\ "") do
      {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false, packet: :raw])

      try do
        cl_hdr =
          if byte_size(body) > 0,
            do: [{"content-length", Integer.to_string(byte_size(body))}],
            else: []

        all_headers =
          [{"host", "127.0.0.1:#{port}"}, {"connection", "close"}] ++ headers ++ cl_hdr

        raw_headers = Enum.map_join(all_headers, "", fn {k, v} -> "#{k}: #{v}\r\n" end)
        :ok = :gen_tcp.send(sock, "#{method} #{path} HTTP/1.1\r\n#{raw_headers}\r\n#{body}")
        raw = recv_all(sock, "")
        [head, resp_body] = String.split(raw, "\r\n\r\n", parts: 2)
        [status_line | header_lines] = String.split(head, "\r\n")
        [_, status_str | _] = String.split(status_line, " ", parts: 3)

        resp_headers =
          Map.new(header_lines, fn line ->
            [k, v] = String.split(line, ":", parts: 2)
            {String.downcase(String.trim(k)), String.trim(v)}
          end)

        %{status: String.to_integer(status_str), headers: resp_headers, body: resp_body}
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
  end

  defmodule MiniWs do
    @ws_guid "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    defstruct [:sock, buffer: <<>>]

    def connect(port, path) do
      {:ok, sock} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false, packet: :raw])
      key = :crypto.strong_rand_bytes(16) |> Base.encode64()

      req =
        "GET #{path} HTTP/1.1\r\n" <>
          "host: 127.0.0.1:#{port}\r\n" <>
          "upgrade: websocket\r\n" <>
          "connection: Upgrade\r\n" <>
          "sec-websocket-key: #{key}\r\n" <>
          "sec-websocket-version: 13\r\n\r\n"

      :ok = :gen_tcp.send(sock, req)
      {:ok, headers, rest} = read_head(sock, <<>>)
      expected = :crypto.hash(:sha, key <> @ws_guid) |> Base.encode64()
      true = headers["sec-websocket-accept"] == expected
      {:ok, %__MODULE__{sock: sock, buffer: rest}}
    end

    def send_json(%__MODULE__{sock: sock}, map) do
      payload = JSON.encode!(map)
      len = byte_size(payload)
      mask = :crypto.strong_rand_bytes(4)
      masked = xor(payload, mask)

      hdr =
        cond do
          len < 126 -> <<1::1, len::7>>
          len <= 65_535 -> <<1::1, 126::7, len::16>>
          true -> <<1::1, 127::7, len::64>>
        end

      :gen_tcp.send(sock, <<1::1, 0::3, 1::4, hdr::binary, mask::binary, masked::binary>>)
    end

    def recv_json(%__MODULE__{} = ws, timeout \\ 5_000) do
      {:ok, ws} = ensure(ws, 2, timeout)
      <<_::8, _::1, len7::7, rest::binary>> = ws.buffer

      {len, rest} =
        case len7 do
          n when n < 126 ->
            {n, rest}

          126 ->
            <<l::16, r::binary>> = rest
            {l, r}

          127 ->
            <<l::64, r::binary>> = rest
            {l, r}
        end

      {:ok, ws} = ensure(%{ws | buffer: rest}, len, timeout)
      <<payload::binary-size(len), tail::binary>> = ws.buffer
      {:ok, JSON.decode!(payload), %{ws | buffer: tail}}
    end

    def close(%__MODULE__{sock: sock}), do: :gen_tcp.close(sock)

    defp ensure(%__MODULE__{buffer: b} = ws, n, _t) when byte_size(b) >= n, do: {:ok, ws}

    defp ensure(%__MODULE__{sock: s, buffer: b} = ws, n, t) do
      {:ok, d} = :gen_tcp.recv(s, 0, t)
      ensure(%{ws | buffer: b <> d}, n, t)
    end

    defp read_head(s, acc) do
      case :binary.split(acc, "\r\n\r\n") do
        [head, rest] ->
          [_ | lines] = String.split(head, "\r\n")

          headers =
            Map.new(lines, fn l ->
              [k, v] = String.split(l, ":", parts: 2)
              {String.downcase(String.trim(k)), String.trim(v)}
            end)

          {:ok, headers, rest}

        [_] ->
          {:ok, d} = :gen_tcp.recv(s, 0, 5_000)
          read_head(s, acc <> d)
      end
    end

    defp xor(data, <<m0, m1, m2, m3>>), do: xor_loop(data, {m0, m1, m2, m3}, 0, <<>>)
    defp xor_loop(<<>>, _, _, acc), do: acc

    defp xor_loop(<<b, rest::binary>>, m, i, acc),
      do: xor_loop(rest, m, i + 1, <<acc::binary, bxor(b, elem(m, rem(i, 4)))>>)
  end

  defp temp_db_path(prefix) do
    dir =
      Path.join(
        System.tmp_dir!(),
        "#{prefix}_#{System.unique_integer([:positive, :monotonic])}"
      )

    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    Path.join(dir, "t3code.sqlite3")
  end

  defp fixture_adapters do
    node = System.find_executable("node") || flunk("node is required for fixture tests")

    [
      {CodexAdapter,
       %{
         instance_id: "codex-srv",
         driver: :codex,
         command: node,
         args: [@fake_native_script, "--mode", "codex"]
       }}
    ]
  end

  defp wait_until(fun, timeout_ms \\ 8_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(fun, deadline)
  end

  defp do_wait_until(fun, deadline) do
    case fun.() do
      true ->
        :ok

      false ->
        if System.monotonic_time(:millisecond) >= deadline do
          flunk("Timed out waiting for condition")
        else
          Process.sleep(25)
          do_wait_until(fun, deadline)
        end
    end
  end

  test "boots full server with SQLite, cookie auth, wsTicket, and Effect RPC" do
    db_path = temp_db_path("t3_srv_boot")
    token = "server-boot-token"

    {:ok, srv} =
      T3CodeServer.start_link(
        db_path: db_path,
        port: 0,
        auth_token: token,
        adapters: fixture_adapters(),
        capture_checkpoints: false
      )

    on_exit(fn -> T3CodeServer.stop(srv) end)

    info = T3CodeServer.info(srv)
    assert info.ephemeral_token? == false
    refute Map.has_key?(info, :auth_token)
    assert info.providers == ["codex-srv"]

    # Health & environment discovery
    assert MiniHttp.request(info.port, "GET", "/health").status == 200
    env_resp = MiniHttp.request(info.port, "GET", "/.well-known/t3/environment")
    assert env_resp.status == 200
    assert JSON.decode!(env_resp.body)["orchestrationProtocolVersion"] == 2

    # Cookie auth + wsTicket
    login =
      MiniHttp.request(
        info.port,
        "POST",
        "/api/auth/browser-session",
        [{"content-type", "application/json"}],
        JSON.encode!(%{credential: token})
      )

    assert login.status == 200
    [cookie_pair | _] = String.split(login.headers["set-cookie"], ";", parts: 2)

    sess = MiniHttp.request(info.port, "GET", "/api/auth/session", [{"cookie", cookie_pair}])
    assert JSON.decode!(sess.body)["authenticated"] == true

    ticket_resp =
      MiniHttp.request(info.port, "POST", "/api/auth/websocket-ticket/rpc", [
        {"cookie", cookie_pair}
      ])

    ticket = JSON.decode!(ticket_resp.body)["ticket"]

    {:ok, ws} = MiniWs.connect(info.port, "/ws?orchestrationProtocol=2&wsTicket=#{ticket}")

    :ok =
      MiniWs.send_json(ws, %{
        "_tag" => "Request",
        "id" => "cfg",
        "tag" => "server.getConfig",
        "payload" => %{},
        "headers" => []
      })

    {:ok, cfg_exit, ws} = MiniWs.recv_json(ws)
    assert cfg_exit["exit"]["_tag"] == "Success"
    assert [%{"instanceId" => "codex-srv"}] = cfg_exit["exit"]["value"]["providers"]

    :ok =
      MiniWs.send_json(ws, %{
        "_tag" => "Request",
        "id" => "thr",
        "tag" => "orchestration.dispatchCommand",
        "payload" => %{
          "type" => "thread.create",
          "projectId" => "prj-boot",
          "providerInstanceId" => "codex-srv",
          "title" => "Boot Test Thread"
        },
        "headers" => []
      })

    {:ok, thr_exit, ws} = MiniWs.recv_json(ws)
    assert thr_exit["exit"]["_tag"] == "Success"
    assert thr_exit["exit"]["value"]["sequence"] == 1

    MiniWs.close(ws)
  end

  test "automatically executes Runtime.recover/2 on boot and continues queued work without duplicates" do
    db_path = temp_db_path("t3_srv_recover")
    token = "server-recover-token"

    {:ok, s1} =
      T3CodeServer.start_link(
        db_path: db_path,
        port: 0,
        auth_token: token,
        adapters: fixture_adapters(),
        capture_checkpoints: false
      )

    rt1 = T3CodeServer.runtime(s1)

    {:ok, %{result: %{thread_id: thread_id}}} =
      T3Code.Orchestration.Runtime.dispatch(rt1, %{
        type: :"thread.create",
        project_id: "prj-rec",
        provider_instance_id: "codex-srv",
        title: "Auto Recovery Thread"
      })

    {:ok, %{result: %{run_id: r1}}} =
      T3Code.Orchestration.Runtime.dispatch(rt1, %{
        type: :"message.dispatch",
        thread_id: thread_id,
        text: "SLOW_TURN boot_victim"
      })

    wait_until(fn ->
      proj = T3Code.Orchestration.Runtime.get_projection(rt1, thread_id)
      Enum.any?(proj.runs, &(&1.id == r1 and &1.status == :running))
    end)

    {:ok, %{result: %{run_id: r2}}} =
      T3Code.Orchestration.Runtime.dispatch(rt1, %{
        type: :"message.dispatch",
        thread_id: thread_id,
        text: "after_auto_boot_recovery",
        dispatch_mode: %{type: :queue_after_active}
      })

    wait_until(fn ->
      proj = T3Code.Orchestration.Runtime.get_projection(rt1, thread_id)
      Enum.any?(proj.runs, &(&1.id == r2 and &1.status == :queued))
    end)

    # Simulate restart by stopping s1 and booting s2 without calling Runtime.recover manually
    T3CodeServer.stop(s1)

    {:ok, s2} =
      T3CodeServer.start_link(
        db_path: db_path,
        port: 0,
        auth_token: token,
        adapters: fixture_adapters(),
        capture_checkpoints: false
      )

    on_exit(fn -> T3CodeServer.stop(s2) end)

    info2 = T3CodeServer.info(s2)
    assert thread_id in info2.recovery.recovered_thread_ids
    assert thread_id in info2.recovery.enqueued_continue_thread_ids

    rt2 = T3CodeServer.runtime(s2)

    wait_until(fn ->
      proj = T3Code.Orchestration.Runtime.get_projection(rt2, thread_id)
      r1_s = Enum.find(proj.runs, &(&1.id == r1))
      r2_s = Enum.find(proj.runs, &(&1.id == r2))
      r1_s != nil and r1_s.status == :interrupted and r2_s != nil and r2_s.status == :completed
    end)

    final_proj = T3Code.Orchestration.Runtime.get_projection(rt2, thread_id)
    assert length(final_proj.runs) == 2

    assert Enum.any?(
             final_proj.messages,
             &(&1.run_id == r2 and &1.role == :assistant and not &1.streaming and
                 &1.text == "Codex(after_auto_boot_recovery)")
           )
  end

  test "SqliteStoreBackend.init/1 preloads domain modules so persisted projections decode with [:safe]" do
    db_path = temp_db_path("t3_srv_safe_preload")

    {:ok, s1} =
      T3CodeServer.start_link(
        db_path: db_path,
        port: 0,
        auth_token: "safe-preload-token",
        adapters: fixture_adapters(),
        capture_checkpoints: true
      )

    rt1 = T3CodeServer.runtime(s1)

    {:ok, %{result: %{thread_id: thread_id}}} =
      T3Code.Orchestration.Runtime.dispatch(rt1, %{
        type: :"thread.create",
        project_id: "prj-safe",
        provider_instance_id: "codex-srv",
        title: "Safe Preload Thread"
      })

    {:ok, %{result: %{run_id: r1}}} =
      T3Code.Orchestration.Runtime.dispatch(rt1, %{
        type: :"message.dispatch",
        thread_id: thread_id,
        text: "persist_for_safe_decode"
      })

    wait_until(fn ->
      proj = T3Code.Orchestration.Runtime.get_projection(rt1, thread_id)
      Enum.any?(proj.runs, &(&1.id == r1 and &1.status == :completed))
    end)

    T3CodeServer.stop(s1)

    {:ok, backend} = T3Code.SqliteStoreBackend.init(path: db_path)
    on_exit(fn -> T3Code.SqliteStoreBackend.close(backend) end)

    assert [%{thread: %{id: ^thread_id}, runs: [%{id: ^r1, status: :completed}]}] =
             T3Code.SqliteStoreBackend.list_projections(backend)
  end
end
