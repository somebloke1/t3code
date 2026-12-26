defmodule T3CodeWeb.TestSupport.HttpClient do
  @moduledoc false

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

defmodule T3CodeWeb.TestSupport.WsClient do
  @moduledoc false

  import Bitwise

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

  def recv_until_match(ws, predicate, seen \\ [], timeout \\ 5_000) do
    case recv_json(ws, timeout) do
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

  def collect_json_frames(ws, count, acc \\ [])
  def collect_json_frames(ws, 0, acc), do: {Enum.reverse(acc), ws}

  def collect_json_frames(ws, count, acc) do
    {:ok, msg, ws} = recv_json(ws)
    collect_json_frames(ws, count - 1, [msg | acc])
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
