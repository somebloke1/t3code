defmodule T3Code.Provider.McpClient do
  @moduledoc """
  Zero-dependency MCP Streamable-HTTP / JSON-RPC 2.0 client built on Erlang/OTP
  `:httpc` and Elixir 1.18 `JSON`.

  Supports ContextForge FastMCP Streamable-HTTP endpoints requiring
  `Accept: application/json, text/event-stream` and `Content-Type: application/json`,
  capturing `mcp-session-id` headers, parsing both JSON and `text/event-stream`
  responses, and bridging MCP tools to `OpenAiCompatibleAdapter` function schemas
  and `:tool_executor` callbacks.
  """

  @default_protocol_version "2025-03-26"
  @default_client_info %{"name" => "t3_code_elixir", "version" => "0.1.0"}
  @default_timeout_ms 30_000
  @accept_header ~c"application/json, text/event-stream"

  @type session :: %{
          url: String.t(),
          session_id: String.t() | nil,
          protocol_version: String.t(),
          server_info: map() | nil,
          server_capabilities: map() | nil,
          headers: [{String.t(), String.t()}],
          timeout_ms: pos_integer()
        }

  @doc """
  Initializes an MCP Streamable-HTTP session against `url`.

  Sends `initialize`, captures any `mcp-session-id` response header, and then
  delivers `notifications/initialized` (tolerating HTTP 200/202/204).
  """
  @spec initialize(String.t(), keyword()) :: {:ok, session()} | {:error, term()}
  def initialize(url, opts \\ []) when is_binary(url) and is_list(opts) do
    with :ok <- validate_url(url),
         :ok <- ensure_http_clients() do
      timeout_ms = Keyword.get(opts, :timeout_ms, @default_timeout_ms)
      protocol_version = Keyword.get(opts, :protocol_version, @default_protocol_version)
      capabilities = Keyword.get(opts, :capabilities, %{})
      client_info = Keyword.get(opts, :client_info, @default_client_info)
      extra_headers = normalize_extra_headers(opts)

      base_session = %{
        url: url,
        session_id: nil,
        protocol_version: protocol_version,
        server_info: nil,
        server_capabilities: nil,
        headers: extra_headers,
        timeout_ms: timeout_ms
      }

      params = %{
        "protocolVersion" => protocol_version,
        "capabilities" => capabilities,
        "clientInfo" => client_info
      }

      with {:ok, result, resp_headers} <- rpc_request(base_session, "initialize", params),
           session_id = extract_header(resp_headers, "mcp-session-id") || nil,
           session = %{
             base_session
             | session_id: session_id,
               protocol_version: Map.get(result, "protocolVersion", protocol_version),
               server_info: Map.get(result, "serverInfo"),
               server_capabilities: Map.get(result, "capabilities")
           },
           :ok <- send_notification(session, "notifications/initialized", %{}) do
        {:ok, session}
      end
    end
  end

  @doc """
  Lists available MCP tools via `tools/list`.

  Accepts an initialized `session` map or a `url` string (which triggers
  automatic `initialize/2`).
  """
  @spec list_tools(session() | String.t(), keyword()) :: {:ok, [map()]} | {:error, term()}
  def list_tools(session_or_url, opts \\ []) do
    with {:ok, session} <- ensure_session(session_or_url, opts) do
      fetch_tools_pages(session, nil, [])
    end
  end

  @doc """
  Invokes an MCP tool via `tools/call`.

  Accepts an initialized `session` map or a `url` string (which triggers
  automatic `initialize/2`).
  """
  @spec call_tool(session() | String.t(), String.t(), map(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def call_tool(session_or_url, name, args \\ %{}, opts \\ [])
      when is_binary(name) and is_map(args) do
    with {:ok, session} <- ensure_session(session_or_url, opts),
         {:ok, result, _resp_headers} <-
           rpc_request(session, "tools/call", %{"name" => name, "arguments" => args}) do
      {:ok, result}
    end
  end

  @doc """
  Lists MCP tools (filtered by optional `:allowlist`), converts them into
  OpenAI-compatible function tool definitions, and builds a `:tool_executor`
  callback compatible with `T3Code.Provider.OpenAiCompatibleAdapter`.
  """
  @spec openai_tool_bridge(session() | String.t(), keyword()) ::
          {:ok,
           %{
             tools: [map()],
             tool_executor: (String.t(), map() -> {:ok, term()} | {:error, term()}),
             session: session()
           }}
          | {:error, term()}
  def openai_tool_bridge(session_or_url, opts \\ []) when is_list(opts) do
    allowlist = normalize_allowlist(Keyword.get(opts, :allowlist))

    with {:ok, session} <- ensure_session(session_or_url, opts),
         {:ok, raw_tools} <- list_tools(session, opts) do
      filtered_tools = filter_tools(raw_tools, allowlist)
      openai_tools = Enum.map(filtered_tools, &to_openai_tool/1)
      allowed_names = MapSet.new(filtered_tools, &Map.get(&1, "name"))

      tool_executor = fn tool_name, args_map ->
        execute_bridged_tool(session, allowed_names, tool_name, args_map, opts)
      end

      {:ok, %{tools: openai_tools, tool_executor: tool_executor, session: session}}
    end
  end

  @doc """
  Parses an MCP HTTP response body using either a `content-type` string or a
  list of HTTP response headers.

  Supports both direct `application/json` payloads and multi-line / multi-event
  `text/event-stream` SSE payloads.
  """
  @spec parse_rpc_response(
          binary(),
          String.t() | [{charlist() | String.t(), charlist() | String.t()}] | nil
        ) :: {:ok, map()} | {:error, term()}
  def parse_rpc_response(body, headers) when is_binary(body) and is_list(headers) do
    parse_rpc_response(body, extract_header(headers, "content-type"))
  end

  def parse_rpc_response(body, content_type)
      when is_binary(body) and (is_binary(content_type) or is_nil(content_type)) do
    media_type = normalize_media_type(content_type)

    cond do
      media_type == "text/event-stream" ->
        parse_sse_rpc_response(body)

      is_nil(media_type) and sse_like?(body) ->
        parse_sse_rpc_response(body)

      is_nil(media_type) or media_type == "application/json" or
          String.ends_with?(media_type, "+json") ->
        parse_json_rpc_response(body)

      true ->
        {:error, {:unsupported_content_type, media_type}}
    end
  end

  # --- Session & Pagination Helpers ---

  defp ensure_session(url, opts) when is_binary(url), do: initialize(url, opts)

  defp ensure_session(%{url: url} = session, opts) when is_binary(url) do
    merged =
      session
      |> maybe_override_timeout(opts)
      |> maybe_merge_headers(opts)

    {:ok, merged}
  end

  defp ensure_session(_other, _opts), do: {:error, :invalid_mcp_session}

  defp maybe_override_timeout(session, opts) do
    case Keyword.get(opts, :timeout_ms) do
      ms when is_integer(ms) and ms > 0 -> Map.put(session, :timeout_ms, ms)
      _ -> session
    end
  end

  defp maybe_merge_headers(session, opts) do
    extra = normalize_extra_headers(opts)

    if extra == [] do
      session
    else
      existing = Map.get(session, :headers, [])
      Map.put(session, :headers, existing ++ extra)
    end
  end

  defp fetch_tools_pages(session, cursor, acc, seen_cursors \\ MapSet.new()) do
    params = if is_binary(cursor) and cursor != "", do: %{"cursor" => cursor}, else: %{}

    with {:ok, result, _resp_headers} <- rpc_request(session, "tools/list", params) do
      tools = Map.get(result, "tools")

      if is_list(tools) do
        combined = acc ++ tools

        case Map.get(result, "nextCursor") do
          next_cursor when is_binary(next_cursor) and next_cursor != "" ->
            if MapSet.member?(seen_cursors, next_cursor) do
              {:ok, combined}
            else
              fetch_tools_pages(
                session,
                next_cursor,
                combined,
                MapSet.put(seen_cursors, next_cursor)
              )
            end

          _ ->
            {:ok, combined}
        end
      else
        {:error, {:invalid_tools_response, result}}
      end
    end
  end

  # --- OpenAI Tool Bridge Helpers ---

  defp normalize_allowlist(nil), do: nil

  defp normalize_allowlist(items) when is_list(items) do
    MapSet.new(items, &to_string/1)
  end

  defp normalize_allowlist(%MapSet{} = set) do
    MapSet.new(set, &to_string/1)
  end

  defp filter_tools(tools, nil), do: tools

  defp filter_tools(tools, %MapSet{} = allowlist) do
    Enum.filter(tools, fn tool ->
      MapSet.member?(allowlist, Map.get(tool, "name"))
    end)
  end

  defp to_openai_tool(tool) when is_map(tool) do
    name = Map.get(tool, "name") || ""
    description = Map.get(tool, "description") || ""

    parameters =
      case Map.get(tool, "inputSchema") do
        schema when is_map(schema) -> schema
        _ -> %{"type" => "object", "properties" => %{}}
      end

    %{
      "type" => "function",
      "function" => %{
        "name" => name,
        "description" => description,
        "parameters" => parameters
      }
    }
  end

  defp execute_bridged_tool(session, allowed_names, tool_name, args_map, opts) do
    cond do
      not is_binary(tool_name) or not MapSet.member?(allowed_names, tool_name) ->
        {:error, {:disallowed_tool, tool_name}}

      not (is_map(args_map) or is_nil(args_map)) ->
        {:error, {:invalid_tool_arguments, args_map}}

      true ->
        case call_tool(session, tool_name, args_map || %{}, opts) do
          {:ok, result} ->
            if Map.get(result, "isError") == true do
              {:error, extract_error_reason(result)}
            else
              {:ok, extract_tool_output(result)}
            end

          {:error, _} = err ->
            err
        end
    end
  end

  defp extract_error_reason(result) when is_map(result) do
    case extract_text_content(Map.get(result, "content")) do
      {:ok, text} -> text
      :none -> result
    end
  end

  defp extract_tool_output(result) when is_map(result) do
    case extract_text_content(Map.get(result, "content")) do
      {:ok, text} ->
        text

      :none ->
        case Map.get(result, "structuredContent") do
          structured when is_map(structured) -> structured
          _ -> result
        end
    end
  end

  defp extract_text_content(items) when is_list(items) do
    if items != [] and Enum.all?(items, &(is_map(&1) and Map.get(&1, "type") == "text")) do
      text =
        items
        |> Enum.map(&Map.get(&1, "text", ""))
        |> Enum.join("\n")

      {:ok, text}
    else
      :none
    end
  end

  defp extract_text_content(_), do: :none

  # --- HTTP & JSON-RPC Transport ---

  defp rpc_request(session, method, params) do
    id = System.unique_integer([:positive, :monotonic])

    payload =
      JSON.encode!(%{
        "jsonrpc" => "2.0",
        "id" => id,
        "method" => method,
        "params" => params
      })

    with {:ok, status, resp_headers, body} <- post_json(session, payload) do
      if status in 200..299 do
        case parse_rpc_response(body, resp_headers) do
          {:ok, %{"error" => rpc_error}} ->
            {:error, {:rpc_error, rpc_error}}

          {:ok, %{"result" => result}} ->
            {:ok, result, resp_headers}

          {:ok, other} ->
            {:error, {:unexpected_rpc_response, other}}

          {:error, _} = err ->
            err
        end
      else
        {:error, {:http_error, status, String.slice(body, 0, 500)}}
      end
    end
  end

  defp send_notification(session, method, params) do
    body_map =
      if map_size(params) == 0 do
        %{"jsonrpc" => "2.0", "method" => method}
      else
        %{"jsonrpc" => "2.0", "method" => method, "params" => params}
      end

    payload = JSON.encode!(body_map)

    with {:ok, status, _resp_headers, body} <- post_json(session, payload) do
      if status in [200, 202, 204] do
        :ok
      else
        {:error, {:http_error, status, String.slice(body, 0, 500)}}
      end
    end
  end

  defp post_json(session, payload) do
    with :ok <- ensure_http_clients() do
      url = String.to_charlist(session.url)
      headers = build_request_headers(session)
      timeout_ms = Map.get(session, :timeout_ms, @default_timeout_ms)

      http_opts = [
        timeout: timeout_ms,
        connect_timeout: min(timeout_ms, 10_000)
      ]

      case :httpc.request(
             :post,
             {url, headers, ~c"application/json", payload},
             http_opts,
             body_format: :binary
           ) do
        {:ok, {{_ver, status, _reason}, resp_headers, body}} ->
          {:ok, status, resp_headers, body}

        {:error, reason} ->
          {:error, {:transport_error, reason}}
      end
    end
  end

  defp build_request_headers(session) do
    base = [{~c"accept", @accept_header}]

    with_session =
      case Map.get(session, :session_id) do
        sid when is_binary(sid) and sid != "" ->
          [{~c"mcp-session-id", String.to_charlist(sid)} | base]

        _ ->
          base
      end

    extra =
      session
      |> Map.get(:headers, [])
      |> Enum.map(fn {k, v} -> {String.to_charlist(k), String.to_charlist(v)} end)

    with_session ++ extra
  end

  defp normalize_extra_headers(opts) do
    raw = Keyword.get(opts, :headers, [])

    headers =
      Enum.flat_map(raw, fn
        {k, v} when (is_binary(k) or is_atom(k)) and is_binary(v) ->
          [{String.downcase(to_string(k)), v}]

        _ ->
          []
      end)

    case Keyword.get(opts, :bearer_token) || Keyword.get(opts, :api_key) do
      token when is_binary(token) and token != "" ->
        [{"authorization", "Bearer" <> " " <> token} | headers]

      _ ->
        headers
    end
  end

  # --- JSON & SSE Response Parsing ---

  defp parse_json_rpc_response(body) do
    case JSON.decode(body) do
      {:ok, decoded} when is_map(decoded) -> {:ok, decoded}
      {:ok, other} -> {:error, {:unexpected_json_payload, other}}
      {:error, reason} -> {:error, {:invalid_json, reason}}
    end
  end

  defp parse_sse_rpc_response(body) do
    events = split_sse_events(body)

    with {:ok, decoded_events} <- decode_sse_events(events) do
      case select_rpc_response(decoded_events) do
        nil -> {:error, :empty_sse_stream}
        response -> {:ok, response}
      end
    end
  end

  defp split_sse_events(body) do
    lines = String.split(body, ~r/\r?\n/)

    {events, current} =
      Enum.reduce(lines, {[], %{event: nil, data: []}}, fn line, {acc, cur} ->
        cond do
          line == "" ->
            {flush_sse_event(acc, cur), %{event: nil, data: []}}

          String.starts_with?(line, ":") ->
            {acc, cur}

          String.starts_with?(line, "data:") ->
            chunk = strip_sse_field_prefix(line, "data:")
            {acc, %{cur | data: cur.data ++ [chunk]}}

          String.starts_with?(line, "event:") ->
            ev = line |> strip_sse_field_prefix("event:") |> String.trim()
            {acc, %{cur | event: ev}}

          true ->
            {acc, cur}
        end
      end)

    flush_sse_event(events, current)
  end

  defp strip_sse_field_prefix(line, prefix) do
    rest = String.replace_prefix(line, prefix, "")

    case rest do
      " " <> value -> value
      value -> value
    end
  end

  defp flush_sse_event(acc, %{data: []}), do: acc

  defp flush_sse_event(acc, %{event: event, data: data_lines}) do
    data = Enum.join(data_lines, "\n") |> String.trim()

    if data == "" or data == "[DONE]" do
      acc
    else
      acc ++ [%{event: event || "message", data: data}]
    end
  end

  defp decode_sse_events(events) do
    Enum.reduce_while(events, {:ok, []}, fn %{data: data}, {:ok, acc} ->
      case JSON.decode(data) do
        {:ok, decoded} when is_map(decoded) ->
          {:cont, {:ok, acc ++ [decoded]}}

        {:ok, other} ->
          {:halt, {:error, {:unexpected_sse_payload, other}}}

        {:error, reason} ->
          {:halt, {:error, {:invalid_sse_json, reason}}}
      end
    end)
  end

  defp select_rpc_response([]), do: nil

  defp select_rpc_response(decoded_events) do
    rpc_responses =
      Enum.filter(decoded_events, fn msg ->
        Map.has_key?(msg, "result") or Map.has_key?(msg, "error")
      end)

    List.last(rpc_responses) || List.last(decoded_events)
  end

  defp normalize_media_type(nil), do: nil

  defp normalize_media_type(content_type) when is_binary(content_type) do
    content_type
    |> String.split(";", parts: 2)
    |> hd()
    |> String.trim()
    |> String.downcase()
    |> case do
      "" -> nil
      media_type -> media_type
    end
  end

  defp sse_like?(body) do
    trimmed = String.trim_leading(body)
    String.starts_with?(trimmed, "event:") or String.starts_with?(trimmed, "data:")
  end

  defp extract_header(headers, target_name) when is_list(headers) do
    target = String.downcase(target_name)

    Enum.find_value(headers, fn {k, v} ->
      if String.downcase(to_string(k)) == target do
        trimmed = String.trim(to_string(v))
        if trimmed == "", do: nil, else: trimmed
      end
    end)
  end

  defp extract_header(_, _), do: nil

  defp validate_url(url) do
    case URI.parse(url) do
      %URI{scheme: scheme, host: host} when scheme in ["http", "https"] and is_binary(host) ->
        if String.trim(host) != "", do: :ok, else: {:error, :invalid_mcp_url}

      _ ->
        {:error, :invalid_mcp_url}
    end
  end

  defp ensure_http_clients do
    with {:ok, _} <- Application.ensure_all_started(:inets),
         {:ok, _} <- Application.ensure_all_started(:ssl) do
      :ok
    end
  end
end
