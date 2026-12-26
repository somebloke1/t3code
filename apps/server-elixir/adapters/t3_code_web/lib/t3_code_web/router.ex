defmodule T3CodeWeb.Router do
  @moduledoc """
  Authenticated `Plug.Router` exposing both:
  - Option W1 HTTP/WebSocket JSON-RPC 2.0 endpoints (`/health`, `/api/v2/*`, `/ws`)
  - Upstream T3 Code `v0.1.17` HTTP + Effect RPC JSON compatibility endpoints
    (`/.well-known/t3/environment`, `/api/auth/*`, `/api/orchestration/*`,
    `/api/projects*`, and Effect RPC frames on `/ws`)
  """

  use Plug.Router

  alias T3Code.Contracts.Domain.ThreadProjection
  alias T3Code.Orchestration.Runtime
  alias T3CodeWeb.{Auth, ProjectRegistry, RpcHandler, RpcSocket, UpstreamCompat, WireProjection}

  plug(:match)
  plug(:dispatch)

  @impl true
  def call(conn, opts) do
    conn
    |> Plug.Conn.put_private(:t3_code_web_opts, opts)
    |> put_dev_cors_headers()
    |> super(opts)
  end

  options _ do
    conn
    |> Plug.Conn.send_resp(204, "")
    |> Plug.Conn.halt()
  end

  get "/health" do
    send_json(conn, 200, %{ok: true})
  end

  # ---------------------------------------------------------------------------
  # Upstream T3 Code v0.1.17 HTTP Compatibility Routes
  # ---------------------------------------------------------------------------

  get "/.well-known/t3/environment" do
    opts = conn.private[:t3_code_web_opts]
    send_json(conn, 200, UpstreamCompat.environment_descriptor(opts.server_meta))
  end

  get "/api/auth/session" do
    opts = conn.private[:t3_code_web_opts]

    case Auth.auth_status(conn, opts.auth_token) do
      {:authenticated, method, conn} ->
        send_json(
          conn,
          200,
          UpstreamCompat.auth_session_state({:authenticated, method}, opts.server_meta)
        )

      {:unauthenticated, conn} ->
        send_json(
          conn,
          200,
          UpstreamCompat.auth_session_state(:unauthenticated, opts.server_meta)
        )
    end
  end

  post "/api/auth/browser-session" do
    opts = conn.private[:t3_code_web_opts]

    case read_json_object(conn) do
      {:ok, %{"credential" => credential}, conn} ->
        if Auth.valid_token?(credential, opts.auth_token) do
          %{cookie: cookie_val, expires_at: expires_at} =
            Auth.mint_session_cookie(opts.auth_token)

          conn
          |> Plug.Conn.put_resp_cookie(Auth.session_cookie_name(), cookie_val,
            http_only: true,
            same_site: "Lax",
            path: "/"
          )
          |> send_json(200, %{
            authenticated: true,
            scopes: UpstreamCompat.standard_scopes(),
            permissions: UpstreamCompat.standard_scopes(),
            sessionMethod: "browser-session-cookie",
            expiresAt: expires_at
          })
        else
          send_json(conn, 401, %{reason: "invalid_credential"})
        end

      {:ok, _payload, conn} ->
        send_json(conn, 400, %{error: "invalid_request"})

      {:error, status, message, conn} ->
        send_json(conn, status, %{error: message})
    end
  end

  post "/api/auth/websocket-ticket" do
    with_auth(conn, fn conn, opts ->
      send_json(conn, 200, Auth.mint_ws_ticket(opts.auth_token, "any"))
    end)
  end

  post "/api/auth/websocket-ticket/:use" do
    with_auth(conn, fn conn, opts ->
      if use in ["rpc", "media"] do
        send_json(conn, 200, Auth.mint_ws_ticket(opts.auth_token, use))
      else
        send_json(conn, 400, %{error: "invalid_ticket_use"})
      end
    end)
  end

  get "/api/orchestration/shell" do
    with_orchestration_protocol_header(conn, fn conn ->
      with_auth(conn, fn conn, opts ->
        send_json(conn, 200, UpstreamCompat.shell_snapshot(opts.runtime, opts.project_registry))
      end)
    end)
  end

  get "/api/orchestration/threads/:thread_id/bounded" do
    with_orchestration_protocol_header(conn, fn conn ->
      with_auth(conn, fn conn, opts ->
        case UpstreamCompat.thread_bounded_snapshot(opts.runtime, thread_id) do
          {:ok, snapshot} -> send_json(conn, 200, snapshot)
          :not_found -> send_json(conn, 404, %{error: "thread_not_found"})
        end
      end)
    end)
  end

  get "/api/orchestration/threads/:thread_id" do
    with_orchestration_protocol_header(conn, fn conn ->
      with_auth(conn, fn conn, opts ->
        case UpstreamCompat.thread_detail_snapshot(opts.runtime, thread_id) do
          {:ok, snapshot} -> send_json(conn, 200, snapshot)
          :not_found -> send_json(conn, 404, %{error: "thread_not_found"})
        end
      end)
    end)
  end

  get "/api/projects" do
    with_auth(conn, fn conn, opts ->
      send_json(conn, 200, ProjectRegistry.snapshot(opts.project_registry, opts.runtime))
    end)
  end

  post "/api/projects/mutate" do
    with_auth(conn, fn conn, opts ->
      case read_json_object(conn) do
        {:ok, payload, conn} ->
          case ProjectRegistry.mutate(opts.project_registry, payload) do
            {:ok, project} -> send_json(conn, 200, project)
            {:error, reason} -> send_json(conn, 400, %{error: format_reason(reason)})
          end

        {:error, status, message, conn} ->
          send_json(conn, status, %{error: message})
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # Option W1 HTTP Routes (Preserved)
  # ---------------------------------------------------------------------------

  get "/api/v2/shell" do
    with_auth(conn, fn conn, opts ->
      send_json(conn, 200, WireProjection.shell_snapshot(opts.runtime))
    end)
  end

  get "/api/v2/threads/:thread_id" do
    with_auth(conn, fn conn, opts ->
      case Runtime.get_projection(opts.runtime, thread_id) do
        %ThreadProjection{} = proj ->
          send_json(conn, 200, WireProjection.thread_projection(proj))

        nil ->
          send_json(conn, 404, %{error: "thread_not_found"})
      end
    end)
  end

  post "/api/v2/rpc" do
    with_auth(conn, fn conn, opts ->
      case read_full_body(conn, "") do
        {:ok, body, conn} ->
          case JSON.decode(body) do
            {:ok, payload} when is_map(payload) ->
              ctx = %{
                runtime: opts.runtime,
                command_output_hub: opts.command_output_hub,
                project_registry: opts.project_registry,
                server_meta: opts.server_meta
              }

              {status, response} = RpcHandler.handle_http(ctx, payload)
              send_json(conn, status, response)

            {:ok, _other} ->
              send_json(conn, 400, %{
                id: nil,
                error: %{code: -32_600, message: "Invalid Request"}
              })

            {:error, _reason} ->
              send_json(conn, 400, %{
                id: nil,
                error: %{code: -32_700, message: "Parse error"}
              })
          end

        {:error, _reason} ->
          send_json(conn, 400, %{
            id: nil,
            error: %{code: -32_700, message: "Unable to read request body"}
          })
      end
    end)
  end

  # ---------------------------------------------------------------------------
  # Shared WebSocket Endpoint (JSON-RPC 2.0 + Effect RPC JSON)
  # ---------------------------------------------------------------------------

  get "/ws" do
    conn = Plug.Conn.fetch_query_params(conn)
    protocol_param = conn.query_params["orchestrationProtocol"]
    expected = Integer.to_string(UpstreamCompat.orchestration_protocol_version())

    if is_binary(protocol_param) and protocol_param != expected do
      send_json(conn, 426, protocol_incompatible_body())
    else
      with_auth(
        conn,
        [allow_ws_ticket: true, ws_ticket_use: "rpc"],
        fn conn, opts ->
          socket_opts = %{
            runtime: opts.runtime,
            command_output_hub: opts.command_output_hub,
            project_registry: opts.project_registry,
            server_meta: opts.server_meta,
            coalesce_ms: opts.coalesce_ms
          }

          try do
            WebSockAdapter.upgrade(conn, RpcSocket, socket_opts, [])
          rescue
            WebSockAdapter.UpgradeError ->
              send_json(conn, 400, %{error: "websocket_upgrade_required"})
          end
        end
      )
    end
  end

  match _ do
    with_auth(conn, fn conn, _opts ->
      send_json(conn, 404, %{error: "not_found"})
    end)
  end

  # --- Helpers ---

  defp with_auth(conn, auth_opts \\ [], handler) do
    opts = conn.private[:t3_code_web_opts]

    case Auth.authorize(conn, opts.auth_token, auth_opts) do
      {:ok, authed_conn} -> handler.(authed_conn, opts)
      {:error, halted_conn} -> halted_conn
    end
  end

  defp with_orchestration_protocol_header(conn, handler) do
    expected = Integer.to_string(UpstreamCompat.orchestration_protocol_version())

    case Plug.Conn.get_req_header(conn, "x-t3-orchestration-protocol") do
      [] ->
        handler.(conn)

      [^expected] ->
        handler.(conn)

      _other ->
        send_json(conn, 426, protocol_incompatible_body())
    end
  end

  defp protocol_incompatible_body do
    ver = UpstreamCompat.orchestration_protocol_version()

    %{
      code: "orchestration_protocol_incompatible",
      message: "Update this client to one that supports orchestration protocol #{ver}.",
      orchestrationProtocolVersion: ver
    }
  end

  defp put_dev_cors_headers(conn) do
    case Plug.Conn.get_req_header(conn, "origin") do
      [origin | _] ->
        if loopback_origin?(origin) do
          conn
          |> Plug.Conn.put_resp_header("access-control-allow-origin", origin)
          |> Plug.Conn.put_resp_header("access-control-allow-credentials", "true")
          |> Plug.Conn.put_resp_header(
            "access-control-allow-headers",
            "authorization, content-type, x-t3-token, x-t3-orchestration-protocol, dpop"
          )
          |> Plug.Conn.put_resp_header(
            "access-control-allow-methods",
            "GET, POST, PUT, PATCH, DELETE, OPTIONS"
          )
          |> Plug.Conn.put_resp_header("vary", "Origin")
        else
          conn
        end

      _ ->
        conn
    end
  end

  defp loopback_origin?(origin) when is_binary(origin) do
    case URI.parse(origin) do
      %URI{scheme: scheme, host: host}
      when scheme in ["http", "https"] and host in ["localhost", "127.0.0.1", "[::1]", "::1"] ->
        true

      _ ->
        false
    end
  end

  defp loopback_origin?(_), do: false

  defp read_json_object(conn) do
    case read_full_body(conn, "") do
      {:ok, body, conn} ->
        case JSON.decode(body) do
          {:ok, payload} when is_map(payload) -> {:ok, payload, conn}
          {:ok, _other} -> {:error, 400, "invalid_request", conn}
          {:error, _reason} -> {:error, 400, "invalid_json", conn}
        end

      {:error, _reason} ->
        {:error, 400, "unreadable_body", conn}
    end
  end

  defp send_json(conn, status, data) do
    conn
    |> Plug.Conn.put_resp_content_type("application/json")
    |> Plug.Conn.send_resp(status, JSON.encode!(data))
  end

  defp read_full_body(conn, acc) do
    case Plug.Conn.read_body(conn) do
      {:ok, chunk, conn} -> {:ok, acc <> chunk, conn}
      {:more, chunk, conn} -> read_full_body(conn, acc <> chunk)
      {:error, reason} -> {:error, reason}
    end
  end

  defp format_reason(reason) when is_binary(reason), do: reason
  defp format_reason(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp format_reason(reason), do: inspect(reason)
end
