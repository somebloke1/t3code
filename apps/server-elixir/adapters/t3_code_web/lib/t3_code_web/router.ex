defmodule T3CodeWeb.Router do
  @moduledoc """
  Authenticated `Plug.Router` exposing Option W1 HTTP and WebSocket RPC
  endpoints over `Bandit`.
  """

  use Plug.Router

  alias T3Code.Contracts.Domain.ThreadProjection
  alias T3Code.Orchestration.Runtime
  alias T3CodeWeb.{Auth, RpcHandler, RpcSocket, WireProjection}

  plug(:match)
  plug(:dispatch)

  @impl true
  def call(conn, opts) do
    conn
    |> Plug.Conn.put_private(:t3_code_web_opts, opts)
    |> super(opts)
  end

  get "/health" do
    send_json(conn, 200, %{ok: true})
  end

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
              ctx = %{runtime: opts.runtime, command_output_hub: opts.command_output_hub}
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

  get "/ws" do
    with_auth(conn, fn conn, opts ->
      socket_opts = %{
        runtime: opts.runtime,
        command_output_hub: opts.command_output_hub,
        coalesce_ms: opts.coalesce_ms
      }

      try do
        WebSockAdapter.upgrade(conn, RpcSocket, socket_opts, [])
      rescue
        WebSockAdapter.UpgradeError ->
          send_json(conn, 400, %{error: "websocket_upgrade_required"})
      end
    end)
  end

  match _ do
    with_auth(conn, fn conn, _opts ->
      send_json(conn, 404, %{error: "not_found"})
    end)
  end

  defp with_auth(conn, handler) do
    opts = conn.private[:t3_code_web_opts]

    case Auth.authorize(conn, opts.auth_token) do
      {:ok, authed_conn} -> handler.(authed_conn, opts)
      {:error, halted_conn} -> halted_conn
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
end
