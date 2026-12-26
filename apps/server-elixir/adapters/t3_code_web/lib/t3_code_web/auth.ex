defmodule T3CodeWeb.Auth do
  @moduledoc """
  Constant-time authentication supporting Option W1 bearer/header/query tokens
  plus upstream v0.1.17 stateless HMAC-SHA256 browser session cookies and
  short-lived WebSocket tickets.
  """

  @behaviour Plug

  import Plug.Conn

  @session_cookie_name "t3_session"
  @default_session_ttl_seconds 86_400
  @default_ws_ticket_ttl_seconds 120
  @unauthorized_body JSON.encode!(%{error: "unauthorized"})

  @spec session_cookie_name() :: String.t()
  def session_cookie_name, do: @session_cookie_name

  @impl true
  def init(opts), do: opts

  @impl true
  def call(conn, opts) do
    expected = Keyword.fetch!(opts, :auth_token)

    case authorize(conn, expected, opts) do
      {:ok, conn} -> conn
      {:error, conn} -> conn
    end
  end

  @doc """
  Validates the request credentials against `expected_token` before any handler
  or WebSocket upgrade runs. Returns `{:ok, conn}` or `{:error, halted_401_conn}`.
  """
  @spec authorize(Plug.Conn.t(), String.t(), keyword()) ::
          {:ok, Plug.Conn.t()} | {:error, Plug.Conn.t()}
  def authorize(conn, expected_token, opts \\ []) when is_binary(expected_token) do
    case auth_status(conn, expected_token, opts) do
      {:authenticated, _method, authed_conn} ->
        {:ok, authed_conn}

      {:unauthenticated, unauth_conn} ->
        halted =
          unauth_conn
          |> put_resp_content_type("application/json")
          |> send_resp(401, @unauthorized_body)
          |> halt()

        {:error, halted}
    end
  end

  @doc """
  Determines authentication status without halting the connection.
  """
  @spec auth_status(Plug.Conn.t(), String.t(), keyword()) ::
          {:authenticated, String.t(), Plug.Conn.t()} | {:unauthenticated, Plug.Conn.t()}
  def auth_status(conn, expected_token, opts \\ []) when is_binary(expected_token) do
    {conn, direct_token} = extract_token(conn)

    cond do
      valid_token?(direct_token, expected_token) ->
        {:authenticated, "bearer-access-token", conn}

      Keyword.get(opts, :allow_ws_ticket, false) == true and
          valid_ws_ticket_param?(conn, expected_token, Keyword.get(opts, :ws_ticket_use, "rpc")) ->
        {:authenticated, "bearer-access-token", conn}

      true ->
        conn = fetch_cookies(conn)
        cookie_val = conn.cookies[@session_cookie_name]

        if verify_session_cookie(cookie_val, expected_token) do
          {:authenticated, "browser-session-cookie", conn}
        else
          {:unauthenticated, conn}
        end
    end
  end

  @doc """
  Constant-time token comparison using SHA-256 digests so token length cannot
  leak via comparison timing.
  """
  @spec valid_token?(term(), term()) :: boolean()
  def valid_token?(candidate, expected)
      when is_binary(candidate) and byte_size(candidate) > 0 and
             is_binary(expected) and byte_size(expected) > 0 do
    candidate_hash = :crypto.hash(:sha256, candidate)
    expected_hash = :crypto.hash(:sha256, expected)
    Plug.Crypto.secure_compare(candidate_hash, expected_hash)
  end

  def valid_token?(_candidate, _expected), do: false

  @doc """
  Mints a stateless HMAC-SHA256 browser session cookie value.
  """
  @spec mint_session_cookie(String.t(), pos_integer()) :: %{
          cookie: String.t(),
          expires_at: String.t()
        }
  def mint_session_cookie(auth_token, ttl_seconds \\ @default_session_ttl_seconds)
      when is_binary(auth_token) and byte_size(auth_token) > 0 do
    exp = System.system_time(:second) + ttl_seconds
    nonce = :crypto.strong_rand_bytes(16) |> Base.url_encode64(padding: false)
    payload = "v1.#{exp}.#{nonce}"
    sig = sign_payload(auth_token, "session", payload)

    %{
      cookie: "#{payload}.#{sig}",
      expires_at: DateTime.from_unix!(exp) |> DateTime.to_iso8601()
    }
  end

  @doc """
  Verifies a stateless HMAC-SHA256 browser session cookie value.
  """
  @spec verify_session_cookie(term(), term()) :: boolean()
  def verify_session_cookie(cookie_value, auth_token)
      when is_binary(cookie_value) and is_binary(auth_token) and byte_size(auth_token) > 0 do
    case String.split(cookie_value, ".", parts: 4) do
      ["v1", exp_str, nonce, sig] when nonce != "" and sig != "" ->
        payload = "v1.#{exp_str}.#{nonce}"
        expected_sig = sign_payload(auth_token, "session", payload)

        with {exp, ""} <- Integer.parse(exp_str),
             true <- exp > System.system_time(:second) do
          Plug.Crypto.secure_compare(sig, expected_sig)
        else
          _ -> false
        end

      _ ->
        false
    end
  end

  def verify_session_cookie(_cookie_value, _auth_token), do: false

  @doc """
  Mints a stateless HMAC-SHA256 short-lived WebSocket ticket.
  """
  @spec mint_ws_ticket(String.t(), String.t(), pos_integer()) :: %{
          ticket: String.t(),
          expiresAt: String.t()
        }
  def mint_ws_ticket(
        auth_token,
        use \\ "rpc",
        ttl_seconds \\ @default_ws_ticket_ttl_seconds
      )
      when is_binary(auth_token) and byte_size(auth_token) > 0 and is_binary(use) do
    exp = System.system_time(:second) + ttl_seconds
    nonce = :crypto.strong_rand_bytes(16) |> Base.url_encode64(padding: false)
    payload = "wt1.#{use}.#{exp}.#{nonce}"
    sig = sign_payload(auth_token, "ws-ticket", payload)

    %{
      ticket: "#{payload}.#{sig}",
      expiresAt: DateTime.from_unix!(exp) |> DateTime.to_iso8601()
    }
  end

  @doc """
  Verifies a stateless HMAC-SHA256 short-lived WebSocket ticket.
  Tickets minted with `use: "any"` are accepted for any expected use.
  """
  @spec verify_ws_ticket(term(), term(), String.t()) :: boolean()
  def verify_ws_ticket(ticket, auth_token, expected_use \\ "rpc")

  def verify_ws_ticket(ticket, auth_token, expected_use)
      when is_binary(ticket) and is_binary(auth_token) and byte_size(auth_token) > 0 and
             is_binary(expected_use) do
    case String.split(ticket, ".", parts: 5) do
      ["wt1", ticket_use, exp_str, nonce, sig] when nonce != "" and sig != "" ->
        payload = "wt1.#{ticket_use}.#{exp_str}.#{nonce}"
        expected_sig = sign_payload(auth_token, "ws-ticket", payload)

        with true <- ticket_use == expected_use or ticket_use == "any",
             {exp, ""} <- Integer.parse(exp_str),
             true <- exp > System.system_time(:second) do
          Plug.Crypto.secure_compare(sig, expected_sig)
        else
          _ -> false
        end

      _ ->
        false
    end
  end

  def verify_ws_ticket(_ticket, _auth_token, _expected_use), do: false

  @doc """
  Extracts an auth token from `Authorization: Bearer <token>`, `x-t3-token`,
  or `?token=<token>` query parameter.
  """
  @spec extract_token(Plug.Conn.t()) :: {Plug.Conn.t(), String.t() | nil}
  def extract_token(conn) do
    case bearer_token(conn) || header_token(conn) do
      token when is_binary(token) and byte_size(token) > 0 ->
        {conn, token}

      _ ->
        conn = fetch_query_params(conn)
        {conn, non_empty(conn.query_params["token"])}
    end
  end

  defp valid_ws_ticket_param?(conn, expected_token, expected_use) do
    conn = fetch_query_params(conn)
    verify_ws_ticket(conn.query_params["wsTicket"], expected_token, expected_use)
  end

  defp sign_payload(auth_token, domain, payload) do
    key = :crypto.hash(:sha256, "#{domain}:#{auth_token}")
    :crypto.mac(:hmac, :sha256, key, payload) |> Base.url_encode64(padding: false)
  end

  defp bearer_token(conn) do
    conn
    |> get_req_header("authorization")
    |> Enum.find_value(fn header ->
      case String.split(String.trim(header), ~r/\s+/, parts: 2) do
        [scheme, token] ->
          if String.downcase(scheme) == "bearer", do: non_empty(token), else: nil

        _ ->
          nil
      end
    end)
  end

  defp header_token(conn) do
    conn
    |> get_req_header("x-t3-token")
    |> Enum.find_value(&non_empty/1)
  end

  defp non_empty(value) when is_binary(value) do
    trimmed = String.trim(value)
    if byte_size(trimmed) > 0, do: trimmed, else: nil
  end

  defp non_empty(_), do: nil
end
