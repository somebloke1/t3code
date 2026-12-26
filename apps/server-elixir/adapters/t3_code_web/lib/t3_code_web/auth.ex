defmodule T3CodeWeb.Auth do
  @moduledoc """
  Constant-time bearer/header/query token authentication for HTTP and WebSocket
  upgrade requests.
  """

  @behaviour Plug

  import Plug.Conn

  @unauthorized_body JSON.encode!(%{error: "unauthorized"})

  @impl true
  def init(opts), do: opts

  @impl true
  def call(conn, opts) do
    expected = Keyword.fetch!(opts, :auth_token)

    case authorize(conn, expected) do
      {:ok, conn} -> conn
      {:error, conn} -> conn
    end
  end

  @doc """
  Validates the request token against `expected_token` before any handler or
  WebSocket upgrade runs. Returns `{:ok, conn}` or `{:error, halted_401_conn}`.
  """
  @spec authorize(Plug.Conn.t(), String.t()) :: {:ok, Plug.Conn.t()} | {:error, Plug.Conn.t()}
  def authorize(conn, expected_token) when is_binary(expected_token) do
    {conn, candidate} = extract_token(conn)

    if valid_token?(candidate, expected_token) do
      {:ok, conn}
    else
      halted =
        conn
        |> put_resp_content_type("application/json")
        |> send_resp(401, @unauthorized_body)
        |> halt()

      {:error, halted}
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
