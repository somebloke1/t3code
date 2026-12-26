defmodule Mix.Tasks.T3Code.Server do
  @shortdoc "Starts the Elixir/OTP T3 Code harness backend with SQLite persistence and HTTP/WS server"

  @moduledoc """
  Starts the runnable Elixir/OTP harness server (`T3CodeServer`) with:
  - WAL SQLite persistence (`--db` or `T3_DB_PATH`)
  - Automatic `Runtime.recover/2` before binding HTTP/WebSocket
  - Option W1 (`/api/v2/*`, JSON-RPC 2.0) and upstream `v0.1.17` HTTP + Effect RPC JSON routes

  ## Options

    * `--host` — bind address (default `127.0.0.1` or `T3_HOST`)
    * `--port` — TCP port (default `3773` or `T3_PORT`)
    * `--db` — SQLite path (default `.t3_server/t3code.sqlite3` or `T3_DB_PATH`)
    * `--cwd` — workspace directory (default current directory or `T3_CWD`)
    * `--label` — environment display label (default `"Elixir Harness"` or `T3_LABEL`)
    * `--auth-token` — auth token (default `T3_AUTH_TOKEN` or ephemeral random token)
  """

  use Mix.Task

  @switches [
    host: :string,
    port: :integer,
    db: :string,
    cwd: :string,
    label: :string,
    auth_token: :string
  ]

  @impl true
  def run(args) do
    Mix.Task.run("app.start")

    {parsed, _rest, invalid} = OptionParser.parse(args, strict: @switches)

    if invalid != [] do
      Mix.raise("Invalid options: #{inspect(invalid)}")
    end

    opts =
      []
      |> maybe_put(:host, parsed[:host])
      |> maybe_put(:port, parsed[:port])
      |> maybe_put(:db_path, parsed[:db])
      |> maybe_put(:cwd, parsed[:cwd])
      |> maybe_put(:label, parsed[:label])
      |> maybe_put(:auth_token, parsed[:auth_token])

    case T3CodeServer.start_link(opts) do
      {:ok, server} ->
        info = T3CodeServer.info(server, include_token?: true)

        Mix.shell().info("""
        T3 Code Elixir Harness listening
          HTTP URL:     #{info.base_url}
          WS URL:       #{info.ws_url}
          SQLite DB:    #{info.db_path}
          Workspace:    #{info.cwd}
          Providers:    #{format_providers(info.providers)}
          Recovered:    #{length(info.recovery.recovered_thread_ids)} thread(s), #{length(info.recovery.enqueued_continue_thread_ids)} queued continuation(s)
          Auth token:   #{token_banner(info)}
        """)

        Process.sleep(:infinity)

      {:error, reason} ->
        Mix.raise("Failed to start T3CodeServer: #{inspect(reason)}")
    end
  end

  defp format_providers([]), do: "none discovered"
  defp format_providers(list), do: Enum.join(list, ", ")

  defp token_banner(%{ephemeral_token?: true, auth_token: token}),
    do: "#{token} (ephemeral; pass T3_AUTH_TOKEN to persist)"

  defp token_banner(%{ephemeral_token?: false}),
    do: "[configured via T3_AUTH_TOKEN or --auth-token]"

  defp maybe_put(kw, _key, nil), do: kw
  defp maybe_put(kw, key, val), do: Keyword.put(kw, key, val)
end
