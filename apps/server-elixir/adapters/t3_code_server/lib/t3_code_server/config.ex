defmodule T3CodeServer.Config do
  @moduledoc """
  Resolves runnable server configuration and available provider adapters from
  explicit keyword options and environment variables (never hardcoding or
  logging secrets).
  """

  alias T3Code.Provider.{
    ClaudeAdapter,
    CodexAdapter,
    LiteLLMConfig,
    OpenAiCompatibleAdapter,
    OpenCodeAdapter,
    PiAdapter
  }

  @default_host "127.0.0.1"
  @default_port 3773
  @default_label "Elixir Harness"
  @default_environment_id "env_elixir_local"

  @type t :: %{
          host: String.t(),
          ip: :inet.ip_address(),
          port: non_neg_integer(),
          db_path: String.t(),
          auth_token: String.t(),
          ephemeral_token?: boolean(),
          cwd: String.t(),
          label: String.t(),
          environment_id: String.t(),
          capture_checkpoints: boolean(),
          adapters: list()
        }

  @spec resolve(keyword()) :: {:ok, t()} | {:error, term()}
  def resolve(opts \\ []) when is_list(opts) do
    host = non_empty(Keyword.get(opts, :host)) || env("T3_HOST") || @default_host
    port = resolve_port(Keyword.get(opts, :port), env("T3_PORT"))
    db_path = non_empty(Keyword.get(opts, :db_path)) || env("T3_DB_PATH") || default_db_path()
    cwd = non_empty(Keyword.get(opts, :cwd)) || env("T3_CWD") || File.cwd!()
    label = non_empty(Keyword.get(opts, :label)) || env("T3_LABEL") || @default_label

    environment_id =
      non_empty(Keyword.get(opts, :environment_id)) ||
        env("T3_ENVIRONMENT_ID") ||
        @default_environment_id

    capture_checkpoints =
      resolve_bool(
        Keyword.get(opts, :capture_checkpoints),
        env("T3_CAPTURE_CHECKPOINTS"),
        true
      )

    {auth_token, ephemeral_token?} =
      case non_empty(Keyword.get(opts, :auth_token)) || env("T3_AUTH_TOKEN") do
        nil -> {:crypto.strong_rand_bytes(32) |> Base.url_encode64(padding: false), true}
        token -> {token, false}
      end

    with {:ok, ip} <- parse_ip(host),
         {:ok, valid_port} <- port do
      adapters = resolve_adapters(opts)

      {:ok,
       %{
         host: host,
         ip: ip,
         port: valid_port,
         db_path: db_path,
         auth_token: auth_token,
         ephemeral_token?: ephemeral_token?,
         cwd: cwd,
         label: label,
         environment_id: environment_id,
         capture_checkpoints: capture_checkpoints,
         adapters: adapters
       }}
    end
  end

  @doc """
  Resolves configured provider adapters. Uses `:adapters` verbatim when passed;
  otherwise discovers installed local CLIs and optional LiteLLM/Qwen env config.
  """
  @spec resolve_adapters(keyword()) :: list()
  def resolve_adapters(opts \\ []) do
    case Keyword.fetch(opts, :adapters) do
      {:ok, explicit} when is_list(explicit) ->
        explicit

      _ ->
        []
        |> maybe_add_cli(CodexAdapter, "codex", "codex-local", :codex)
        |> maybe_add_cli(ClaudeAdapter, "claude", "claude-local", :claude)
        |> maybe_add_cli(PiAdapter, "pi", "pi-local", :pi)
        |> maybe_add_opencode()
        |> maybe_add_openai_compatible()
        |> Enum.reverse()
    end
  end

  defp maybe_add_cli(acc, module, executable, instance_id, driver) do
    case System.find_executable(executable) do
      nil ->
        acc

      bin ->
        [{module, %{instance_id: instance_id, driver: driver, command: bin}} | acc]
    end
  end

  defp maybe_add_opencode(acc) do
    home_bin = Path.expand("~/.opencode/bin/opencode")

    bin =
      env("OPENCODE_BIN") ||
        System.find_executable("opencode") ||
        if(File.exists?(home_bin), do: home_bin, else: nil)

    if bin do
      [{OpenCodeAdapter, %{instance_id: "opencode-local", driver: :opencode, command: bin}} | acc]
    else
      acc
    end
  end

  defp maybe_add_openai_compatible(acc) do
    if env("LITELLM_BASE_URL") || env("QWEN_BASE_URL") do
      case LiteLLMConfig.resolve() do
        {:ok, cfg} -> [{OpenAiCompatibleAdapter, cfg} | acc]
        {:error, _} -> acc
      end
    else
      acc
    end
  end

  defp default_db_path do
    Path.expand(".t3_server/t3code.sqlite3")
  end

  defp parse_ip("localhost"), do: {:ok, {127, 0, 0, 1}}

  defp parse_ip(host) when is_binary(host) do
    case :inet.parse_address(String.to_charlist(host)) do
      {:ok, ip} -> {:ok, ip}
      {:error, _} -> {:error, {:invalid_host, host}}
    end
  end

  defp resolve_port(port, _env_val) when is_integer(port) and port >= 0 and port <= 65_535,
    do: {:ok, port}

  defp resolve_port(nil, nil), do: {:ok, @default_port}

  defp resolve_port(nil, env_val) do
    case Integer.parse(env_val) do
      {n, ""} when n >= 0 and n <= 65_535 -> {:ok, n}
      _ -> {:error, {:invalid_port, env_val}}
    end
  end

  defp resolve_port(other, _env_val), do: {:error, {:invalid_port, other}}

  defp resolve_bool(val, _env_val, _default) when is_boolean(val), do: val
  defp resolve_bool(nil, nil, default), do: default

  defp resolve_bool(nil, env_val, default) do
    case String.downcase(env_val) do
      v when v in ["1", "true", "yes"] -> true
      v when v in ["0", "false", "no"] -> false
      _ -> default
    end
  end

  defp env(key) do
    non_empty(System.get_env(key))
  end

  defp non_empty(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_empty(_), do: nil
end
