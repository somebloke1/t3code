defmodule T3Code.Provider.LiteLLMConfig do
  @moduledoc """
  Configuration resolver and readiness verifier for LiteLLM OpenAI-compatible
  endpoints (e.g. `glm-5.3-flash` via LiteLLM proxy).

  Never hardcodes or logs API keys. Resolves connection settings from explicit
  options first, then `LITELLM_*` environment variables, then `QWEN_*` fallback
  environment variables.
  """

  @default_instance_id "litellm-glm-5.3-flash"
  @default_max_tokens 512
  @default_request_timeout_ms 60_000
  @redacted "[REDACTED]"

  @type config_map :: %{
          required(:instance_id) => String.t(),
          required(:base_url) => String.t(),
          required(:default_model) => String.t(),
          required(:max_tokens) => pos_integer(),
          required(:stream) => boolean(),
          optional(:api_key) => String.t() | nil,
          optional(:driver) => atom(),
          optional(:tools) => [map()],
          optional(:tool_choice) => term(),
          optional(:tool_executor) => (String.t(), map() -> {:ok, term()} | {:error, term()}),
          optional(:max_tool_rounds) => pos_integer(),
          optional(:request_timeout_ms) => pos_integer(),
          optional(:system_prompt) => String.t(),
          optional(:temperature) => number()
        }

  @doc """
  Returns the default `max_tokens` floor enforced for reasoning-capable models.
  """
  @spec default_max_tokens() :: pos_integer()
  def default_max_tokens, do: @default_max_tokens

  @doc """
  Resolves LiteLLM adapter configuration from a keyword list or map.

  Resolution order:
  - `:base_url` -> `LITELLM_BASE_URL` -> `QWEN_BASE_URL`
  - `:default_model` / `:model` -> `LITELLM_MODEL` -> `QWEN_MODEL`
  - `:api_key` -> `LITELLM_API_KEY` -> `QWEN_API_KEY`

  Enforces `max_tokens >= min_max_tokens` (default `512`) so reasoning tokens do
  not starve final text or tool calls, unless `:min_max_tokens` is explicitly
  lowered by the caller.
  """
  @spec resolve(keyword() | map()) :: {:ok, config_map()} | {:error, term()}
  def resolve(opts \\ []) when is_list(opts) or is_map(opts) do
    opts_map = to_opt_map(opts)

    base_url =
      first_non_empty([
        Map.get(opts_map, :base_url),
        System.get_env("LITELLM_BASE_URL"),
        System.get_env("QWEN_BASE_URL")
      ])

    model =
      first_non_empty([
        Map.get(opts_map, :default_model),
        Map.get(opts_map, :model),
        System.get_env("LITELLM_MODEL"),
        System.get_env("QWEN_MODEL")
      ])

    api_key =
      first_non_empty([
        Map.get(opts_map, :api_key),
        System.get_env("LITELLM_API_KEY"),
        System.get_env("QWEN_API_KEY")
      ])

    with {:ok, normalized_url} <- validate_base_url(base_url),
         {:ok, valid_model} <- validate_model(model),
         {:ok, min_floor} <- resolve_min_max_tokens(opts_map),
         {:ok, max_tokens} <- resolve_max_tokens(opts_map, min_floor) do
      config =
        %{
          instance_id: first_non_empty([Map.get(opts_map, :instance_id)]) || @default_instance_id,
          driver: Map.get(opts_map, :driver, :openai_compatible),
          base_url: normalized_url,
          default_model: valid_model,
          api_key: api_key,
          stream: resolve_stream(opts_map),
          max_tokens: max_tokens
        }
        |> maybe_put(:tools, Map.get(opts_map, :tools))
        |> maybe_put(:tool_choice, Map.get(opts_map, :tool_choice))
        |> maybe_put(:tool_executor, Map.get(opts_map, :tool_executor))
        |> maybe_put(:max_tool_rounds, Map.get(opts_map, :max_tool_rounds))
        |> maybe_put(:request_timeout_ms, Map.get(opts_map, :request_timeout_ms))
        |> maybe_put(:system_prompt, non_empty(Map.get(opts_map, :system_prompt)))
        |> maybe_put(:temperature, Map.get(opts_map, :temperature))

      {:ok, config}
    end
  end

  @doc """
  Redacts `:api_key` (and string `"api_key"`) values in maps or keyword lists so
  secrets are never exposed in logs, inspect output, or error terms.
  """
  @spec redact(term()) :: term()
  def redact(data) when is_map(data) do
    Map.new(data, fn
      {k, v} when k in [:api_key, "api_key", :credential, "authorization"] ->
        {k, redact_value(v)}

      {k, v} when is_map(v) or is_list(v) ->
        {k, redact(v)}

      pair ->
        pair
    end)
  end

  def redact(data) when is_list(data) do
    if Keyword.keyword?(data) do
      Enum.map(data, fn
        {k, v} when k in [:api_key, :credential] -> {k, redact_value(v)}
        {k, v} when is_map(v) or is_list(v) -> {k, redact(v)}
        pair -> pair
      end)
    else
      Enum.map(data, &redact/1)
    end
  end

  def redact(other), do: other

  @doc """
  Performs a read-only `GET <base_url>/models` check and verifies HTTP 200 and
  that the configured `default_model` appears in `data[].id`.
  """
  @spec verify_readiness(keyword() | map()) ::
          {:ok,
           %{
             base_url: String.t(),
             model: String.t(),
             available_models_count: non_neg_integer()
           }}
          | {:error, term()}
  def verify_readiness(config_or_opts \\ []) do
    with {:ok, cfg} <- resolve(config_or_opts),
         :ok <- ensure_http_clients() do
      url = String.to_charlist(cfg.base_url <> "/models")
      timeout_ms = Map.get(cfg, :request_timeout_ms, @default_request_timeout_ms)
      headers = auth_headers(cfg.api_key)

      http_opts = [
        timeout: timeout_ms,
        connect_timeout: min(timeout_ms, 10_000)
      ]

      case :httpc.request(:get, {url, headers}, http_opts, body_format: :binary) do
        {:ok, {{_ver, 200, _reason}, _resp_headers, body}} ->
          verify_models_payload(body, cfg.base_url, cfg.default_model)

        {:ok, {{_ver, status, _reason}, _resp_headers, body}} ->
          {:error, {:http_error, status, safe_error_summary(body)}}

        {:error, reason} ->
          {:error, {:transport_error, reason}}
      end
    end
  end

  defp verify_models_payload(body, base_url, expected_model) do
    case JSON.decode(body) do
      {:ok, %{"data" => models}} when is_list(models) ->
        model_ids =
          models
          |> Enum.map(&Map.get(&1, "id"))
          |> Enum.filter(&is_binary/1)

        if expected_model in model_ids do
          {:ok,
           %{
             base_url: base_url,
             model: expected_model,
             available_models_count: length(models)
           }}
        else
          {:error, {:model_not_available, expected_model, model_ids}}
        end

      {:ok, %{"error" => err}} ->
        {:error, {:provider_error, safe_error_summary(err)}}

      {:ok, _other} ->
        {:error, :invalid_models_response}

      {:error, _reason} ->
        {:error, :invalid_json_response}
    end
  end

  defp to_opt_map(opts) when is_list(opts) do
    Enum.reduce(opts, %{}, fn
      {k, v}, acc when is_atom(k) ->
        Map.put(acc, k, v)

      {k, v}, acc when is_binary(k) ->
        case to_known_key(k) do
          nil -> acc
          atom_key -> Map.put_new(acc, atom_key, v)
        end

      _, acc ->
        acc
    end)
  end

  defp to_opt_map(opts) when is_map(opts) do
    Enum.reduce(opts, %{}, fn
      {k, v}, acc when is_atom(k) ->
        Map.put(acc, k, v)

      {k, v}, acc when is_binary(k) ->
        case to_known_key(k) do
          nil -> acc
          atom_key -> Map.put_new(acc, atom_key, v)
        end

      _, acc ->
        acc
    end)
  end

  defp to_known_key("base_url"), do: :base_url
  defp to_known_key("default_model"), do: :default_model
  defp to_known_key("model"), do: :model
  defp to_known_key("api_key"), do: :api_key
  defp to_known_key("max_tokens"), do: :max_tokens
  defp to_known_key("min_max_tokens"), do: :min_max_tokens
  defp to_known_key("stream"), do: :stream
  defp to_known_key("tools"), do: :tools
  defp to_known_key("tool_choice"), do: :tool_choice
  defp to_known_key("tool_executor"), do: :tool_executor
  defp to_known_key("max_tool_rounds"), do: :max_tool_rounds
  defp to_known_key("request_timeout_ms"), do: :request_timeout_ms
  defp to_known_key("system_prompt"), do: :system_prompt
  defp to_known_key("temperature"), do: :temperature
  defp to_known_key("instance_id"), do: :instance_id
  defp to_known_key("driver"), do: :driver
  defp to_known_key(_), do: nil

  defp validate_base_url(nil), do: {:error, :missing_base_url}

  defp validate_base_url(url) when is_binary(url) do
    trimmed = String.trim_trailing(url, "/")

    case URI.parse(trimmed) do
      %URI{scheme: scheme, host: host} when scheme in ["http", "https"] and is_binary(host) ->
        if String.trim(host) != "", do: {:ok, trimmed}, else: {:error, :invalid_base_url}

      _ ->
        {:error, :invalid_base_url}
    end
  end

  defp validate_model(nil), do: {:error, :missing_model}
  defp validate_model(model) when is_binary(model), do: {:ok, model}

  defp resolve_min_max_tokens(opts_map) do
    case Map.fetch(opts_map, :min_max_tokens) do
      :error -> {:ok, @default_max_tokens}
      {:ok, nil} -> {:ok, @default_max_tokens}
      {:ok, n} when is_integer(n) and n > 0 -> {:ok, n}
      {:ok, _invalid} -> {:error, :invalid_min_max_tokens}
    end
  end

  defp resolve_max_tokens(opts_map, min_floor) do
    case Map.fetch(opts_map, :max_tokens) do
      :error -> {:ok, max(@default_max_tokens, min_floor)}
      {:ok, nil} -> {:ok, max(@default_max_tokens, min_floor)}
      {:ok, n} when is_integer(n) and n > 0 -> {:ok, max(n, min_floor)}
      {:ok, _invalid} -> {:error, :invalid_max_tokens}
    end
  end

  defp resolve_stream(opts_map) do
    case Map.get(opts_map, :stream) do
      false -> false
      _ -> true
    end
  end

  defp auth_headers(api_key) when is_binary(api_key) and api_key != "" do
    [
      {~c"accept", ~c"application/json"},
      {~c"authorization", String.to_charlist("Bearer" <> " " <> api_key)}
    ]
  end

  defp auth_headers(_), do: [{~c"accept", ~c"application/json"}]

  defp ensure_http_clients do
    with {:ok, _} <- Application.ensure_all_started(:inets),
         {:ok, _} <- Application.ensure_all_started(:ssl) do
      :ok
    end
  end

  defp safe_error_summary(body) when is_binary(body) do
    case JSON.decode(body) do
      {:ok, %{"error" => %{"message" => msg}}} when is_binary(msg) -> msg
      {:ok, %{"message" => msg}} when is_binary(msg) -> msg
      _ -> String.slice(body, 0, 200)
    end
  end

  defp safe_error_summary(%{"message" => msg}) when is_binary(msg), do: msg
  defp safe_error_summary(other), do: inspect(other)

  defp redact_value(v) when is_binary(v) and v != "", do: @redacted
  defp redact_value(v), do: v

  defp first_non_empty(values) do
    Enum.find_value(values, &non_empty/1)
  end

  defp non_empty(value) when is_binary(value) do
    trimmed = String.trim(value)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_empty(_), do: nil

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, val), do: Map.put(map, key, val)
end
