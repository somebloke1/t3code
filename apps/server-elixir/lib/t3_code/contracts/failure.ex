defmodule T3Code.Contracts.Failure.ProviderFailure do
  @moduledoc false
  @enforce_keys [:class, :message]
  defstruct class: :unknown,
            message: "The provider failed to complete the turn.",
            code: nil,
            retryable: nil,
            reset_at: nil,
            verification_url: nil

  @type t :: %__MODULE__{
          class: T3Code.Contracts.Failure.failure_class(),
          message: String.t(),
          code: String.t() | nil,
          retryable: boolean() | nil,
          reset_at: String.t() | nil,
          verification_url: String.t() | nil
        }
end

defmodule T3Code.Contracts.Failure.ProviderRetry do
  @moduledoc false
  @enforce_keys [:attempt]
  defstruct [:attempt, max_attempts: nil, retry_delay_ms: nil]

  @type t :: %__MODULE__{
          attempt: pos_integer(),
          max_attempts: pos_integer() | nil,
          retry_delay_ms: non_neg_integer() | nil
        }
end

defmodule T3Code.Contracts.Failure do
  @moduledoc """
  Provider failure classification, retry metadata, and failure/retry turn item
  constructors mirroring `packages/provider-core/src/server/failure.ts` and
  `OrchestrationV2ProviderFailure` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Ids

  @type failure_class ::
          :usage_limit
          | :provider_error
          | :transport_error
          | :permission_error
          | :validation_error
          | :unknown

  @failure_classes [
    :usage_limit,
    :provider_error,
    :transport_error,
    :permission_error,
    :validation_error,
    :unknown
  ]

  @max_message_length 4_096
  @max_code_length 128
  @default_failure_message "The provider failed to complete the turn."
  @provider_retry_budget_ms 10 * 60 * 1000

  alias T3Code.Contracts.Failure.ProviderFailure

  @spec provider_retry_budget_ms() :: pos_integer()
  def provider_retry_budget_ms, do: @provider_retry_budget_ms

  @spec valid_class?(term()) :: boolean()
  def valid_class?(class), do: class in @failure_classes

  @doc """
  Constructs a normalized `ProviderFailure`, bounding message/code lengths and
  preserving ISO-8601 `reset_at` only on `:usage_limit` failures.
  """
  @spec new(keyword() | map()) :: ProviderFailure.t()
  def new(attrs \\ []) do
    map = Map.new(attrs)
    class = normalize_class(Map.get(map, :class, :unknown))

    raw_message =
      map
      |> Map.get(:message)
      |> case do
        m when is_binary(m) and byte_size(m) > 0 -> m
        _ -> @default_failure_message
      end

    message = raw_message |> String.trim() |> bounded_text(@max_message_length)
    message = if message == "", do: @default_failure_message, else: message

    code =
      case Map.get(map, :code) do
        c when is_binary(c) ->
          trimmed = c |> String.trim() |> bounded_text(@max_code_length)
          if trimmed == "", do: nil, else: trimmed

        _ ->
          nil
      end

    reset_at =
      if class == :usage_limit do
        normalize_iso_timestamp(Map.get(map, :reset_at))
      else
        nil
      end

    %ProviderFailure{
      class: class,
      message: message,
      code: code,
      retryable: Map.get(map, :retryable),
      reset_at: reset_at,
      verification_url: Map.get(map, :verification_url)
    }
  end

  @doc """
  Classifies raw error text/codes into a normalized `ProviderFailure`.
  Specifically identifies quota / rate-limit errors as `:usage_limit` (with optional `reset_at`).
  """
  @spec classify(String.t(), keyword()) :: ProviderFailure.t()
  def classify(message, opts \\ []) when is_binary(message) do
    lower = String.downcase(message)

    inferred_class =
      cond do
        Keyword.has_key?(opts, :class) ->
          Keyword.fetch!(opts, :class)

        Regex.match?(~r/(usage limit|rate limit|quota exceeded|too many requests|429)/, lower) ->
          :usage_limit

        Regex.match?(
          ~r/(permission denied|unauthorized|forbidden|policy ceiling|not permitted)/,
          lower
        ) ->
          :permission_error

        Regex.match?(~r/(invalid|validation|schema|bad request|400)/, lower) ->
          :validation_error

        Regex.match?(
          ~r/(econnrefused|econnreset|socket|timeout|transport|broken pipe|eof)/,
          lower
        ) ->
          :transport_error

        true ->
          :provider_error
      end

    new(
      class: inferred_class,
      message: message,
      code: Keyword.get(opts, :code),
      retryable:
        Keyword.get(opts, :retryable, inferred_class in [:transport_error, :usage_limit]),
      reset_at: Keyword.get(opts, :reset_at)
    )
  end

  @doc """
  Constructs a terminal failure `TurnItem` mirroring `makeProviderFailureTurnItem`.
  """
  @spec make_failure_turn_item(map()) :: T3Code.Contracts.Domain.TurnItem.t()
  def make_failure_turn_item(input) do
    occurred_at = Map.get(input, :occurred_at, DateTime.utc_now())
    failure = Map.fetch!(input, :failure)

    id =
      Map.get(input, :id) ||
        Ids.derive_turn_item_id(
          Map.fetch!(input, :driver),
          "terminal-failure:#{Map.fetch!(input, :provider_turn_id)}"
        )

    title =
      if failure.class == :usage_limit, do: "Usage limit reached", else: "Provider error"

    struct!(T3Code.Contracts.Domain.TurnItem,
      id: id,
      thread_id: Map.fetch!(input, :thread_id),
      run_id: Map.get(input, :run_id),
      node_id: Map.get(input, :node_id),
      provider_thread_id: Map.fetch!(input, :provider_thread_id),
      provider_turn_id: Map.fetch!(input, :provider_turn_id),
      native_item_ref: nil,
      parent_item_id: nil,
      ordinal: Map.fetch!(input, :item_ordinal),
      status: :failed,
      title: title,
      type: :error,
      started_at: Map.get(input, :retry_started_at) || occurred_at,
      completed_at: occurred_at,
      updated_at: occurred_at,
      payload: %{
        failure: failure,
        retry: Map.get(input, :retry)
      }
    )
  end

  @doc """
  Constructs a retry `TurnItem` mirroring `makeProviderRetryTurnItem`.
  """
  @spec make_retry_turn_item(map()) :: T3Code.Contracts.Domain.TurnItem.t()
  def make_retry_turn_item(input) do
    status = Map.fetch!(input, :status)
    failure = Map.fetch!(input, :failure)
    updated_at = Map.get(input, :updated_at, DateTime.utc_now())

    title =
      case status do
        :completed ->
          "Provider recovered"

        :failed ->
          if failure.class == :usage_limit, do: "Usage limit reached", else: "Provider error"

        s when s in [:interrupted, :cancelled] ->
          "Provider retry stopped"

        _ ->
          "Provider retry"
      end

    id =
      Map.get(input, :id) ||
        Ids.derive_turn_item_id(
          Map.fetch!(input, :driver),
          "terminal-failure:#{Map.fetch!(input, :provider_turn_id)}"
        )

    struct!(T3Code.Contracts.Domain.TurnItem,
      id: id,
      thread_id: Map.fetch!(input, :thread_id),
      run_id: Map.get(input, :run_id),
      node_id: Map.get(input, :node_id),
      provider_thread_id: Map.fetch!(input, :provider_thread_id),
      provider_turn_id: Map.fetch!(input, :provider_turn_id),
      native_item_ref: nil,
      parent_item_id: nil,
      ordinal: Map.fetch!(input, :item_ordinal),
      status: status,
      title: title,
      type: :error,
      started_at: Map.fetch!(input, :started_at),
      completed_at: if(status == :running, do: nil, else: updated_at),
      updated_at: updated_at,
      payload: %{
        failure: failure,
        retry: Map.fetch!(input, :retry)
      }
    )
  end

  defp normalize_class(c) when c in @failure_classes, do: c
  defp normalize_class(_), do: :unknown

  defp normalize_iso_timestamp(nil), do: nil

  defp normalize_iso_timestamp(%DateTime{} = dt) do
    DateTime.to_iso8601(dt)
  end

  defp normalize_iso_timestamp(str) when is_binary(str) do
    case DateTime.from_iso8601(str) do
      {:ok, dt, _offset} -> DateTime.to_iso8601(dt)
      _ -> nil
    end
  end

  defp normalize_iso_timestamp(_), do: nil

  defp bounded_text(text, max_graphemes) do
    if String.length(text) > max_graphemes do
      String.slice(text, 0, max_graphemes)
    else
      text
    end
  end
end
