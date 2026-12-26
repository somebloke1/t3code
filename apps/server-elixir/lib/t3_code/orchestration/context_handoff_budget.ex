defmodule T3Code.Orchestration.ContextHandoffBudget do
  @moduledoc """
  Deterministic context-handoff token/byte budgeting, native context usage
  resolution, and bounded compaction over conversation history.

  Mirrors `packages/provider-core/src/server/handoffBudget.ts` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain.{
    ProviderRef,
    ProviderThread,
    ProviderTurn,
    Run,
    RunAttempt,
    ThreadProjection
  }

  alias T3Code.Orchestration.ConversationHistory

  @default_token_cap 16_000
  @min_token_cap 1_024
  @max_byte_cap 64_000
  @token_cap_env "T3CODE_CONTEXT_HANDOFF_TOKEN_CAP"

  @type usage_snapshot :: %{
          required(:used_tokens) => non_neg_integer(),
          required(:max_tokens) => non_neg_integer() | nil,
          optional(:model_selection) => term(),
          optional(:reported_at) => term()
        }

  @type fit_result :: %{
          status: :under_budget | :over_budget,
          compacted?: boolean(),
          dropped_count: non_neg_integer(),
          summary: String.t() | nil,
          retained_messages: [ConversationHistory.message_entry()],
          estimated_tokens: non_neg_integer(),
          estimated_bytes: non_neg_integer(),
          token_cap: pos_integer(),
          byte_cap: pos_integer()
        }

  @doc "Default context handoff token cap (`16_000`)."
  @spec default_token_cap() :: pos_integer()
  def default_token_cap, do: @default_token_cap

  @doc "Minimum allowed context handoff token cap (`1_024`)."
  @spec min_token_cap() :: pos_integer()
  def min_token_cap, do: @min_token_cap

  @doc "Maximum byte cap (and upper token cap bound) for context handoffs (`64_000`)."
  @spec max_byte_cap() :: pos_integer()
  def max_byte_cap, do: @max_byte_cap

  @doc """
  Resolves the effective handoff token cap from an explicit option/value or
  `T3CODE_CONTEXT_HANDOFF_TOKEN_CAP`, defaulting to `16_000` and clamping to
  `[1_024, 64_000]`.
  """
  @spec resolve_token_cap(keyword() | map() | integer() | String.t() | nil) :: pos_integer()
  def resolve_token_cap(input \\ nil)

  def resolve_token_cap(cap) when is_integer(cap) do
    clamp_token_cap(cap)
  end

  def resolve_token_cap(cap) when is_binary(cap) do
    cap
    |> parse_integer()
    |> case do
      nil -> resolve_token_cap(nil)
      n -> clamp_token_cap(n)
    end
  end

  def resolve_token_cap(nil) do
    @token_cap_env
    |> System.get_env()
    |> parse_integer()
    |> case do
      nil -> @default_token_cap
      n -> clamp_token_cap(n)
    end
  end

  def resolve_token_cap(opts) when is_list(opts) do
    opts |> Map.new() |> resolve_token_cap()
  end

  def resolve_token_cap(opts) when is_map(opts) do
    explicit = Map.get(opts, :token_cap) || Map.get(opts, "token_cap")

    case parse_integer(explicit) do
      nil -> resolve_token_cap(nil)
      n -> clamp_token_cap(n)
    end
  end

  @doc """
  Deterministically estimates token count as UTF-8 `byte_size` divided by 4,
  rounded up (`div(byte_size + 3, 4)`), over strings, message maps, or lists.
  """
  @spec estimate_tokens(term()) :: non_neg_integer()
  def estimate_tokens(input) do
    div(estimate_bytes(input) + 3, 4)
  end

  @doc """
  Deterministically computes UTF-8 `byte_size` over strings, message maps,
  history entries, or lists thereof.
  """
  @spec estimate_bytes(term()) :: non_neg_integer()
  def estimate_bytes(nil), do: 0
  def estimate_bytes(text) when is_binary(text), do: byte_size(text)

  def estimate_bytes(list) when is_list(list) do
    Enum.reduce(list, 0, fn item, acc -> acc + estimate_bytes(item) end)
  end

  def estimate_bytes(%{messages: messages}) when is_list(messages) do
    estimate_bytes(messages)
  end

  def estimate_bytes(%{text: text}), do: estimate_bytes(text)
  def estimate_bytes(%{"text" => text}), do: estimate_bytes(text)
  def estimate_bytes(%{content: content}), do: estimate_bytes(content)
  def estimate_bytes(%{"content" => content}), do: estimate_bytes(content)
  def estimate_bytes(_other), do: 0

  @doc """
  Scans `proj.provider_turns` joined against `proj.attempts` and `proj.runs`,
  counting only non-rolled-back runs matching `provider_thread.id`,
  `attempt.native_thread_id == native_id` (when both are present), and
  `attempt.root_node_id == turn.node_id`, returning the latest
  `%{used_tokens:, max_tokens:, model_selection:, reported_at:}` or `nil`.
  """
  @spec latest_native_context_usage(ThreadProjection.t(), ProviderThread.t() | nil) ::
          usage_snapshot() | nil
  def latest_native_context_usage(_proj, nil), do: nil

  def latest_native_context_usage(
        %ThreadProjection{provider_turns: turns, attempts: attempts, runs: runs},
        %ProviderThread{id: pt_id} = provider_thread
      ) do
    native_id = extract_native_id(provider_thread.native_thread_ref)
    runs_by_id = Map.new(runs, &{&1.id, &1})
    attempts_by_id = Map.new(attempts, &{&1.id, &1})

    turns
    |> Enum.flat_map(fn %ProviderTurn{} = turn ->
      with true <- turn.provider_thread_id == pt_id,
           {used_tokens, max_tokens, usage_reported_at} <- parse_token_usage(turn.token_usage),
           %RunAttempt{} = attempt <- find_turn_attempt(turn, attempts_by_id, attempts, pt_id),
           true <- attempt.root_node_id == turn.node_id,
           true <- native_thread_matches?(native_id, attempt, turn),
           %Run{status: status} = run when status != :rolled_back <-
             Map.get(runs_by_id, attempt.run_id) do
        reported_at =
          usage_reported_at || turn.completed_at || turn.started_at || run.completed_at ||
            run.started_at

        sort_key = {
          run.ordinal || 0,
          attempt.attempt_ordinal || 0,
          turn.ordinal || 0,
          timestamp_us(reported_at)
        }

        snapshot = %{
          used_tokens: used_tokens,
          max_tokens: max_tokens,
          model_selection: run.model_selection,
          reported_at: reported_at
        }

        [{sort_key, snapshot}]
      else
        _ -> []
      end
    end)
    |> Enum.max_by(fn {sort_key, _snapshot} -> sort_key end, fn -> nil end)
    |> case do
      {_sort_key, snapshot} -> snapshot
      nil -> nil
    end
  end

  @doc """
  Resolves carried context usage for a handoff / model switch. Preserves
  `used_tokens` across model-selection changes on the same native thread while
  resetting `max_tokens` to `known_model_window` (falling back to previously
  reported `max_tokens`) when selection changes.
  """
  @spec context_usage_for_handoff(keyword() | map()) :: usage_snapshot() | nil
  def context_usage_for_handoff(opts) when is_list(opts) do
    opts |> Map.new() |> context_usage_for_handoff()
  end

  def context_usage_for_handoff(opts) when is_map(opts) do
    previous_usage = Map.get(opts, :previous_usage)
    same_native_thread? = Map.get(opts, :same_native_thread, false) == true
    same_selection? = Map.get(opts, :same_selection, false) == true
    reuse_telemetry? = Map.get(opts, :reuse_telemetry, true) != false
    known_model_window = Map.get(opts, :known_model_window)

    cond do
      is_nil(previous_usage) ->
        nil

      not reuse_telemetry? ->
        nil

      not same_native_thread? ->
        nil

      same_selection? ->
        prev_max = Map.get(previous_usage, :max_tokens)
        max_tokens = prev_max || known_model_window
        Map.put(previous_usage, :max_tokens, max_tokens)

      true ->
        prev_max = Map.get(previous_usage, :max_tokens)
        max_tokens = known_model_window || prev_max
        Map.put(previous_usage, :max_tokens, max_tokens)
    end
  end

  @doc """
  Fits eligible conversation history (including eligible fork-inherited context
  and excluding history cleared by `fresh_context: true`) into `:token_cap` and
  `:byte_cap`.

  When within budget, returns `:under_budget` with `compacted?: false` and all
  messages verbatim. When over budget, keeps the most recent messages that fit
  alongside a bounded summary of dropped earlier turns.
  """
  @spec fit_handoff(ThreadProjection.t(), keyword()) :: {:ok, fit_result()}
  def fit_handoff(%ThreadProjection{} = proj, opts \\ []) do
    token_cap = resolve_effective_token_cap(opts)
    byte_cap = resolve_byte_cap(opts)
    messages = resolve_eligible_messages(proj, opts)

    total_bytes = estimate_bytes(messages)
    total_tokens = estimate_tokens(messages)

    if total_tokens <= token_cap and total_bytes <= byte_cap do
      {:ok,
       %{
         status: :under_budget,
         compacted?: false,
         dropped_count: 0,
         summary: nil,
         retained_messages: messages,
         estimated_tokens: total_tokens,
         estimated_bytes: total_bytes,
         token_cap: token_cap,
         byte_cap: byte_cap
       }}
    else
      compact_messages(messages, token_cap, byte_cap)
    end
  end

  # --- Internals ---

  defp resolve_effective_token_cap(opts) do
    if Keyword.get(opts, :allow_unclamped_test_cap, false) == true and
         is_integer(Keyword.get(opts, :token_cap)) and Keyword.get(opts, :token_cap) > 0 do
      Keyword.get(opts, :token_cap)
    else
      resolve_token_cap(opts)
    end
  end

  defp resolve_byte_cap(opts) do
    case Keyword.get(opts, :byte_cap) do
      n when is_integer(n) and n > 0 -> n
      _ -> @max_byte_cap
    end
  end

  defp resolve_eligible_messages(%ThreadProjection{} = proj, opts) do
    lookup = Keyword.get(opts, :projection_lookup, %{})
    ancestors = ConversationHistory.collect_ancestor_projections(lookup, proj)
    history_opts = Keyword.take(opts, [:through_run_ordinal, :source_run_ids])

    messages = ConversationHistory.thread_handoff_messages(proj, ancestors, history_opts)
    through_ordinal = Keyword.get(opts, :through_run_ordinal)

    boundary =
      ConversationHistory.context_boundary_ordinal(proj, through_run_ordinal: through_ordinal)

    if boundary == 0 and is_nil(proj.thread.forked_from) do
      case resolve_provider_thread(proj, opts) do
        %ProviderThread{forked_from: forked_from} when is_map(forked_from) ->
          inherited =
            ConversationHistory.inherited_fork_messages(
              forked_from,
              ancestors,
              MapSet.new([proj.thread.id])
            )

          inherited ++ messages

        _ ->
          messages
      end
    else
      messages
    end
  end

  defp resolve_provider_thread(%ThreadProjection{} = proj, opts) do
    case Keyword.get(opts, :provider_thread) do
      %ProviderThread{} = pt ->
        pt

      _ ->
        pt_id = proj.thread.active_provider_thread_id
        pt_id && Enum.find(proj.provider_threads, &(&1.id == pt_id))
    end
  end

  defp compact_messages(messages, token_cap, byte_cap) do
    effective_byte_budget = min(byte_cap, token_cap * 4)
    min_summary_bytes = min(48, div(effective_byte_budget, 4))
    max_kept_bytes = max(0, effective_byte_budget - min_summary_bytes)

    total = length(messages)

    {kept_reversed, kept_bytes} =
      select_recent_messages(Enum.reverse(messages), max_kept_bytes, total)

    kept = Enum.reverse(kept_reversed)
    kept_count = length(kept)
    dropped_count = total - kept_count
    dropped = Enum.take(messages, dropped_count)

    summary_budget = max(0, effective_byte_budget - kept_bytes)
    summary = build_bounded_summary(dropped, summary_budget)

    total_bytes = estimate_bytes(summary) + kept_bytes
    total_tokens = div(total_bytes + 3, 4)

    {:ok,
     %{
       status: :over_budget,
       compacted?: true,
       dropped_count: dropped_count,
       summary: summary,
       retained_messages: kept,
       estimated_tokens: total_tokens,
       estimated_bytes: total_bytes,
       token_cap: token_cap,
       byte_cap: byte_cap
     }}
  end

  # Drop at least 1 message so compaction always makes forward progress.
  defp select_recent_messages(_rev_msgs, _max_kept_bytes, total) when total <= 1 do
    {[], 0}
  end

  defp select_recent_messages(rev_msgs, max_kept_bytes, total) do
    # Keep at most `total - 1` recent messages (so dropped_count >= 1).
    candidates = Enum.take(rev_msgs, total - 1)

    {kept_rev, bytes} =
      Enum.reduce_while(candidates, {[], 0}, fn msg, {acc, acc_bytes} ->
        msg_bytes = estimate_bytes(msg)

        if acc_bytes + msg_bytes <= max_kept_bytes do
          {:cont, {[msg | acc], acc_bytes + msg_bytes}}
        else
          {:halt, {acc, acc_bytes}}
        end
      end)

    # `Enum.reduce_while` built `kept_rev` in chronological order; reverse back to keep API uniform.
    {Enum.reverse(kept_rev), bytes}
  end

  defp build_bounded_summary(_dropped, max_bytes) when max_bytes <= 0, do: ""

  defp build_bounded_summary(dropped, max_bytes) do
    header = "Compacted #{length(dropped)} earlier message(s):\n"

    lines =
      Enum.map(dropped, fn msg ->
        role = Map.get(msg, :role, :message)
        text = msg |> Map.get(:text, "") |> collapse_whitespace() |> truncate_utf8_bytes(120)
        "[#{role}] #{text}"
      end)

    raw = header <> Enum.join(lines, "\n")
    truncate_utf8_bytes(raw, max_bytes)
  end

  defp collapse_whitespace(text) when is_binary(text) do
    text |> String.split() |> Enum.join(" ")
  end

  defp collapse_whitespace(_), do: ""

  defp truncate_utf8_bytes(_str, max_bytes) when max_bytes <= 0, do: ""
  defp truncate_utf8_bytes(str, max_bytes) when byte_size(str) <= max_bytes, do: str

  defp truncate_utf8_bytes(str, max_bytes) when max_bytes <= 3,
    do: slice_valid_utf8(str, max_bytes)

  defp truncate_utf8_bytes(str, max_bytes) do
    slice_valid_utf8(str, max_bytes - 3) <> "..."
  end

  defp slice_valid_utf8(_str, limit) when limit <= 0, do: ""

  defp slice_valid_utf8(str, limit) do
    candidate = binary_part(str, 0, min(limit, byte_size(str)))

    if String.valid?(candidate) do
      candidate
    else
      slice_valid_utf8(str, limit - 1)
    end
  end

  defp find_turn_attempt(%ProviderTurn{} = turn, attempts_by_id, attempts, pt_id) do
    case turn.run_attempt_id && Map.get(attempts_by_id, turn.run_attempt_id) do
      %RunAttempt{} = attempt ->
        attempt

      nil ->
        Enum.find(attempts, fn %RunAttempt{} = a ->
          a.provider_turn_id == turn.id or
            (a.root_node_id == turn.node_id and a.provider_thread_id == pt_id)
        end)
    end
  end

  defp native_thread_matches?(native_id, %RunAttempt{} = attempt, %ProviderTurn{} = turn) do
    attempt_matches? =
      if is_binary(native_id) and is_binary(attempt.native_thread_id) do
        attempt.native_thread_id == native_id
      else
        true
      end

    turn_native_id = extract_native_id(turn.native_thread_ref)

    turn_matches? =
      if is_binary(native_id) and is_binary(turn_native_id) do
        turn_native_id == native_id
      else
        true
      end

    attempt_matches? and turn_matches?
  end

  defp extract_native_id(%ProviderRef{native_id: id}) when is_binary(id), do: id
  defp extract_native_id(%{native_id: id}) when is_binary(id), do: id
  defp extract_native_id(_), do: nil

  defp parse_token_usage(usage) when is_map(usage) do
    used =
      first_non_neg_int([
        Map.get(usage, :used_tokens),
        Map.get(usage, "used_tokens"),
        Map.get(usage, :usedTokens),
        Map.get(usage, "usedTokens"),
        Map.get(usage, :total_tokens),
        Map.get(usage, "total_tokens")
      ])

    max_t =
      first_non_neg_int([
        Map.get(usage, :max_tokens),
        Map.get(usage, "max_tokens"),
        Map.get(usage, :maxTokens),
        Map.get(usage, "maxTokens"),
        Map.get(usage, :context_window),
        Map.get(usage, "context_window")
      ])

    reported_at = Map.get(usage, :reported_at) || Map.get(usage, "reported_at")

    if is_integer(used) do
      {used, max_t, reported_at}
    else
      nil
    end
  end

  defp parse_token_usage(_), do: nil

  defp first_non_neg_int(values) do
    Enum.find(values, &(is_integer(&1) and &1 >= 0))
  end

  defp timestamp_us(%DateTime{} = dt), do: DateTime.to_unix(dt, :microsecond)
  defp timestamp_us(_), do: 0

  defp clamp_token_cap(n) do
    n |> max(@min_token_cap) |> min(@max_byte_cap)
  end

  defp parse_integer(n) when is_integer(n), do: n

  defp parse_integer(s) when is_binary(s) do
    case Integer.parse(String.trim(s)) do
      {n, ""} -> n
      _ -> nil
    end
  end

  defp parse_integer(_), do: nil
end
