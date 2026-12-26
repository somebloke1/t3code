defmodule T3Code.Orchestration.IdleCompaction do
  @moduledoc """
  Idle-window compaction scheduling and sweep planning ahead of provider
  prompt-cache expiration.

  Mirrors `apps/server/src/orchestration-v2/IdleCompaction.ts` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain
  alias T3Code.Contracts.Domain.{AppThread, Run, ThreadProjection}
  alias T3Code.Orchestration.{BackgroundCompaction, ContextHandoffBudget}

  @lead_ms 120_000
  @default_min_context_tokens 100_000
  @default_cache_ttl_ms 3_600_000

  @type compaction_window :: %{
          run_id: String.t(),
          start_ms: integer(),
          end_ms: integer()
        }

  @type compaction_plan :: %{
          thread_id: String.t(),
          run_id: String.t(),
          window: compaction_window(),
          provider_thread_id: String.t() | nil,
          source: BackgroundCompaction.source_snapshot(),
          status: :under_budget | :over_budget,
          compacted?: boolean(),
          dropped_count: non_neg_integer(),
          summary: String.t() | nil,
          retained_messages: [map()],
          estimated_tokens: non_neg_integer(),
          estimated_bytes: non_neg_integer(),
          handoff: ContextHandoffBudget.fit_result()
        }

  @doc "Lead time in milliseconds (`120_000`, 2 minutes) before cache expiry."
  @spec lead_ms() :: pos_integer()
  def lead_ms, do: @lead_ms

  @doc "Default minimum native `used_tokens` (`100_000`) required for idle compaction."
  @spec default_min_context_tokens() :: pos_integer()
  def default_min_context_tokens, do: @default_min_context_tokens

  @doc "Default cache TTL in milliseconds (`3_600_000`, 1 hour)."
  @spec default_cache_ttl_ms() :: pos_integer()
  def default_cache_ttl_ms, do: @default_cache_ttl_ms

  @doc """
  Computes the idle compaction window `[start_ms, end_ms]` for `proj` at `now_ms`,
  or returns `nil` when any eligibility guard disqualifies the thread.
  """
  @spec idle_compaction_window(ThreadProjection.t(), integer() | DateTime.t(), keyword()) ::
          compaction_window() | nil
  def idle_compaction_window(%ThreadProjection{thread: thread} = proj, now_ms, opts \\ []) do
    now_epoch_ms = normalize_ms(now_ms)
    min_tokens = Keyword.get(opts, :min_context_tokens, @default_min_context_tokens)
    cache_ttl_ms = Keyword.get(opts, :cache_ttl_ms, @default_cache_ttl_ms)
    lead = Keyword.get(opts, :lead_ms, @lead_ms)

    latest_run = Domain.latest_started_run(proj.runs)
    provider_thread = resolve_provider_thread(proj, latest_run)

    with false <- thread_ineligible?(thread, now_epoch_ms, opts),
         %Run{status: :completed, checkpoint_pending: cp_pending, completed_at: completed_at}
         when cp_pending != true and not is_nil(completed_at) <- latest_run,
         completed_ms when is_integer(completed_ms) <- normalize_ms(completed_at),
         false <- latest_user_message_is_compact?(proj.messages),
         false <- pending_runtime_requests?(proj.runtime_requests),
         false <- pending_merge_back?(proj.context_transfers),
         %{used_tokens: used_tokens} when is_integer(used_tokens) and used_tokens >= min_tokens <-
           ContextHandoffBudget.latest_native_context_usage(proj, provider_thread) do
      end_ms = completed_ms + cache_ttl_ms
      start_ms = end_ms - lead

      %{
        run_id: latest_run.id,
        start_ms: start_ms,
        end_ms: end_ms
      }
    else
      _ -> nil
    end
  end

  @doc """
  Selects threads whose `idle_compaction_window` includes `now_ms`
  (`now_ms >= window.start_ms and now_ms <= window.end_ms`) and builds bounded
  compaction plans via `ContextHandoffBudget.fit_handoff/2`.
  """
  @spec sweep(
          [ThreadProjection.t()] | %{optional(String.t()) => ThreadProjection.t()},
          integer() | DateTime.t(),
          keyword()
        ) :: [compaction_plan()]
  def sweep(projections, now_ms, opts \\ [])

  def sweep(projections, now_ms, opts) when is_map(projections) do
    projections
    |> Map.values()
    |> sweep(now_ms, Keyword.put_new(opts, :projection_lookup, projections))
  end

  def sweep(projections, now_ms, opts) when is_list(projections) do
    now_epoch_ms = normalize_ms(now_ms)
    base_lookup = Map.new(projections, &{&1.thread.id, &1})

    lookup =
      case Keyword.get(opts, :projection_lookup) do
        map when is_map(map) -> Map.merge(base_lookup, map)
        fun when is_function(fun, 1) -> fn tid -> fun.(tid) || Map.get(base_lookup, tid) end
        _ -> base_lookup
      end

    Enum.flat_map(projections, fn %ThreadProjection{} = proj ->
      case idle_compaction_window(proj, now_epoch_ms, opts) do
        %{start_ms: start_ms, end_ms: end_ms} = window
        when now_epoch_ms >= start_ms and now_epoch_ms <= end_ms ->
          latest_run = Domain.latest_started_run(proj.runs)
          pt = resolve_provider_thread(proj, latest_run)

          fit_opts =
            opts
            |> Keyword.put(:projection_lookup, lookup)
            |> Keyword.put_new(:provider_thread, pt)

          {:ok, fit} = ContextHandoffBudget.fit_handoff(proj, fit_opts)

          [
            %{
              thread_id: proj.thread.id,
              run_id: window.run_id,
              window: window,
              provider_thread_id: pt && pt.id,
              source: BackgroundCompaction.source_from(proj, pt),
              status: fit.status,
              compacted?: fit.compacted?,
              dropped_count: fit.dropped_count,
              summary: fit.summary,
              retained_messages: fit.retained_messages,
              estimated_tokens: fit.estimated_tokens,
              estimated_bytes: fit.estimated_bytes,
              handoff: fit
            }
          ]

        _ ->
          []
      end
    end)
  end

  # --- Internals ---

  defp thread_ineligible?(%AppThread{} = thread, now_ms, opts) do
    deleted? = not is_nil(thread.deleted_at)
    archived? = not is_nil(thread.archived_at)

    settled? =
      thread.settled_override == :settled or
        (thread.settled_override != :active and not is_nil(thread.settled_at))

    snoozed? = thread_snoozed?(thread, now_ms, opts)

    deleted? or archived? or settled? or snoozed?
  end

  defp thread_snoozed?(%AppThread{} = thread, now_ms, opts) do
    explicit_snoozed? =
      Keyword.get(opts, :snoozed, false) == true or Map.get(thread, :snoozed, false) == true

    snoozed_until =
      Keyword.get(opts, :snoozed_until_ms) ||
        Keyword.get(opts, :snoozed_until) ||
        Map.get(thread, :snoozed_until_ms) ||
        Map.get(thread, :snoozed_until)

    snoozed_until_active? =
      case normalize_ms(snoozed_until) do
        until_ms when is_integer(until_ms) and is_integer(now_ms) -> until_ms > now_ms
        _ -> false
      end

    snoozed_at_active? = not is_nil(Map.get(thread, :snoozed_at))

    explicit_snoozed? or snoozed_until_active? or snoozed_at_active?
  end

  defp latest_user_message_is_compact?(messages) do
    messages
    |> Enum.filter(&(&1.role == :user))
    |> Enum.with_index()
    |> Enum.max_by(
      fn {msg, idx} ->
        ts = if msg.created_at, do: DateTime.to_unix(msg.created_at, :microsecond), else: 0
        {ts, idx}
      end,
      fn -> nil end
    )
    |> case do
      {msg, _idx} ->
        (msg.text || "") |> String.trim() |> String.downcase() == "/compact"

      nil ->
        false
    end
  end

  defp pending_runtime_requests?(requests) do
    Enum.any?(requests, &(&1.status == :pending))
  end

  defp pending_merge_back?(transfers) do
    Enum.any?(transfers, &(&1.type == :merge_back and &1.status == :pending))
  end

  defp resolve_provider_thread(%ThreadProjection{} = proj, latest_run) do
    pt_id =
      (latest_run && latest_run.provider_thread_id) ||
        proj.thread.active_provider_thread_id

    pt_id && Enum.find(proj.provider_threads, &(&1.id == pt_id))
  end

  defp normalize_ms(ms) when is_integer(ms), do: ms
  defp normalize_ms(%DateTime{} = dt), do: DateTime.to_unix(dt, :millisecond)

  defp normalize_ms(iso) when is_binary(iso) do
    case DateTime.from_iso8601(iso) do
      {:ok, dt, _offset} -> DateTime.to_unix(dt, :millisecond)
      _ -> nil
    end
  end

  defp normalize_ms(_), do: nil
end
