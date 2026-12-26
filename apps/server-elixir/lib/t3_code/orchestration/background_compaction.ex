defmodule T3Code.Orchestration.BackgroundCompaction do
  @moduledoc """
  Pure decision and validation helpers for background context compaction.

  Mirrors `apps/server/src/orchestration-v2/BackgroundCompaction.ts` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain.{ProviderThread, ThreadProjection, TurnItem}
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.ContextHandoffBudget

  @start_ratio 0.65
  @active_compaction_statuses [:pending, :starting, :running, :waiting]

  @type source_snapshot :: %{
          app_thread_id: String.t(),
          provider_thread_id: String.t() | nil,
          provider_session_id: String.t() | nil,
          provider_instance_id: String.t(),
          source_native_thread_id: String.t() | nil,
          model_selection: ModelSelection.t() | map()
        }

  @type prepared_compaction :: %{
          source: source_snapshot(),
          summary: String.t() | nil,
          retained_messages: [map()],
          compacted?: boolean(),
          dropped_count: non_neg_integer(),
          estimated_tokens: non_neg_integer(),
          estimated_bytes: non_neg_integer(),
          prepared_at: DateTime.t()
        }

  @doc "Context utilization threshold (`0.65`) at which background compaction triggers."
  @spec start_ratio() :: float()
  def start_ratio, do: @start_ratio

  @doc """
  Returns `true` when background compaction should be triggered for `proj` and
  `provider_thread`:
  - `false` if the thread is deleted or archived, or already has an active
    `:compaction` turn item.
  - Otherwise `true` when native context usage satisfies
    `max_tokens > 0 and used_tokens / max_tokens >= start_ratio`, OR when
    `ContextHandoffBudget.fit_handoff/2` reports `:over_budget`.
  """
  @spec should_trigger?(ThreadProjection.t(), ProviderThread.t() | nil, keyword()) :: boolean()
  def should_trigger?(%ThreadProjection{thread: thread} = proj, provider_thread, opts \\ []) do
    cond do
      not is_nil(thread.deleted_at) ->
        false

      not is_nil(thread.archived_at) ->
        false

      active_compaction_item?(proj.turn_items, provider_thread) ->
        false

      true ->
        ratio = Keyword.get(opts, :start_ratio, @start_ratio)
        usage = ContextHandoffBudget.latest_native_context_usage(proj, provider_thread)

        usage_over_threshold? =
          case usage do
            %{used_tokens: used, max_tokens: max_t}
            when is_integer(used) and is_integer(max_t) and max_t > 0 ->
              used / max_t >= ratio

            _ ->
              false
          end

        if usage_over_threshold? do
          true
        else
          fit_opts =
            opts
            |> Keyword.put_new(:provider_thread, provider_thread)

          {:ok, fit} = ContextHandoffBudget.fit_handoff(proj, fit_opts)
          fit.status == :over_budget
        end
    end
  end

  @doc "Builds a source snapshot identifying the thread, provider thread, session, and selection."
  @spec source_from(ThreadProjection.t(), ProviderThread.t() | nil) :: source_snapshot()
  def source_from(%ThreadProjection{thread: thread}, provider_thread) do
    native_id =
      case provider_thread && provider_thread.native_thread_ref do
        %{native_id: id} when is_binary(id) -> id
        _ -> nil
      end

    %{
      app_thread_id: thread.id,
      provider_thread_id: provider_thread && provider_thread.id,
      provider_session_id: provider_thread && provider_thread.provider_session_id,
      provider_instance_id:
        (provider_thread && provider_thread.provider_instance_id) || thread.provider_instance_id,
      source_native_thread_id: native_id,
      model_selection: thread.model_selection
    }
  end

  @doc """
  Returns `true` if `event` invalidates a compaction captured from `source`.
  """
  @spec invalidated_by_event?(source_snapshot(), map() | struct(), keyword()) :: boolean()
  def invalidated_by_event?(source, event, _opts \\ []) when is_map(source) and is_map(event) do
    type = Map.get(event, :type)
    payload = Map.get(event, :payload) || %{}
    thread_id = Map.get(event, :thread_id) || Map.get(payload, :thread_id)

    case type do
      :"thread.deleted" ->
        thread_id == source.app_thread_id or Map.get(payload, :id) == source.app_thread_id

      :"provider-session.detached" ->
        payload_ps_id = Map.get(payload, :provider_session_id)

        cond do
          is_binary(source.provider_session_id) and is_binary(payload_ps_id) ->
            payload_ps_id == source.provider_session_id

          true ->
            thread_id == source.app_thread_id
        end

      :"thread.model-selection-updated" ->
        thread_id == source.app_thread_id and
          selection_changed?(extract_selection(payload), source.model_selection)

      :"thread.updated" ->
        if thread_id == source.app_thread_id and has_selection_key?(payload) do
          selection_changed?(extract_selection(payload), source.model_selection)
        else
          false
        end

      :"run.created" ->
        run_thread_id = thread_id || Map.get(payload, :thread_id)

        if run_thread_id == source.app_thread_id do
          starting? = Map.get(payload, :status) in [:preparing, :starting, :running, :waiting]
          pt_id = Map.get(payload, :provider_thread_id)

          different_pt? =
            is_binary(pt_id) and pt_id != source.provider_thread_id

          run_sel = Map.get(payload, :model_selection)

          changed_sel? =
            not is_nil(run_sel) and selection_changed?(run_sel, source.model_selection)

          starting? or different_pt? or changed_sel?
        else
          false
        end

      :"turn-item.updated" ->
        if Map.get(payload, :type) == :compaction do
          item_pt_id = Map.get(payload, :provider_thread_id)

          cond do
            is_binary(source.provider_thread_id) and is_binary(item_pt_id) ->
              item_pt_id == source.provider_thread_id

            is_nil(item_pt_id) ->
              thread_id == source.app_thread_id

            true ->
              false
          end
        else
          false
        end

      _ ->
        false
    end
  end

  @doc """
  Prepares a bounded background compaction snapshot via `ContextHandoffBudget.fit_handoff/2`.
  """
  @spec prepare(ThreadProjection.t(), ProviderThread.t() | nil, keyword()) ::
          prepared_compaction()
  def prepare(%ThreadProjection{} = proj, provider_thread, opts \\ []) do
    fit_opts = Keyword.put_new(opts, :provider_thread, provider_thread)
    {:ok, fit} = ContextHandoffBudget.fit_handoff(proj, fit_opts)
    prepared_at = Keyword.get(opts, :prepared_at) || Keyword.get(opts, :now) || DateTime.utc_now()

    %{
      source: source_from(proj, provider_thread),
      summary: fit.summary,
      retained_messages: fit.retained_messages,
      compacted?: fit.compacted?,
      dropped_count: fit.dropped_count,
      estimated_tokens: fit.estimated_tokens,
      estimated_bytes: fit.estimated_bytes,
      prepared_at: prepared_at
    }
  end

  @doc """
  Returns `{:ok, prepared}` when none of `subsequent_events` invalidate
  `prepared.source`, or `{:error, :compaction_invalidated}` otherwise.
  """
  @spec apply_if_valid(
          prepared_compaction() | {:ok, prepared_compaction()},
          [map() | struct()],
          keyword()
        ) ::
          {:ok, prepared_compaction()} | {:error, :compaction_invalidated}
  def apply_if_valid(prepared, subsequent_events, opts \\ [])

  def apply_if_valid({:ok, prepared}, subsequent_events, opts) do
    apply_if_valid(prepared, subsequent_events, opts)
  end

  def apply_if_valid(%{source: source} = prepared, subsequent_events, opts)
      when is_list(subsequent_events) do
    if Enum.any?(subsequent_events, &invalidated_by_event?(source, &1, opts)) do
      {:error, :compaction_invalidated}
    else
      {:ok, prepared}
    end
  end

  # --- Internals ---

  defp active_compaction_item?(turn_items, provider_thread) do
    pt_id = provider_thread && provider_thread.id

    Enum.any?(turn_items, fn %TurnItem{} = item ->
      pt_matches? =
        is_nil(pt_id) or is_nil(item.provider_thread_id) or item.provider_thread_id == pt_id

      item.type == :compaction and pt_matches? and item.status in @active_compaction_statuses
    end)
  end

  defp has_selection_key?(payload) when is_map(payload) do
    Map.has_key?(payload, :model_selection) or Map.has_key?(payload, :selection)
  end

  defp extract_selection(%ModelSelection{} = sel), do: sel

  defp extract_selection(payload) when is_map(payload) do
    Map.get(payload, :model_selection) || Map.get(payload, :selection)
  end

  defp selection_changed?(nil, _current), do: false
  defp selection_changed?(_new, nil), do: true

  defp selection_changed?(%ModelSelection{} = a, %ModelSelection{} = b) do
    not ModelSelection.equal?(a, b)
  end

  defp selection_changed?(a, b) when is_map(a) and is_map(b) do
    Map.get(a, :instance_id) != Map.get(b, :instance_id) or
      Map.get(a, :model) != Map.get(b, :model) or
      Map.get(a, :options, %{}) != Map.get(b, :options, %{})
  end

  defp selection_changed?(a, b), do: a != b
end
