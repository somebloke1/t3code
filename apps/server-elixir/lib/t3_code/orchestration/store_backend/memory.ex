defmodule T3Code.Orchestration.StoreBackend.Memory do
  @moduledoc """
  Default zero-dependency in-memory implementation of
  `T3Code.Orchestration.StoreBackend`.
  """

  @behaviour T3Code.Orchestration.StoreBackend

  alias T3Code.Contracts.Domain.{
    CommandReceipt,
    DomainEvent,
    OutboxEffect,
    StoredEvent
  }

  alias T3Code.Contracts.Ids
  alias T3Code.Orchestration.{EffectOutbox, Projector}

  @default_replay_window 10_000

  defstruct sequence: 0,
            effect_rowid: 0,
            replay_window: @default_replay_window,
            events: [],
            projections: %{},
            receipts: %{},
            outbox: %{}

  @type t :: %__MODULE__{}

  @impl true
  def init(opts) do
    replay_window = Keyword.get(opts, :replay_window, @default_replay_window)
    {:ok, %__MODULE__{replay_window: replay_window}}
  end

  @impl true
  def commit(state, input) when is_map(input) do
    command_id = Map.get(input, :command_id)

    if is_binary(command_id) and Map.has_key?(state.receipts, command_id) do
      {{:duplicate, Map.fetch!(state.receipts, command_id)}, state}
    else
      do_commit(input, state)
    end
  end

  @impl true
  def get_projection(state, thread_id) do
    Map.get(state.projections, thread_id)
  end

  @impl true
  def list_projections(state) do
    Map.values(state.projections)
  end

  @impl true
  def get_receipt(state, command_id) do
    Map.get(state.receipts, command_id)
  end

  @impl true
  def list_events(state, opts) do
    thread_id = Keyword.get(opts, :thread_id)
    after_seq = Keyword.get(opts, :after_sequence, 0)

    Enum.filter(state.events, fn %StoredEvent{sequence: seq, event: ev} ->
      seq > after_seq and (is_nil(thread_id) or ev.thread_id == thread_id)
    end)
  end

  @impl true
  def claim_next_effect(state, worker_id, opts) do
    now = Keyword.get(opts, :now, DateTime.utc_now())
    all_effects = Map.values(state.outbox)

    case EffectOutbox.select_next_claimable(all_effects, now, opts) do
      nil ->
        {nil, state}

      %OutboxEffect{} = eff ->
        claimed = %{
          eff
          | status: :running,
            attempt_count: eff.attempt_count + 1,
            lease_owner: worker_id,
            updated_at: now,
            last_error: nil
        }

        {claimed, %{state | outbox: Map.put(state.outbox, eff.id, claimed)}}
    end
  end

  @impl true
  def succeed_effect(state, effect_id, worker_id) do
    now = DateTime.utc_now()

    case Map.get(state.outbox, effect_id) do
      %OutboxEffect{status: :running, lease_owner: ^worker_id} = eff ->
        updated = %{
          eff
          | status: :completed,
            lease_owner: nil,
            updated_at: now,
            completed_at: now
        }

        {true, %{state | outbox: Map.put(state.outbox, effect_id, updated)}}

      _ ->
        {false, state}
    end
  end

  @impl true
  def retry_effect(state, effect_id, worker_id, error, delay_ms) do
    now = DateTime.utc_now()

    case Map.get(state.outbox, effect_id) do
      %OutboxEffect{status: :running, lease_owner: ^worker_id} = eff ->
        available_at = DateTime.add(now, delay_ms, :millisecond)

        updated = %{
          eff
          | status: :pending,
            lease_owner: nil,
            available_at: available_at,
            updated_at: now,
            last_error: error
        }

        {true, %{state | outbox: Map.put(state.outbox, effect_id, updated)}}

      _ ->
        {false, state}
    end
  end

  @impl true
  def fail_effect(state, effect_id, worker_id, error) do
    now = DateTime.utc_now()

    case Map.get(state.outbox, effect_id) do
      %OutboxEffect{status: :running, lease_owner: ^worker_id} = eff ->
        updated = %{
          eff
          | status: :failed,
            lease_owner: nil,
            updated_at: now,
            completed_at: now,
            last_error: error
        }

        {true, %{state | outbox: Map.put(state.outbox, effect_id, updated)}}

      _ ->
        {false, state}
    end
  end

  @impl true
  def get_effect(state, effect_id) do
    Map.get(state.outbox, effect_id)
  end

  @impl true
  def list_effects(state, opts) do
    thread_id = Keyword.get(opts, :thread_id)
    status = Keyword.get(opts, :status)
    lane = Keyword.get(opts, :lane)

    state.outbox
    |> Map.values()
    |> Enum.filter(fn eff ->
      (is_nil(thread_id) or eff.thread_id == thread_id) and
        (is_nil(status) or eff.status == status) and
        (is_nil(lane) or eff.lane == lane)
    end)
    |> Enum.sort_by(& &1.rowid)
  end

  @impl true
  def cancel_unsettled_effects(state, thread_id, opts) do
    types = Keyword.get(opts, :types)
    now = DateTime.utc_now()

    {cancelled_ids, updated_outbox} =
      Enum.reduce(state.outbox, {[], state.outbox}, fn {id, eff}, {ids, acc} ->
        matches? =
          eff.thread_id == thread_id and
            eff.status in [:pending, :running] and
            (is_nil(types) or eff.request.type in types)

        if matches? do
          cancelled = %{
            eff
            | status: :cancelled,
              lease_owner: nil,
              updated_at: now,
              completed_at: now
          }

          {[id | ids], Map.put(acc, id, cancelled)}
        else
          {ids, acc}
        end
      end)

    {Enum.reverse(cancelled_ids), %{state | outbox: updated_outbox}}
  end

  @impl true
  def prune_settled_effects(state) do
    {keep, pruned} =
      Enum.split_with(state.outbox, fn {_id, eff} -> eff.status in [:pending, :running] end)

    {length(pruned), %{state | outbox: Map.new(keep)}}
  end

  # --- Internal Transaction Logic ---

  defp do_commit(input, state) do
    now = Map.get(input, :now, DateTime.utc_now())
    raw_events = Map.get(input, :events, [])
    raw_effects = Map.get(input, :effects, [])
    command_id = Map.get(input, :command_id)
    command_type = Map.get(input, :command_type)
    primary_thread_id = Map.get(input, :thread_id)
    receipt_result = Map.get(input, :result)
    cancel_effects = Map.get(input, :cancel_effects)

    # 1. Sequence domain events
    {next_seq, stored_events_rev} =
      Enum.reduce(raw_events, {state.sequence, []}, fn %DomainEvent{} = ev, {seq, acc} ->
        seq = seq + 1

        normalized_ev = %{
          ev
          | id: ev.id || Ids.event_id(),
            command_id: ev.command_id || command_id,
            occurred_at: ev.occurred_at || now
        }

        {seq, [%StoredEvent{sequence: seq, event: normalized_ev} | acc]}
      end)

    stored_events = Enum.reverse(stored_events_rev)

    # 2. Apply events to affected thread projections atomically
    projections =
      Enum.reduce(stored_events, state.projections, fn %StoredEvent{event: ev}, projs ->
        current = Map.get(projs, ev.thread_id)
        updated = Projector.apply_event(current, ev)
        Map.put(projs, ev.thread_id, updated)
      end)

    # 3. Cancel any requested unsettled outbox effects atomically
    outbox =
      case cancel_effects do
        %{thread_id: tid} = cancel_spec ->
          types = Map.get(cancel_spec, :types)

          Map.new(state.outbox, fn {id, eff} ->
            if eff.thread_id == tid and eff.status in [:pending, :running] and
                 (is_nil(types) or eff.request.type in types) do
              {id,
               %{eff | status: :cancelled, lease_owner: nil, updated_at: now, completed_at: now}}
            else
              {id, eff}
            end
          end)

        _ ->
          state.outbox
      end

    # 4. Enqueue new outbox effects atomically
    {next_rowid, created_effects_rev, outbox} =
      Enum.reduce(raw_effects, {state.effect_rowid, [], outbox}, fn eff_spec, {rowid, acc, map} ->
        rowid = rowid + 1
        eff_id = Map.get(eff_spec, :id) || Ids.effect_id()
        request = Map.fetch!(eff_spec, :request)
        tid = Map.get(eff_spec, :thread_id) || primary_thread_id
        cid = Map.get(eff_spec, :command_id) || command_id || Ids.command_id()

        effect = %OutboxEffect{
          id: eff_id,
          command_id: cid,
          thread_id: tid,
          request: request,
          rowid: rowid,
          lane: EffectOutbox.lane_for_request(request),
          status: :pending,
          attempt_count: 0,
          available_at: Map.get(eff_spec, :available_at, now),
          created_at: now,
          updated_at: now
        }

        {rowid, [effect | acc], Map.put(map, eff_id, effect)}
      end)

    created_effects = Enum.reverse(created_effects_rev)

    # 5. Record command receipt if command_id is supplied
    {receipt, receipts} =
      if is_binary(command_id) do
        tid =
          primary_thread_id ||
            case stored_events do
              [%StoredEvent{event: %{thread_id: t}} | _] -> t
              _ -> ""
            end

        r = %CommandReceipt{
          command_id: command_id,
          thread_id: tid,
          command_type: command_type || :unknown,
          status: :accepted,
          result: receipt_result,
          event_sequences: Enum.map(stored_events, & &1.sequence),
          effect_ids: Enum.map(created_effects, & &1.id),
          created_at: now
        }

        {r, Map.put(state.receipts, command_id, r)}
      else
        {nil, state.receipts}
      end

    # 6. Maintain bounded replay window on event log
    all_events = state.events ++ stored_events
    overflow = length(all_events) - state.replay_window
    trimmed_events = if overflow > 0, do: Enum.drop(all_events, overflow), else: all_events

    next_state = %{
      state
      | sequence: next_seq,
        effect_rowid: next_rowid,
        events: trimmed_events,
        projections: projections,
        receipts: receipts,
        outbox: outbox
    }

    primary_projection =
      if is_binary(primary_thread_id) do
        Map.get(projections, primary_thread_id)
      else
        case stored_events do
          [%StoredEvent{event: %{thread_id: t}} | _] -> Map.get(projections, t)
          _ -> nil
        end
      end

    reply =
      {:ok,
       %{
         stored_events: stored_events,
         effects: created_effects,
         projection: primary_projection,
         receipt: receipt
       }}

    {reply, next_state}
  end
end
