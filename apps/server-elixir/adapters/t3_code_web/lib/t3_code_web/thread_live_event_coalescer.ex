defmodule T3CodeWeb.ThreadLiveEventCoalescer do
  @moduledoc """
  Pure stateful coalescer for live thread `StoredEvent` streams mirroring
  `ThreadLiveEventCoalescer.ts`.

  Consecutive streaming delta events for the same `(thread_id, type, entity_id)`
  within `window_ms` are merged while preserving strict monotonic ordering:
  - Any structural/terminal event immediately flushes buffered deltas first.
  - Different entity keys or expired windows flush buffered deltas first.
  - Emitted batches record `firstSequence`, `lastSequence`, and `coalescedCount`.
  """

  alias T3Code.Contracts.Domain.{ConversationMessage, DomainEvent, StoredEvent, TurnItem}

  @default_window_ms 50

  defstruct window_ms: @default_window_ms, pending: nil

  @type pending_batch :: %{
          key: {String.t(), atom(), String.t()},
          stored_event: StoredEvent.t(),
          first_sequence: pos_integer(),
          last_sequence: pos_integer(),
          coalesced_count: pos_integer(),
          opened_at_ms: integer()
        }

  @type emitted_event :: %{
          stored_event: StoredEvent.t(),
          firstSequence: pos_integer(),
          lastSequence: pos_integer(),
          coalescedCount: pos_integer()
        }

  @type t :: %__MODULE__{
          window_ms: non_neg_integer(),
          pending: pending_batch() | nil
        }

  @doc """
  Creates a new coalescer. Options:
  - `:window_ms` - coalescing window in milliseconds (default: `50`)
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    window_ms = Keyword.get(opts, :window_ms, @default_window_ms)
    %__MODULE__{window_ms: window_ms, pending: nil}
  end

  @doc """
  Pushes a committed `StoredEvent` into the coalescer using the current
  monotonic timestamp (or explicit `now_ms` in `push/3`).
  Returns `{emitted_batches, updated_coalescer}`.
  """
  @spec push(t(), StoredEvent.t(), integer()) :: {[emitted_event()], t()}
  def push(%__MODULE__{} = state, %StoredEvent{} = stored, now_ms \\ now_ms()) do
    {expired, state} = flush_due(state, now_ms)

    case coalescing_key(stored) do
      {:coalescable, key} ->
        case state.pending do
          %{key: ^key} = pending ->
            updated_pending = %{
              pending
              | stored_event: stored,
                last_sequence: stored.sequence,
                coalesced_count: pending.coalesced_count + 1
            }

            {expired, %{state | pending: updated_pending}}

          _other ->
            {flushed, state} = flush(state)

            new_pending = %{
              key: key,
              stored_event: stored,
              first_sequence: stored.sequence,
              last_sequence: stored.sequence,
              coalesced_count: 1,
              opened_at_ms: now_ms
            }

            {expired ++ flushed, %{state | pending: new_pending}}
        end

      :non_coalescable ->
        {flushed, state} = flush(state)
        {expired ++ flushed ++ [single_emitted(stored)], state}
    end
  end

  @doc """
  Flushes any buffered delta immediately.
  """
  @spec flush(t()) :: {[emitted_event()], t()}
  def flush(%__MODULE__{pending: nil} = state), do: {[], state}

  def flush(%__MODULE__{pending: pending} = state) do
    {[to_emitted(pending)], %{state | pending: nil}}
  end

  @doc """
  Flushes the buffered delta if its window has elapsed by `now_ms`.
  """
  @spec flush_due(t(), integer()) :: {[emitted_event()], t()}
  def flush_due(state, now_ms \\ now_ms())
  def flush_due(%__MODULE__{pending: nil} = state, _now_ms), do: {[], state}

  def flush_due(%__MODULE__{pending: pending, window_ms: window_ms} = state, now_ms) do
    if now_ms - pending.opened_at_ms >= window_ms do
      flush(state)
    else
      {[], state}
    end
  end

  defp coalescing_key(%StoredEvent{
         event: %DomainEvent{
           type: :"message.updated",
           thread_id: thread_id,
           payload: %ConversationMessage{id: id, streaming: true}
         }
       })
       when is_binary(id) do
    {:coalescable, {thread_id, :"message.updated", id}}
  end

  defp coalescing_key(%StoredEvent{
         event: %DomainEvent{
           type: :"message.updated",
           thread_id: thread_id,
           payload: %{id: id, streaming: true}
         }
       })
       when is_binary(id) do
    {:coalescable, {thread_id, :"message.updated", id}}
  end

  defp coalescing_key(%StoredEvent{
         event: %DomainEvent{
           type: :"turn-item.updated",
           thread_id: thread_id,
           payload: %TurnItem{id: id, status: :running}
         }
       })
       when is_binary(id) do
    {:coalescable, {thread_id, :"turn-item.updated", id}}
  end

  defp coalescing_key(%StoredEvent{
         event: %DomainEvent{
           type: :"turn-item.updated",
           thread_id: thread_id,
           payload: %{id: id, status: :running}
         }
       })
       when is_binary(id) do
    {:coalescable, {thread_id, :"turn-item.updated", id}}
  end

  defp coalescing_key(%StoredEvent{}), do: :non_coalescable

  defp single_emitted(%StoredEvent{sequence: seq} = stored) do
    %{
      stored_event: stored,
      firstSequence: seq,
      lastSequence: seq,
      coalescedCount: 1
    }
  end

  defp to_emitted(pending) do
    %{
      stored_event: pending.stored_event,
      firstSequence: pending.first_sequence,
      lastSequence: pending.last_sequence,
      coalescedCount: pending.coalesced_count
    }
  end

  defp now_ms, do: System.monotonic_time(:millisecond)
end
