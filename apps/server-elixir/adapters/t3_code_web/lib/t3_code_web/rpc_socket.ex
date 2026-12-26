defmodule T3CodeWeb.RpcSocket do
  @moduledoc """
  Authenticated `WebSock` handler serving JSON-RPC requests and streaming
  replayed + coalesced live thread events and bounded command output frames.
  """

  @behaviour WebSock

  alias T3Code.Contracts.Domain.StoredEvent
  alias T3Code.Orchestration.{Runtime, Store}
  alias T3CodeWeb.{CommandOutputHub, RpcHandler, ThreadLiveEventCoalescer, WireProjection}

  @default_coalesce_ms 25

  defstruct runtime: nil,
            command_output_hub: nil,
            coalesce_ms: @default_coalesce_ms,
            thread_subs: %{},
            command_output_subs: %{}

  @impl true
  def init(opts) do
    state = %__MODULE__{
      runtime: Map.fetch!(opts, :runtime),
      command_output_hub: Map.fetch!(opts, :command_output_hub),
      coalesce_ms: Map.get(opts, :coalesce_ms, @default_coalesce_ms)
    }

    {:ok, state}
  end

  @impl true
  def handle_in({payload, [opcode: :text]}, state) do
    case JSON.decode(payload) do
      {:ok, %{"method" => method} = req} when is_binary(method) ->
        handle_rpc_request(req, state)

      {:ok, req} when is_map(req) ->
        push_error(Map.get(req, "id"), -32_600, "Invalid Request", state)

      {:ok, _other} ->
        push_error(nil, -32_600, "Invalid Request", state)

      {:error, _reason} ->
        push_error(nil, -32_700, "Parse error", state)
    end
  end

  def handle_in({_payload, [opcode: :binary]}, state) do
    push_error(nil, -32_600, "Binary WebSocket frames are not supported", state)
  end

  @impl true
  def handle_info(
        {:t3_event, %StoredEvent{sequence: seq, event: %{thread_id: tid}} = stored},
        state
      ) do
    case Map.get(state.thread_subs, tid) do
      nil ->
        {:ok, state}

      %{last_sequence: last_seq} when seq <= last_seq ->
        {:ok, state}

      sub ->
        {emitted, next_coalescer} = ThreadLiveEventCoalescer.push(sub.coalescer, stored)
        sub = %{sub | coalescer: next_coalescer, last_sequence: seq}
        {sub, state} = sync_coalescer_timer(tid, sub, state)

        if emitted == [] do
          {:ok, state}
        else
          frames = Enum.map(emitted, &encode_coalesced_event/1)
          {:push, frames, %{state | thread_subs: Map.put(state.thread_subs, tid, sub)}}
        end
    end
  end

  def handle_info({:flush_coalescer, tid}, state) do
    case Map.get(state.thread_subs, tid) do
      nil ->
        {:ok, state}

      sub ->
        now_ms = System.monotonic_time(:millisecond)
        {emitted, next_coalescer} = ThreadLiveEventCoalescer.flush_due(sub.coalescer, now_ms)
        sub = %{sub | coalescer: next_coalescer, timer_ref: nil}
        {sub, state} = sync_coalescer_timer(tid, sub, state)

        if emitted == [] do
          {:ok, %{state | thread_subs: Map.put(state.thread_subs, tid, sub)}}
        else
          frames = Enum.map(emitted, &encode_coalesced_event/1)
          {:push, frames, %{state | thread_subs: Map.put(state.thread_subs, tid, sub)}}
        end
    end
  end

  def handle_info({:t3_command_output, %{threadId: tid, itemId: iid, seq: seq} = frame}, state) do
    key = {tid, iid}

    case Map.get(state.command_output_subs, key) do
      nil ->
        {:ok, state}

      last_seq when seq <= last_seq ->
        {:ok, state}

      _last_seq ->
        next_subs = Map.put(state.command_output_subs, key, seq)
        {:push, [{:text, JSON.encode!(frame)}], %{state | command_output_subs: next_subs}}
    end
  end

  def handle_info(_other, state), do: {:ok, state}

  @impl true
  def terminate(_reason, state) do
    Enum.each(state.thread_subs, fn {_tid, %{timer_ref: ref}} ->
      if is_reference(ref), do: Process.cancel_timer(ref)
    end)

    :ok
  end

  # --- Request Dispatch ---

  defp handle_rpc_request(%{"method" => "orchestration.v2.subscribeThread"} = req, state) do
    id = Map.get(req, "id")
    params = Map.get(req, "params", %{})

    with true <- is_map(params) || {:error, -32_602, "Invalid params"},
         {:ok, thread_id} <-
           fetch_non_empty_string(params, ["threadId", "thread_id"], "threadId"),
         {:ok, after_seq} <- fetch_non_neg_int(params, ["afterSequence", "after_sequence"], 0),
         {:ok, state} <- ensure_thread_subscribed(state, thread_id) do
      replayed =
        Store.list_events(state.runtime.store,
          thread_id: thread_id,
          after_sequence: after_seq
        )

      max_seq =
        case List.last(replayed) do
          %StoredEvent{sequence: s} -> s
          nil -> after_seq
        end

      sub = Map.fetch!(state.thread_subs, thread_id)
      next_sub = %{sub | last_sequence: max(sub.last_sequence, max_seq)}
      next_state = %{state | thread_subs: Map.put(state.thread_subs, thread_id, next_sub)}

      ack_frame =
        {:text,
         JSON.encode!(%{
           id: id,
           result: %{
             threadId: thread_id,
             replayedCount: length(replayed),
             lastSequence: max_seq
           }
         })}

      replay_frames =
        Enum.map(replayed, fn %StoredEvent{sequence: seq} = stored ->
          encode_coalesced_event(%{
            stored_event: stored,
            firstSequence: seq,
            lastSequence: seq,
            coalescedCount: 1
          })
        end)

      {:push, [ack_frame | replay_frames], next_state}
    else
      {:error, code, message} -> push_error(id, code, message, state)
    end
  end

  defp handle_rpc_request(%{"method" => "orchestration.v2.subscribeCommandOutput"} = req, state) do
    id = Map.get(req, "id")
    params = Map.get(req, "params", %{})

    with true <- is_map(params) || {:error, -32_602, "Invalid params"},
         {:ok, thread_id} <-
           fetch_non_empty_string(params, ["threadId", "thread_id"], "threadId"),
         {:ok, item_id} <- fetch_non_empty_string(params, ["itemId", "item_id"], "itemId"),
         {:ok, after_seq} <- fetch_non_neg_int(params, ["afterSeq", "after_seq"], 0),
         {:ok, catch_up} <-
           CommandOutputHub.subscribe(state.command_output_hub, thread_id, item_id,
             after_seq: after_seq
           ) do
      last_seq =
        case List.last(catch_up) do
          %{seq: s} -> s
          nil -> after_seq
        end

      key = {thread_id, item_id}
      prev_seq = Map.get(state.command_output_subs, key, 0)
      next_subs = Map.put(state.command_output_subs, key, max(prev_seq, last_seq))

      ack_frame =
        {:text,
         JSON.encode!(%{
           id: id,
           result: %{
             threadId: thread_id,
             itemId: item_id,
             replayedCount: length(catch_up),
             lastSeq: last_seq
           }
         })}

      replay_frames = Enum.map(catch_up, fn frame -> {:text, JSON.encode!(frame)} end)
      {:push, [ack_frame | replay_frames], %{state | command_output_subs: next_subs}}
    else
      {:error, code, message} -> push_error(id, code, message, state)
    end
  end

  defp handle_rpc_request(%{"method" => method} = req, state) do
    id = Map.get(req, "id")
    params = Map.get(req, "params", %{})
    ctx = %{runtime: state.runtime, command_output_hub: state.command_output_hub}

    envelope =
      case RpcHandler.dispatch_sync(ctx, method, params) do
        {:ok, result} -> %{id: id, result: result}
        {:error, error} -> %{id: id, error: error}
      end

    {:push, [{:text, JSON.encode!(envelope)}], state}
  end

  # --- Helpers ---

  defp ensure_thread_subscribed(state, thread_id) do
    if Map.has_key?(state.thread_subs, thread_id) do
      {:ok, state}
    else
      case Runtime.subscribe(state.runtime, thread_id) do
        {:ok, _pid} ->
          sub = %{
            coalescer: ThreadLiveEventCoalescer.new(window_ms: state.coalesce_ms),
            timer_ref: nil,
            last_sequence: 0
          }

          {:ok, %{state | thread_subs: Map.put(state.thread_subs, thread_id, sub)}}

        {:error, reason} ->
          {:error, -32_000, "Failed to subscribe: #{inspect(reason)}"}
      end
    end
  end

  defp sync_coalescer_timer(tid, sub, state) do
    cond do
      is_nil(sub.coalescer.pending) and is_reference(sub.timer_ref) ->
        Process.cancel_timer(sub.timer_ref)
        sub = %{sub | timer_ref: nil}
        {sub, %{state | thread_subs: Map.put(state.thread_subs, tid, sub)}}

      not is_nil(sub.coalescer.pending) and is_nil(sub.timer_ref) ->
        elapsed = System.monotonic_time(:millisecond) - sub.coalescer.pending.opened_at_ms
        delay = max(1, sub.coalescer.window_ms - elapsed)
        ref = Process.send_after(self(), {:flush_coalescer, tid}, delay)
        sub = %{sub | timer_ref: ref}
        {sub, %{state | thread_subs: Map.put(state.thread_subs, tid, sub)}}

      true ->
        {sub, %{state | thread_subs: Map.put(state.thread_subs, tid, sub)}}
    end
  end

  defp encode_coalesced_event(%{
         stored_event: %StoredEvent{} = stored,
         firstSequence: first_seq,
         lastSequence: last_seq,
         coalescedCount: count
       }) do
    wire = WireProjection.stored_event(stored)

    payload = %{
      type: "orchestration.event",
      threadId: stored.event.thread_id,
      sequence: wire.sequence,
      firstSequence: first_seq,
      lastSequence: last_seq,
      coalescedCount: count,
      event: wire.event
    }

    {:text, JSON.encode!(payload)}
  end

  defp push_error(id, code, message, state) do
    envelope = %{id: id, error: %{code: code, message: message}}
    {:push, [{:text, JSON.encode!(envelope)}], state}
  end

  defp fetch_non_empty_string(map, keys, label) do
    value = Enum.find_value(keys, &Map.get(map, &1))

    if is_binary(value) and byte_size(value) > 0 do
      {:ok, value}
    else
      {:error, -32_602, "Invalid params: #{label} must be a non-empty string"}
    end
  end

  defp fetch_non_neg_int(map, keys, default) do
    case Enum.find_value(keys, :missing, fn k ->
           if Map.has_key?(map, k), do: Map.get(map, k), else: nil
         end) do
      :missing ->
        {:ok, default}

      nil ->
        {:ok, default}

      val when is_integer(val) and val >= 0 ->
        {:ok, val}

      _other ->
        {:error, -32_602, "Invalid params: sequence must be a non-negative integer"}
    end
  end
end
