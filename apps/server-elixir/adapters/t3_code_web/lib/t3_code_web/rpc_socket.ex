defmodule T3CodeWeb.RpcSocket do
  @moduledoc """
  Authenticated `WebSock` handler serving JSON-RPC requests and streaming
  replayed + coalesced live thread events and bounded command output frames.
  """

  @behaviour WebSock

  alias T3Code.Contracts.Domain.StoredEvent
  alias T3Code.Orchestration.{Runtime, Store}

  alias T3CodeWeb.{
    CommandOutputHub,
    EffectRpc,
    RpcHandler,
    ThreadLiveEventCoalescer,
    UpstreamCompat,
    WireProjection
  }

  @default_coalesce_ms 25

  defstruct runtime: nil,
            command_output_hub: nil,
            project_registry: nil,
            server_meta: %{},
            coalesce_ms: @default_coalesce_ms,
            thread_subs: %{},
            command_output_subs: %{},
            effect_streams: %{},
            all_subscribed?: false

  @impl true
  def init(opts) do
    state = %__MODULE__{
      runtime: Map.fetch!(opts, :runtime),
      command_output_hub: Map.fetch!(opts, :command_output_hub),
      project_registry: Map.get(opts, :project_registry),
      server_meta: Map.get(opts, :server_meta, %{}),
      coalesce_ms: Map.get(opts, :coalesce_ms, @default_coalesce_ms)
    }

    {:ok, state}
  end

  @impl true
  def handle_in({payload, [opcode: :text]}, state) do
    case JSON.decode(payload) do
      {:ok, frames} when is_list(frames) ->
        dispatch_frame_list(frames, state)

      {:ok, %{"_tag" => tag} = frame} when is_binary(tag) ->
        handle_effect_rpc_frame(tag, frame, state)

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
    {w1_frames, state} =
      case Map.get(state.thread_subs, tid) do
        nil ->
          {[], state}

        %{last_sequence: last_seq} when seq <= last_seq ->
          {[], state}

        sub ->
          {emitted, next_coalescer} = ThreadLiveEventCoalescer.push(sub.coalescer, stored)
          sub = %{sub | coalescer: next_coalescer, last_sequence: seq}
          {sub, state} = sync_coalescer_timer(tid, sub, state)

          if emitted == [] do
            {[], state}
          else
            frames = Enum.map(emitted, &encode_coalesced_event/1)
            {frames, %{state | thread_subs: Map.put(state.thread_subs, tid, sub)}}
          end
      end

    {effect_frames, state} = fanout_effect_event(stored, state)

    case w1_frames ++ effect_frames do
      [] -> {:ok, state}
      frames -> {:push, frames, state}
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

    {w1_frames, next_subs} =
      case Map.get(state.command_output_subs, key) do
        nil ->
          {[], state.command_output_subs}

        last_seq when seq <= last_seq ->
          {[], state.command_output_subs}

        _last_seq ->
          {[{:text, JSON.encode!(frame)}], Map.put(state.command_output_subs, key, seq)}
      end

    {effect_frames, next_effect_streams} = fanout_effect_command_output(frame, state)
    next_state = %{state | command_output_subs: next_subs, effect_streams: next_effect_streams}

    case w1_frames ++ effect_frames do
      [] -> {:ok, next_state}
      frames -> {:push, frames, next_state}
    end
  end

  def handle_info({:t3_delegated_cohort_event, %{cohort_id: _cid} = ev}, state) do
    parent_tid = get_in(ev, [:payload, :parent_thread_id])

    if is_binary(parent_tid) and Map.has_key?(state.thread_subs, parent_tid) do
      frame =
        {:text,
         JSON.encode!(%{
           type: "delegated_task.event",
           parentThreadId: parent_tid,
           event: WireProjection.encode_value(ev)
         })}

      {:push, [frame], state}
    else
      {:ok, state}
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

  # --- Effect RPC JSON Protocol (Upstream v0.1.17) ---

  defp handle_effect_rpc_frame("Ping", _frame, state) do
    {:push, [{:text, JSON.encode!(EffectRpc.pong())}], state}
  end

  defp handle_effect_rpc_frame("Ack", _frame, state) do
    {:ok, state}
  end

  defp handle_effect_rpc_frame("Interrupt", frame, state) do
    req_id = Map.get(frame, "requestId") || Map.get(frame, "id")
    {:ok, %{state | effect_streams: Map.delete(state.effect_streams, req_id)}}
  end

  defp handle_effect_rpc_frame("Request", %{"id" => req_id, "tag" => tag} = frame, state)
       when is_binary(tag) do
    payload =
      case Map.get(frame, "payload") do
        p when is_map(p) -> p
        _ -> %{}
      end

    handle_effect_rpc_request(req_id, tag, payload, state)
  end

  defp handle_effect_rpc_frame(_other, frame, state) do
    req_id = Map.get(frame, "id") || Map.get(frame, "requestId")
    err = EffectRpc.exit_failure(req_id, "InvalidRequestError", "Invalid Effect RPC frame")
    {:push, [{:text, JSON.encode!(err)}], state}
  end

  defp handle_effect_rpc_request(req_id, "subscribeServerLifecycle", _payload, state) do
    values = UpstreamCompat.lifecycle_welcome_and_ready(state.server_meta)
    streams = Map.put(state.effect_streams, req_id, %{kind: :lifecycle})
    frame = EffectRpc.chunk(req_id, values)
    {:push, [{:text, JSON.encode!(frame)}], %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeServerConfig", _payload, state) do
    snapshot = %{
      version: 1,
      type: "snapshot",
      config: UpstreamCompat.server_config(state.runtime, state.server_meta)
    }

    streams = Map.put(state.effect_streams, req_id, %{kind: :config})
    frame = EffectRpc.chunk(req_id, [snapshot])
    {:push, [{:text, JSON.encode!(frame)}], %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeAuthAccess", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :auth_access})
    frame = EffectRpc.chunk(req_id, [UpstreamCompat.auth_access_snapshot()])
    {:push, [{:text, JSON.encode!(frame)}], %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeProjectClones", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :project_clones})
    frame = EffectRpc.chunk(req_id, [[]])
    {:push, [{:text, JSON.encode!(frame)}], %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeTerminalMetadata", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :terminal_metadata})
    frame = EffectRpc.chunk(req_id, [%{type: "snapshot", terminals: []}])
    {:push, [{:text, JSON.encode!(frame)}], %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeVcsStatus", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :vcs_status})

    snapshot = %{
      _tag: "snapshot",
      local: %{
        isRepo: false,
        hasPrimaryRemote: false,
        isDefaultRef: true,
        refName: nil,
        hasWorkingTreeChanges: false,
        workingTree: %{
          files: [],
          insertions: 0,
          deletions: 0
        }
      },
      remote: nil
    }

    frame = EffectRpc.chunk(req_id, [snapshot])
    {:push, [{:text, JSON.encode!(frame)}], %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeVcsBranch", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :vcs_branch})
    {:ok, %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeWorktreeSetup", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :worktree_setup})
    {:ok, %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribePreviewEvents", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :preview_events})
    {:ok, %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeDiscoveredLocalServers", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :discovered_servers})
    {:ok, %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "subscribeResourceTelemetry", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :resource_telemetry})
    {:ok, %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "scheduledTasks.subscribe", _payload, state) do
    streams = Map.put(state.effect_streams, req_id, %{kind: :scheduled_tasks})
    frame = EffectRpc.chunk(req_id, [%{tasks: []}])
    {:push, [{:text, JSON.encode!(frame)}], %{state | effect_streams: streams}}
  end

  defp handle_effect_rpc_request(req_id, "orchestration.subscribeShell", payload, state) do
    with {:ok, state} <- ensure_all_subscribed(state) do
      after_seq = Map.get(payload, "afterSequence")

      {values, last_seq} =
        if is_integer(after_seq) and after_seq > 0 do
          replayed =
            Store.list_events(state.runtime.store, after_sequence: after_seq)
            |> Enum.map(&UpstreamCompat.shell_stream_event(&1, state.runtime))

          max_seq =
            case List.last(replayed) do
              %{sequence: s} -> s
              _ -> after_seq
            end

          {replayed ++ [%{kind: "synchronized", throughSequence: max_seq}], max_seq}
        else
          snap = UpstreamCompat.shell_snapshot(state.runtime, state.project_registry)

          {[
             %{kind: "snapshot", snapshot: snap},
             %{kind: "synchronized", throughSequence: snap.snapshotSequence}
           ], snap.snapshotSequence}
        end

      sub = %{kind: :shell, last_sequence: last_seq}
      frame = EffectRpc.chunk(req_id, values)

      {:push, [{:text, JSON.encode!(frame)}],
       %{state | effect_streams: Map.put(state.effect_streams, req_id, sub)}}
    else
      {:error, message} ->
        err = EffectRpc.exit_failure(req_id, "OrchestrationV2GetShellSnapshotError", message)
        {:push, [{:text, JSON.encode!(err)}], state}
    end
  end

  defp handle_effect_rpc_request(req_id, "orchestration.subscribeThread", payload, state) do
    thread_id = Map.get(payload, "threadId") || Map.get(payload, "thread_id")
    after_seq = Map.get(payload, "afterSequence")

    with true <- is_binary(thread_id) and thread_id != "",
         {:ok, state} <- ensure_all_subscribed(state) do
      {values, last_seq} =
        if is_integer(after_seq) and after_seq > 0 do
          replayed =
            Store.list_events(state.runtime.store,
              thread_id: thread_id,
              after_sequence: after_seq
            )

          case {replayed, UpstreamCompat.thread_detail_snapshot(state.runtime, thread_id)} do
            {[], _} ->
              {[%{kind: "synchronized"}], after_seq}

            {_events, {:ok, %{snapshotSequence: seq, projection: proj}}} ->
              {[
                 %{kind: "snapshot", snapshotSequence: seq, projection: proj},
                 %{kind: "synchronized"}
               ], max(after_seq, seq)}

            {_events, :not_found} ->
              {[%{kind: "synchronized"}], after_seq}
          end
        else
          case UpstreamCompat.thread_detail_snapshot(state.runtime, thread_id) do
            {:ok, %{snapshotSequence: seq, projection: proj}} ->
              {[
                 %{kind: "snapshot", snapshotSequence: seq, projection: proj},
                 %{kind: "synchronized"}
               ], seq}

            :not_found ->
              {[%{kind: "synchronized"}], 0}
          end
        end

      sub = %{kind: :thread, thread_id: thread_id, last_sequence: last_seq}
      frame = EffectRpc.chunk(req_id, values)

      {:push, [{:text, JSON.encode!(frame)}],
       %{state | effect_streams: Map.put(state.effect_streams, req_id, sub)}}
    else
      _ ->
        err =
          EffectRpc.exit_failure(
            req_id,
            "OrchestrationV2GetThreadProjectionError",
            "threadId is required"
          )

        {:push, [{:text, JSON.encode!(err)}], state}
    end
  end

  defp handle_effect_rpc_request(req_id, "orchestration.subscribeCommandOutput", payload, state) do
    thread_id = Map.get(payload, "threadId") || Map.get(payload, "thread_id")
    item_id = Map.get(payload, "itemId") || Map.get(payload, "item_id")

    if is_binary(thread_id) and thread_id != "" and is_binary(item_id) and item_id != "" do
      {:ok, catch_up} =
        CommandOutputHub.subscribe(state.command_output_hub, thread_id, item_id, after_seq: 0)

      last_seq =
        case List.last(catch_up) do
          %{seq: s} -> s
          nil -> 0
        end

      running? =
        case List.last(catch_up) do
          %{done: true} -> false
          _ -> true
        end

      combined_text = Enum.map_join(catch_up, "", &Map.get(&1, :chunk, ""))

      initial = %{
        kind: "replace",
        text: combined_text,
        truncated: false,
        running: running?
      }

      sub = %{kind: :command_output, thread_id: thread_id, item_id: item_id, last_seq: last_seq}
      frame = EffectRpc.chunk(req_id, [initial])

      {:push, [{:text, JSON.encode!(frame)}],
       %{state | effect_streams: Map.put(state.effect_streams, req_id, sub)}}
    else
      err =
        EffectRpc.exit_failure(
          req_id,
          "OrchestrationV2CommandOutputError",
          "threadId and itemId are required"
        )

      {:push, [{:text, JSON.encode!(err)}], state}
    end
  end

  defp handle_effect_rpc_request(req_id, tag, payload, state) do
    ctx = %{
      runtime: state.runtime,
      command_output_hub: state.command_output_hub,
      project_registry: state.project_registry,
      server_meta: state.server_meta
    }

    envelope =
      case EffectRpc.dispatch_unary(ctx, tag, payload) do
        {:ok, value} ->
          EffectRpc.exit_success(req_id, value)

        {:error, "OrchestrationV2DispatchCommandError" = err_tag, msg} ->
          raw_cmd =
            case Map.get(payload, "command") do
              cmd when is_map(cmd) -> cmd
              _ -> payload
            end

          extra = %{
            "commandId" => Map.get(raw_cmd, "commandId") || Map.get(raw_cmd, "command_id") || "",
            "commandType" => Map.get(raw_cmd, "type") || "unknown"
          }

          EffectRpc.exit_failure(req_id, err_tag, msg, extra)

        {:error, err_tag, msg} ->
          EffectRpc.exit_failure(req_id, err_tag, msg)
      end

    {:push, [{:text, JSON.encode!(envelope)}], state}
  end

  defp dispatch_frame_list(frames, state) do
    {all_out, final_state} =
      Enum.reduce(frames, {[], state}, fn
        %{"_tag" => tag} = frame, {out, st} when is_binary(tag) ->
          case handle_effect_rpc_frame(tag, frame, st) do
            {:push, pushed, next_st} -> {out ++ pushed, next_st}
            {:ok, next_st} -> {out, next_st}
          end

        %{"method" => method} = req, {out, st} when is_binary(method) ->
          case handle_rpc_request(req, st) do
            {:push, pushed, next_st} -> {out ++ pushed, next_st}
            {:ok, next_st} -> {out, next_st}
          end

        _other, acc ->
          acc
      end)

    case all_out do
      [] -> {:ok, final_state}
      out -> {:push, out, final_state}
    end
  end

  defp ensure_all_subscribed(%{all_subscribed?: true} = state), do: {:ok, state}

  defp ensure_all_subscribed(state) do
    case Runtime.subscribe(state.runtime, :all) do
      {:ok, _pid} -> {:ok, %{state | all_subscribed?: true}}
      {:error, reason} -> {:error, inspect(reason)}
    end
  end

  defp fanout_effect_event(%StoredEvent{sequence: seq, event: %{thread_id: tid}} = stored, state) do
    Enum.reduce(state.effect_streams, {[], state.effect_streams}, fn
      {req_id, %{kind: :shell, last_sequence: last_seq} = sub}, {frames, streams}
      when seq > last_seq ->
        item = UpstreamCompat.shell_stream_event(stored, state.runtime)
        frame = {:text, JSON.encode!(EffectRpc.chunk(req_id, [item]))}
        {frames ++ [frame], Map.put(streams, req_id, %{sub | last_sequence: seq})}

      {req_id, %{kind: :thread, thread_id: ^tid, last_sequence: last_seq} = sub},
      {frames, streams}
      when seq > last_seq ->
        case Runtime.get_projection(state.runtime, tid) do
          nil ->
            {frames, Map.put(streams, req_id, %{sub | last_sequence: seq})}

          proj ->
            item = %{
              kind: "snapshot",
              snapshotSequence: seq,
              projection: UpstreamCompat.thread_projection(proj)
            }

            frame = {:text, JSON.encode!(EffectRpc.chunk(req_id, [item]))}
            {frames ++ [frame], Map.put(streams, req_id, %{sub | last_sequence: seq})}
        end

      _entry, acc ->
        acc
    end)
    |> then(fn {frames, next_streams} ->
      {frames, %{state | effect_streams: next_streams}}
    end)
  end

  defp fanout_effect_command_output(%{threadId: tid, itemId: iid, seq: seq} = frame, state) do
    Enum.reduce(state.effect_streams, {[], state.effect_streams}, fn
      {req_id, %{kind: :command_output, thread_id: ^tid, item_id: ^iid, last_seq: last_seq} = sub},
      {frames, streams}
      when seq > last_seq ->
        item = UpstreamCompat.command_output_frame_to_upstream(frame, "append")
        encoded = {:text, JSON.encode!(EffectRpc.chunk(req_id, [item]))}
        {frames ++ [encoded], Map.put(streams, req_id, %{sub | last_seq: seq})}

      _entry, acc ->
        acc
    end)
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
