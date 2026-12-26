defmodule T3CodeWeb.CommandOutputHub do
  @moduledoc """
  Bounded per-item streaming command output hub mirroring `CommandOutputHub.ts`.

  Maintains monotonic per-`(thread_id, item_id)` sequences starting at `1`,
  evicts oldest buffered chunks beyond `:max_bytes_per_item` (default `65_536`),
  atomically returns catch-up frames on `subscribe/4`, and cleans up dead
  subscribers on `:DOWN`.
  """

  use GenServer

  @default_max_bytes_per_item 65_536

  defstruct max_bytes_per_item: @default_max_bytes_per_item,
            streams: %{},
            subscribers: %{},
            monitors: %{}

  @type frame :: %{
          required(:type) => String.t(),
          required(:threadId) => String.t(),
          required(:itemId) => String.t(),
          required(:seq) => pos_integer(),
          required(:chunk) => String.t(),
          required(:done) => boolean(),
          optional(:exitCode) => integer() | nil
        }

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, init_opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, init_opts, if(name, do: [name: name], else: []))
  end

  @spec append(GenServer.server(), String.t(), String.t(), String.t()) :: {:ok, frame()}
  def append(hub, thread_id, item_id, chunk)
      when is_binary(thread_id) and is_binary(item_id) and is_binary(chunk) do
    GenServer.call(hub, {:append, thread_id, item_id, chunk})
  end

  @spec complete(GenServer.server(), String.t(), String.t(), integer() | nil) :: {:ok, frame()}
  def complete(hub, thread_id, item_id, exit_code \\ nil)
      when is_binary(thread_id) and is_binary(item_id) do
    GenServer.call(hub, {:complete, thread_id, item_id, exit_code})
  end

  @spec snapshot(GenServer.server(), String.t(), String.t(), keyword()) :: [frame()]
  def snapshot(hub, thread_id, item_id, opts \\ [])
      when is_binary(thread_id) and is_binary(item_id) do
    after_seq = Keyword.get(opts, :after_seq, 0)
    GenServer.call(hub, {:snapshot, thread_id, item_id, after_seq})
  end

  @spec subscribe(GenServer.server(), String.t(), String.t(), keyword()) :: {:ok, [frame()]}
  def subscribe(hub, thread_id, item_id, opts \\ [])
      when is_binary(thread_id) and is_binary(item_id) do
    after_seq = Keyword.get(opts, :after_seq, 0)
    GenServer.call(hub, {:subscribe, self(), thread_id, item_id, after_seq})
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    max_bytes = Keyword.get(opts, :max_bytes_per_item, @default_max_bytes_per_item)

    pubsub =
      case {Keyword.get(opts, :pubsub), Keyword.get(opts, :runtime)} do
        {p, _} when is_atom(p) and not is_nil(p) -> p
        {_, %{pubsub: p}} when is_atom(p) and not is_nil(p) -> p
        _ -> nil
      end

    if is_atom(pubsub) and not is_nil(pubsub) do
      {:ok, _} = Registry.register(pubsub, :all, :command_output_hub)
    end

    {:ok, %__MODULE__{max_bytes_per_item: max_bytes}}
  end

  @impl true
  def handle_call({:append, thread_id, item_id, chunk}, _from, state) do
    {frame, next_state} = do_append(state, thread_id, item_id, chunk)
    {:reply, {:ok, frame}, next_state}
  end

  def handle_call({:complete, thread_id, item_id, exit_code}, _from, state) do
    {frame, next_state} = do_complete(state, thread_id, item_id, exit_code)
    {:reply, {:ok, frame}, next_state}
  end

  def handle_call({:snapshot, thread_id, item_id, after_seq}, _from, state) do
    frames = frames_after(state, {thread_id, item_id}, after_seq)
    {:reply, frames, state}
  end

  def handle_call({:subscribe, pid, thread_id, item_id, after_seq}, _from, state) do
    key = {thread_id, item_id}
    state = ensure_subscribed(state, key, pid)
    frames = frames_after(state, key, after_seq)
    {:reply, {:ok, frames}, state}
  end

  @impl true
  def handle_info(
        {:t3_command_output_delta, %{thread_id: thread_id, item_id: item_id} = delta},
        state
      )
      when is_binary(thread_id) and is_binary(item_id) do
    chunk = Map.get(delta, :chunk, "")

    state =
      if is_binary(chunk) and chunk != "" do
        {_frame, next_state} = do_append(state, thread_id, item_id, chunk)
        next_state
      else
        state
      end

    state =
      if Map.get(delta, :done, false) == true do
        {_frame, next_state} = do_complete(state, thread_id, item_id, Map.get(delta, :exit_code))
        next_state
      else
        state
      end

    {:noreply, state}
  end

  def handle_info({:t3_command_output_delta, _malformed}, state), do: {:noreply, state}

  def handle_info({:DOWN, ref, :process, pid, _reason}, state) do
    case Map.pop(state.monitors, pid) do
      {nil, _monitors} ->
        {:noreply, state}

      {%{ref: ^ref, keys: keys}, monitors} ->
        subscribers =
          Enum.reduce(keys, state.subscribers, fn key, acc ->
            case Map.get(acc, key) do
              nil ->
                acc

              pids ->
                remaining = MapSet.delete(pids, pid)

                if MapSet.size(remaining) == 0,
                  do: Map.delete(acc, key),
                  else: Map.put(acc, key, remaining)
            end
          end)

        {:noreply, %{state | monitors: monitors, subscribers: subscribers}}

      {other, monitors} ->
        {:noreply, %{state | monitors: Map.put(monitors, pid, other)}}
    end
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp do_append(state, thread_id, item_id, chunk) do
    key = {thread_id, item_id}
    stream = Map.get(state.streams, key, %{next_seq: 1, total_bytes: 0, frames: []})
    seq = stream.next_seq

    frame = %{
      type: "command.output",
      threadId: thread_id,
      itemId: item_id,
      seq: seq,
      chunk: chunk,
      done: false
    }

    updated_stream = append_bounded(stream, frame, state.max_bytes_per_item)
    next_state = %{state | streams: Map.put(state.streams, key, updated_stream)}
    broadcast(next_state, key, frame)
    {frame, next_state}
  end

  defp do_complete(state, thread_id, item_id, exit_code) do
    key = {thread_id, item_id}
    stream = Map.get(state.streams, key, %{next_seq: 1, total_bytes: 0, frames: []})
    seq = stream.next_seq

    frame = %{
      type: "command.output",
      threadId: thread_id,
      itemId: item_id,
      seq: seq,
      chunk: "",
      done: true,
      exitCode: exit_code
    }

    updated_stream = %{
      next_seq: seq + 1,
      total_bytes: stream.total_bytes,
      frames: stream.frames ++ [frame]
    }

    next_state = %{state | streams: Map.put(state.streams, key, updated_stream)}
    broadcast(next_state, key, frame)
    {frame, next_state}
  end

  defp append_bounded(stream, frame, max_bytes) do
    chunk_bytes = byte_size(frame.chunk)
    frames = stream.frames ++ [frame]
    total_bytes = stream.total_bytes + chunk_bytes
    {trimmed_frames, trimmed_bytes} = evict_excess(frames, total_bytes, max_bytes)

    %{
      next_seq: stream.next_seq + 1,
      total_bytes: trimmed_bytes,
      frames: trimmed_frames
    }
  end

  defp evict_excess([], total_bytes, _max_bytes), do: {[], total_bytes}

  defp evict_excess([oldest | rest] = frames, total_bytes, max_bytes) do
    if total_bytes > max_bytes do
      evict_excess(rest, total_bytes - byte_size(oldest.chunk), max_bytes)
    else
      {frames, total_bytes}
    end
  end

  defp frames_after(state, key, after_seq) do
    case Map.get(state.streams, key) do
      nil -> []
      %{frames: frames} -> Enum.filter(frames, &(&1.seq > after_seq))
    end
  end

  defp ensure_subscribed(state, key, pid) do
    subscribers =
      Map.update(state.subscribers, key, MapSet.new([pid]), &MapSet.put(&1, pid))

    monitors =
      case Map.get(state.monitors, pid) do
        nil ->
          ref = Process.monitor(pid)
          Map.put(state.monitors, pid, %{ref: ref, keys: MapSet.new([key])})

        entry ->
          Map.put(state.monitors, pid, %{entry | keys: MapSet.put(entry.keys, key)})
      end

    %{state | subscribers: subscribers, monitors: monitors}
  end

  defp broadcast(state, key, frame) do
    case Map.get(state.subscribers, key) do
      nil ->
        :ok

      pids ->
        Enum.each(pids, fn pid ->
          send(pid, {:t3_command_output, frame})
        end)
    end
  end
end
