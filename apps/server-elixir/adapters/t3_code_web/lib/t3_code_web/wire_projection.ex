defmodule T3CodeWeb.WireProjection do
  @moduledoc """
  Projects Orchestration V2 domain structs (`ThreadProjection`, `StoredEvent`,
  shell snapshots) into Option W1 camelCase wire maps compatible with Elixir
  1.18 `JSON.encode!/1`.
  """

  alias T3Code.Contracts.Domain.{
    AppThread,
    Run,
    RuntimeRequest,
    StoredEvent,
    ThreadProjection
  }

  alias T3Code.Contracts.RuntimePolicy.Redacted
  alias T3Code.Orchestration.{Runtime, Store}

  @doc """
  Builds a lightweight shell snapshot across all threads in `runtime`.
  """
  @spec shell_snapshot(Runtime.t()) :: map()
  def shell_snapshot(%Runtime{store: store}) do
    projections =
      store
      |> Store.list_projections()
      |> Enum.sort_by(& &1.thread.id)

    {archived, active} =
      Enum.split_with(projections, fn %ThreadProjection{thread: %AppThread{archived_at: at}} ->
        not is_nil(at)
      end)

    %{
      threads: Enum.map(active, &shell_thread_summary/1),
      archivedThreads: Enum.map(archived, &shell_thread_summary/1),
      generatedAt: DateTime.utc_now() |> DateTime.to_iso8601()
    }
  end

  @doc """
  Projects a full `ThreadProjection` into camelCase Option W1 wire format.
  """
  @spec thread_projection(ThreadProjection.t()) :: map()
  def thread_projection(%ThreadProjection{} = proj) do
    %{
      thread: encode_value(proj.thread),
      runs: encode_value(proj.runs),
      attempts: encode_value(proj.attempts),
      nodes: encode_value(proj.nodes),
      subagents: encode_value(proj.subagents),
      providerSessions: encode_value(proj.provider_sessions),
      providerThreads: encode_value(proj.provider_threads),
      providerTurns: encode_value(proj.provider_turns),
      contextHandoffs: encode_value(proj.context_handoffs),
      contextTransfers: encode_value(proj.context_transfers),
      messages: encode_value(proj.messages),
      plans: encode_value(proj.plans),
      turnItems: encode_value(proj.turn_items),
      checkpointScopes: encode_value(proj.checkpoint_scopes),
      checkpoints: encode_value(proj.checkpoints),
      runtimeRequests: encode_value(proj.runtime_requests),
      updatedAt: encode_value(proj.updated_at)
    }
  end

  @doc """
  Projects a committed `StoredEvent` into camelCase Option W1 wire format.
  """
  @spec stored_event(StoredEvent.t()) :: map()
  def stored_event(%StoredEvent{sequence: seq, event: ev}) do
    %{
      sequence: seq,
      event: %{
        id: ev.id,
        type: encode_atom(ev.type),
        threadId: ev.thread_id,
        runId: ev.run_id,
        providerInstanceId: ev.provider_instance_id,
        commandId: ev.command_id,
        occurredAt: encode_value(ev.occurred_at),
        payload: encode_value(ev.payload)
      }
    }
  end

  @doc """
  Recursively converts structs, maps, lists, DateTimes, atoms, and tuples into
  JSON-safe camelCase Elixir terms without creating dynamic atoms.
  """
  @spec encode_value(term()) :: term()
  def encode_value(nil), do: nil
  def encode_value(bool) when is_boolean(bool), do: bool
  def encode_value(num) when is_number(num), do: num
  def encode_value(bin) when is_binary(bin), do: bin
  def encode_value(%Redacted{}), do: "[REDACTED]"
  def encode_value(%DateTime{} = dt), do: DateTime.to_iso8601(dt)
  def encode_value(%NaiveDateTime{} = ndt), do: NaiveDateTime.to_iso8601(ndt)
  def encode_value(%Date{} = d), do: Date.to_iso8601(d)
  def encode_value(%Time{} = t), do: Time.to_iso8601(t)

  def encode_value(%RuntimeRequest{} = req) do
    req
    |> Map.from_struct()
    |> Map.put(:response_capability, encode_response_capability(req.response_capability))
    |> encode_map()
  end

  def encode_value(%ThreadProjection{} = proj), do: thread_projection(proj)
  def encode_value(%StoredEvent{} = stored), do: stored_event(stored)

  def encode_value(%MapSet{} = set) do
    set
    |> MapSet.to_list()
    |> Enum.map(&encode_value/1)
    |> Enum.sort_by(&JSON.encode!/1)
  end

  def encode_value(%_{} = struct) do
    struct
    |> Map.from_struct()
    |> encode_map()
  end

  def encode_value(map) when is_map(map), do: encode_map(map)
  def encode_value(list) when is_list(list), do: Enum.map(list, &encode_value/1)
  def encode_value(atom) when is_atom(atom), do: Atom.to_string(atom)

  def encode_value(tuple) when is_tuple(tuple) do
    tuple
    |> Tuple.to_list()
    |> Enum.map(&encode_value/1)
  end

  def encode_value(other), do: inspect(other)

  defp shell_thread_summary(%ThreadProjection{thread: %AppThread{} = thread, runs: runs}) do
    latest_run = Enum.max_by(runs, & &1.ordinal, fn -> nil end)

    %{
      id: thread.id,
      title: thread.title,
      runtimeMode: encode_atom(thread.runtime_mode),
      interactionMode: encode_atom(thread.interaction_mode),
      activeProviderInstanceId: thread.provider_instance_id,
      worktreePath: thread.worktree_path,
      deletedAt: encode_value(thread.deleted_at),
      archivedAt: encode_value(thread.archived_at),
      runCount: length(runs),
      latestRunStatus: latest_run && encode_atom(latest_run_status(latest_run))
    }
  end

  defp latest_run_status(%Run{status: status}), do: status

  defp encode_response_capability({:live, session_id, _opts}) do
    %{"kind" => "live", "providerSessionId" => session_id}
  end

  defp encode_response_capability(:message), do: %{"kind" => "message"}

  defp encode_response_capability({:not_resumable, reason}) do
    %{"kind" => "not_resumable", "reason" => reason}
  end

  defp encode_response_capability(other), do: encode_value(other)

  defp encode_map(map) do
    Map.new(map, fn {k, v} ->
      {camelize_key(k), encode_value(v)}
    end)
  end

  defp encode_atom(nil), do: nil
  defp encode_atom(atom) when is_atom(atom), do: Atom.to_string(atom)

  defp camelize_key(key) when is_atom(key), do: key |> Atom.to_string() |> camelize_string()
  defp camelize_key(key) when is_binary(key), do: camelize_string(key)
  defp camelize_key(key), do: to_string(key)

  defp camelize_string(str) do
    case String.split(str, "_", trim: true) do
      [] -> str
      [single] -> single
      [first | rest] -> first <> Enum.map_join(rest, "", &capitalize_segment/1)
    end
  end

  defp capitalize_segment(""), do: ""
  defp capitalize_segment(<<c::utf8, rest::binary>>), do: String.upcase(<<c::utf8>>) <> rest
end
