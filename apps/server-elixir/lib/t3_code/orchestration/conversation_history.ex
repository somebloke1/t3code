defmodule T3Code.Orchestration.ConversationHistory do
  @moduledoc """
  Pure conversation history, context boundary, and fork-lineage inheritance
  resolver mirroring `contextBoundary.ts` and `ContextHandoffService.ts`
  (`readOwnHistoryItems`, `readInheritedHandoffItems`, `readForkHistoryItems`)
  in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain.{ProviderThread, Run, ThreadProjection}

  @type message_entry :: %{
          role: :user | :assistant,
          text: String.t(),
          message_id: String.t()
        }

  @type history_entry :: %{
          run_ordinal: non_neg_integer(),
          messages: [message_entry()]
        }

  @type projection_lookup :: (String.t() -> ThreadProjection.t() | nil) | map()

  @doc """
  Returns the ordinal of the latest started, non-rolled-back `fresh_context: true`
  run in `proj` (optionally bounded by `:through_run_ordinal`), or `0` when no
  fresh-context reset applies.
  Mirrors `contextBoundaryOrdinal` in `contextBoundary.ts` (T3 Code v0.1.17).
  """
  @spec context_boundary_ordinal(ThreadProjection.t(), keyword()) :: non_neg_integer()
  def context_boundary_ordinal(%ThreadProjection{runs: runs}, opts \\ []) do
    through_ordinal = Keyword.get(opts, :through_run_ordinal)

    Enum.reduce(runs, 0, fn %Run{} = run, boundary ->
      cancelled_before_start? = run.status == :cancelled and is_nil(run.started_at)
      within_bound? = is_nil(through_ordinal) or run.ordinal <= through_ordinal

      if run.fresh_context == true and
           run.status not in [:queued, :rolled_back] and
           not cancelled_before_start? and
           within_bound? and
           run.ordinal > boundary do
        run.ordinal
      else
        boundary
      end
    end)
  end

  @doc """
  Resolves the source run for a `thread.fork` command from `:from_run_id`,
  `:from_checkpoint_id`, or the source thread's latest completed run.
  """
  @spec fork_source_run(ThreadProjection.t(), keyword()) ::
          {:ok, Run.t() | nil} | {:error, :source_run_not_found}
  def fork_source_run(%ThreadProjection{runs: runs, checkpoints: checkpoints}, opts \\ []) do
    from_run_id = Keyword.get(opts, :from_run_id)
    from_checkpoint_id = Keyword.get(opts, :from_checkpoint_id)

    cond do
      is_binary(from_run_id) ->
        case Enum.find(runs, &(&1.id == from_run_id)) do
          %Run{} = run -> {:ok, run}
          nil -> {:error, :source_run_not_found}
        end

      is_binary(from_checkpoint_id) ->
        with %{run_id: run_id} when is_binary(run_id) <-
               Enum.find(checkpoints, &(&1.id == from_checkpoint_id)),
             %Run{} = run <- Enum.find(runs, &(&1.id == run_id)) do
          {:ok, run}
        else
          _ -> {:error, :source_run_not_found}
        end

      true ->
        latest_completed =
          runs
          |> Enum.filter(&(&1.status == :completed))
          |> Enum.max_by(& &1.ordinal, fn -> nil end)

        {:ok, latest_completed}
    end
  end

  @doc """
  Snapshots the ordered IDs of completed runs in `source_proj` up through
  `source_run` (since the latest context boundary at or before `source_run`).
  Mirrors `fork_run_ids_json` capture in `ProjectionStore.ts:3186-3202`.
  """
  @spec snapshot_fork_source_run_ids(ThreadProjection.t(), Run.t() | nil) :: [String.t()]
  def snapshot_fork_source_run_ids(_source_proj, nil), do: []

  def snapshot_fork_source_run_ids(%ThreadProjection{} = source_proj, %Run{} = source_run) do
    boundary = context_boundary_ordinal(source_proj, through_run_ordinal: source_run.ordinal)

    source_proj.runs
    |> Enum.filter(fn %Run{} = run ->
      run.status == :completed and run.ordinal >= boundary and run.ordinal <= source_run.ordinal
    end)
    |> Enum.sort_by(& &1.ordinal)
    |> Enum.map(& &1.id)
  end

  @doc """
  Pre-loads all fork-ancestor projections reachable from `proj` into a map
  `%{thread_id => ThreadProjection.t()}` so pure decision functions can resolve
  inherited history without performing I/O.
  """
  @spec collect_ancestor_projections(projection_lookup(), ThreadProjection.t() | nil, map()) ::
          map()
  def collect_ancestor_projections(lookup, proj, acc \\ %{})
  def collect_ancestor_projections(_lookup, nil, acc), do: acc

  def collect_ancestor_projections(lookup, %ThreadProjection{} = proj, acc) do
    acc = Map.put(acc, proj.thread.id, proj)

    next_thread_ids =
      [
        fork_thread_id(proj.thread.forked_from)
        | Enum.map(proj.provider_threads, &fork_thread_id(&1.forked_from))
      ]
      |> Enum.filter(&(is_binary(&1) and not Map.has_key?(acc, &1)))
      |> Enum.uniq()

    Enum.reduce(next_thread_ids, acc, fn tid, current_acc ->
      case fetch_projection(lookup, tid) do
        %ThreadProjection{} = ancestor ->
          collect_ancestor_projections(lookup, ancestor, current_acc)

        nil ->
          current_acc
      end
    end)
  end

  @doc """
  Builds the ordered conversation history entries for reloading an unloaded
  `ProviderThread` prior to `before_ordinal`.

  Includes:
  1. Inherited conversation from `provider_thread.forked_from` (at `run_ordinal: 0`)
     when `provider_thread` was created via native fork, recursively through
     any fork ancestors up to each fork point, never leaking later source turns.
  2. Any applied external `ContextHandoff` in `provider_thread.handoff_ids` not
     already covered by a completed run on `provider_thread` (at `run_ordinal: 0`).
  3. Completed runs on `provider_thread` with `run.ordinal < before_ordinal`.
  """
  @spec provider_thread_history(
          ThreadProjection.t(),
          ProviderThread.t(),
          pos_integer(),
          projection_lookup()
        ) :: [history_entry()]
  def provider_thread_history(
        %ThreadProjection{} = proj,
        %ProviderThread{} = pt,
        before_ordinal,
        lookup
      ) do
    seen = MapSet.new([proj.thread.id])

    inherited_messages =
      if is_map(pt.forked_from) do
        inherited_fork_messages(pt.forked_from, lookup, seen)
      else
        []
      end

    {uncovered_handoff_messages, run_entries} =
      own_provider_thread_entries(proj, pt, {:before, before_ordinal}, nil)

    prefix_messages = inherited_messages ++ uncovered_handoff_messages

    prefix =
      if prefix_messages == [] do
        []
      else
        [%{run_ordinal: 0, messages: prefix_messages}]
      end

    prefix ++ run_entries
  end

  @doc """
  Returns the inherited conversation at `fork_point` wrapped as a single
  `run_ordinal: 0` history entry (or `[]` when empty).
  """
  @spec inherited_fork_history(map() | nil, projection_lookup(), MapSet.t()) :: [history_entry()]
  def inherited_fork_history(fork_point, lookup, seen \\ MapSet.new()) do
    case inherited_fork_messages(fork_point, lookup, seen) do
      [] -> []
      messages -> [%{run_ordinal: 0, messages: messages}]
    end
  end

  @doc """
  Returns the flat list of user/assistant messages inherited at `fork_point`,
  oldest first, walking chained forks with cycle protection.
  """
  @spec inherited_fork_messages(map() | nil, projection_lookup(), MapSet.t()) :: [message_entry()]
  def inherited_fork_messages(fork_point, lookup, seen \\ MapSet.new())
  def inherited_fork_messages(nil, _lookup, _seen), do: []

  def inherited_fork_messages(fork_point, lookup, seen) when is_map(fork_point) do
    source_thread_id = fork_thread_id(fork_point)

    cond do
      not is_binary(source_thread_id) ->
        []

      MapSet.member?(seen, source_thread_id) ->
        []

      true ->
        case fetch_projection(lookup, source_thread_id) do
          nil ->
            []

          %ThreadProjection{} = source_proj ->
            next_seen = MapSet.put(seen, source_thread_id)
            resolve_source_fork_messages(source_proj, fork_point, lookup, next_seen)
        end
    end
  end

  @doc """
  Returns the full ordered user/assistant conversation of `proj` suitable for a
  portable `ContextHandoff` (provider switch or portable fork):
  - Includes inherited fork-ancestor conversation when no `fresh_context` reset
    has cleared the thread (`boundary == 0`).
  - Includes only committed, non-streaming user/assistant messages from completed
    runs at or after the latest `fresh_context` boundary (and optionally through
    `:through_run_ordinal` / `:source_run_ids`).
  """
  @spec thread_handoff_messages(ThreadProjection.t(), projection_lookup(), keyword()) ::
          [message_entry()]
  def thread_handoff_messages(%ThreadProjection{} = proj, lookup, opts \\ []) do
    through_ordinal = Keyword.get(opts, :through_run_ordinal)
    source_run_ids = Keyword.get(opts, :source_run_ids)
    boundary = context_boundary_ordinal(proj, through_run_ordinal: through_ordinal)

    inherited =
      if boundary == 0 and is_map(proj.thread.forked_from) do
        inherited_fork_messages(proj.thread.forked_from, lookup, MapSet.new([proj.thread.id]))
      else
        []
      end

    messages_by_run = committed_messages_by_run(proj.messages)

    own =
      proj.runs
      |> Enum.filter(fn %Run{} = run ->
        within_bound? = is_nil(through_ordinal) or run.ordinal <= through_ordinal

        status_and_membership? =
          case source_run_ids do
            ids when is_list(ids) ->
              run.id in ids and run.status in [:completed, :rolled_back]

            nil ->
              run.status == :completed
          end

        run.ordinal >= boundary and within_bound? and status_and_membership?
      end)
      |> Enum.sort_by(& &1.ordinal)
      |> Enum.flat_map(fn %Run{} = run ->
        run_messages(messages_by_run, run)
      end)

    inherited ++ own
  end

  # --- Internals ---

  defp resolve_source_fork_messages(source_proj, fork_point, lookup, seen) do
    source_run_id = Map.get(fork_point, :run_id)
    source_run = source_run_id && Enum.find(source_proj.runs, &(&1.id == source_run_id))
    through_ordinal = Map.get(fork_point, :run_ordinal) || (source_run && source_run.ordinal)
    source_run_ids = Map.get(fork_point, :source_run_ids)

    source_pt_id =
      Map.get(fork_point, :provider_thread_id) ||
        (source_run && source_run.provider_thread_id) ||
        source_proj.thread.active_provider_thread_id

    source_pt =
      source_pt_id && Enum.find(source_proj.provider_threads, &(&1.id == source_pt_id))

    cond do
      not is_nil(source_pt) ->
        ancestor_messages =
          if is_map(source_pt.forked_from) do
            inherited_fork_messages(source_pt.forked_from, lookup, seen)
          else
            []
          end

        bound =
          if is_integer(through_ordinal), do: {:through, through_ordinal}, else: :all

        {uncovered_handoff_messages, entries} =
          own_provider_thread_entries(source_proj, source_pt, bound, source_run_ids)

        ancestor_messages ++ uncovered_handoff_messages ++ Enum.flat_map(entries, & &1.messages)

      is_map(source_proj.thread.forked_from) and
          context_boundary_ordinal(source_proj, through_run_ordinal: through_ordinal) == 0 ->
        inherited_fork_messages(source_proj.thread.forked_from, lookup, seen)

      true ->
        []
    end
  end

  defp own_provider_thread_entries(proj, %ProviderThread{} = pt, ordinal_bound, source_run_ids) do
    messages_by_run = committed_messages_by_run(proj.messages)
    handoffs_by_id = Map.new(proj.context_handoffs, &{&1.id, &1})

    rolled_back_handoff_ids =
      proj.runs
      |> Enum.filter(&(&1.status == :rolled_back and is_binary(&1.context_handoff_id)))
      |> MapSet.new(& &1.context_handoff_id)

    matching_runs =
      proj.runs
      |> Enum.filter(fn %Run{} = run ->
        run.provider_thread_id == pt.id and
          matches_ordinal_bound?(run.ordinal, ordinal_bound) and
          matches_run_status?(run, source_run_ids)
      end)
      |> Enum.sort_by(& &1.ordinal)

    {entries, covered_handoff_ids} =
      Enum.map_reduce(matching_runs, MapSet.new(), fn %Run{} = run, covered ->
        {handoff_messages, next_covered} =
          case Map.get(handoffs_by_id, run.context_handoff_id) do
            %{id: h_id, status: :applied, messages: messages, source_provider_thread_id: src_id}
            when src_id != pt.id ->
              {messages, MapSet.put(covered, h_id)}

            _ ->
              {[], covered}
          end

        entry = %{
          run_ordinal: run.ordinal,
          messages: handoff_messages ++ run_messages(messages_by_run, run)
        }

        {entry, next_covered}
      end)

    uncovered_handoff_messages =
      (pt.handoff_ids || [])
      |> Enum.flat_map(fn h_id ->
        cond do
          MapSet.member?(covered_handoff_ids, h_id) ->
            []

          MapSet.member?(rolled_back_handoff_ids, h_id) ->
            []

          true ->
            case Map.get(handoffs_by_id, h_id) do
              %{status: :applied, messages: messages, source_provider_thread_id: src_id}
              when src_id != pt.id ->
                messages

              _ ->
                []
            end
        end
      end)

    {uncovered_handoff_messages, entries}
  end

  defp matches_ordinal_bound?(_ordinal, :all), do: true
  defp matches_ordinal_bound?(ordinal, {:before, limit}), do: ordinal < limit
  defp matches_ordinal_bound?(ordinal, {:through, limit}), do: ordinal <= limit

  defp matches_run_status?(%Run{status: :completed}, nil), do: true
  defp matches_run_status?(%Run{}, nil), do: false

  defp matches_run_status?(%Run{id: id, status: status}, source_run_ids)
       when is_list(source_run_ids) do
    id in source_run_ids and status in [:completed, :rolled_back]
  end

  defp committed_messages_by_run(messages) do
    messages
    |> Enum.filter(&(&1.role in [:user, :assistant] and not &1.streaming))
    |> Enum.group_by(& &1.run_id)
  end

  defp run_messages(messages_by_run, %Run{} = run) do
    messages_by_run
    |> Map.get(run.id, [])
    |> Enum.drop_while(&(&1.id != run.user_message_id))
    |> Enum.map(fn msg -> %{role: msg.role, text: msg.text, message_id: msg.id} end)
  end

  defp fork_thread_id(%{thread_id: tid}) when is_binary(tid), do: tid
  defp fork_thread_id(_), do: nil

  defp fetch_projection(lookup, thread_id) when is_function(lookup, 1), do: lookup.(thread_id)
  defp fetch_projection(lookup, thread_id) when is_map(lookup), do: Map.get(lookup, thread_id)
  defp fetch_projection(_, _), do: nil
end
