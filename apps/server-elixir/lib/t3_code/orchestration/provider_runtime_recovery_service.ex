defmodule T3Code.Orchestration.ProviderRuntimeRecoveryService do
  @moduledoc """
  Startup recovery and durable queue continuation service for T3 Code
  Orchestration V2.

  Responsibilities:
  1. `recover/2` scans persisted outbox and projection state after process
     restart, retires stale `:running` leases and process-local pending effects
     bound to dead sessions/turns, settles orphaned active runs/attempts/turns/
     sessions/requests atomically with deterministic `command_id` idempotency,
     and enqueues `:"provider-runtime.continue"` for threads with recoverable
     unheld queued runs.
  2. `execute_continue/3` executes `:"provider-runtime.continue"` under the
     orchestrator lock, promoting at most one eligible queued run without
     duplicating already-started runs.
  """

  alias T3Code.Contracts.Domain
  alias T3Code.Contracts.Domain.{DomainEvent, OutboxEffect, Run, ThreadProjection}
  alias T3Code.Orchestration.{EventSink, Orchestrator, Projector, ProviderEventIngestor, Store}

  @lost_pending_effect_types [
    :"provider-turn.start",
    :"provider-turn.steer",
    :"provider-turn.interrupt",
    :"provider-turn.restart",
    :"runtime-request.respond",
    :"provider-session.detach"
  ]

  @active_statuses [:preparing, :starting, :running, :waiting]
  @active_attempt_statuses [:pending, :starting, :running, :waiting]
  @active_turn_statuses [:pending, :running, :waiting]

  @doc """
  Recovers persisted runtime state across all threads in `runtime_or_map`.

  Accepts a `%T3Code.Orchestration.Runtime{}` struct or a map containing
  `:store` and optional `:event_sink` / `:orchestrator`.
  """
  @spec recover(map(), keyword()) ::
          {:ok,
           %{
             retired_effect_ids: [String.t()],
             recovered_thread_ids: [String.t()],
             enqueued_continue_thread_ids: [String.t()]
           }}
          | {:error, term()}
  def recover(%{store: store} = runtime_or_map, opts \\ []) when is_list(opts) do
    now = Keyword.get(opts, :now, DateTime.utc_now())
    recovery_epoch = Keyword.get(opts, :recovery_epoch)
    event_sink = Map.get(runtime_or_map, :event_sink)
    orchestrator = Map.get(runtime_or_map, :orchestrator)

    retired_running_ids = retire_stale_running_effects(store)
    retired_pending_ids = retire_lost_pending_effects(store)
    retired_effect_ids = retired_running_ids ++ retired_pending_ids

    thread_ids =
      store
      |> Store.list_projections()
      |> Enum.reject(fn %ThreadProjection{thread: t} ->
        not is_nil(t.deleted_at) or not is_nil(t.archived_at)
      end)
      |> Enum.map(& &1.thread.id)
      |> Enum.sort()

    recovery_result =
      Enum.reduce_while(thread_ids, {:ok, {[], []}}, fn thread_id, {:ok, {rec_acc, cont_acc}} ->
        builder = fn current_proj ->
          build_recovery_commit(store, current_proj, now, recovery_epoch)
        end

        case commit_recovery_under_lock(store, event_sink, orchestrator, thread_id, builder) do
          {:ok, committed} ->
            next_rec =
              if committed.stored_events != [],
                do: [thread_id | rec_acc],
                else: rec_acc

            next_cont =
              if Enum.any?(
                   committed.effects,
                   &(&1.request.type == :"provider-runtime.continue")
                 ),
                 do: [thread_id | cont_acc],
                 else: cont_acc

            {:cont, {:ok, {next_rec, next_cont}}}

          :skipped ->
            {:cont, {:ok, {rec_acc, cont_acc}}}

          {:duplicate, _receipt} ->
            {:cont, {:ok, {rec_acc, cont_acc}}}

          {:error, _} = err ->
            {:halt, err}
        end
      end)

    case recovery_result do
      {:ok, {rec_rev, cont_rev}} ->
        {:ok,
         %{
           retired_effect_ids: retired_effect_ids,
           recovered_thread_ids: Enum.reverse(rec_rev),
           enqueued_continue_thread_ids: Enum.reverse(cont_rev)
         }}

      {:error, _} = err ->
        err
    end
  end

  @doc """
  Executes a `:"provider-runtime.continue"` effect under `Orchestrator.commit_under_lock`,
  promoting at most one eligible unheld `:queued` run without duplicating already-started runs.
  """
  @spec execute_continue(map(), String.t(), map()) :: :ok | {:error, term()}
  def execute_continue(%{store: store} = exec, thread_id, req)
      when is_binary(thread_id) and is_map(req) do
    now = Map.get(req, :now, DateTime.utc_now())
    event_sink = Map.get(exec, :event_sink)
    orchestrator = Map.get(exec, :orchestrator)

    builder = fn
      nil ->
        nil

      %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
        nil

      %ThreadProjection{thread: %{archived_at: archived_at}} when not is_nil(archived_at) ->
        nil

      %ThreadProjection{} = proj ->
        case ProviderEventIngestor.maybe_promote_next_queued_run(proj, nil, now) do
          {[], []} ->
            nil

          {[%DomainEvent{run_id: qrun_id} | _] = events, effects} ->
            command_id = Map.get(req, :command_id) || "continue:#{thread_id}:#{qrun_id}"

            %{
              command_id: command_id,
              command_type: :"provider-runtime.continue",
              thread_id: thread_id,
              events: events,
              effects: effects,
              result: %{promoted_run_id: qrun_id},
              now: now
            }
        end
    end

    case commit_recovery_under_lock(store, event_sink, orchestrator, thread_id, builder) do
      {:ok, _} -> :ok
      :skipped -> :ok
      {:duplicate, _} -> :ok
      {:error, _} = err -> err
    end
  end

  # --- Outbox Retirement ---

  defp retire_stale_running_effects(store) do
    store
    |> Store.list_effects(status: :running)
    |> Enum.reduce([], fn %OutboxEffect{} = eff, acc ->
      if Store.fail_effect(
           store,
           eff.id,
           eff.lease_owner,
           "Stale running effect lease retired during runtime recovery"
         ) do
        [eff.id | acc]
      else
        acc
      end
    end)
    |> Enum.reverse()
  end

  defp retire_lost_pending_effects(store) do
    store
    |> Store.list_effects(status: :pending)
    |> Enum.filter(&(&1.request.type in @lost_pending_effect_types))
    |> Enum.map(& &1.thread_id)
    |> Enum.uniq()
    |> Enum.sort()
    |> Enum.flat_map(fn thread_id ->
      Store.cancel_unsettled_effects(store, thread_id, types: @lost_pending_effect_types)
    end)
  end

  # --- Recovery Commit Builder ---

  defp build_recovery_commit(_store, nil, _now, _recovery_epoch), do: nil

  defp build_recovery_commit(_store, %ThreadProjection{thread: %{deleted_at: d}}, _now, _epoch)
       when not is_nil(d),
       do: nil

  defp build_recovery_commit(_store, %ThreadProjection{thread: %{archived_at: a}}, _now, _epoch)
       when not is_nil(a),
       do: nil

  defp build_recovery_commit(
         store,
         %ThreadProjection{thread: %{id: thread_id}} = proj,
         now,
         epoch
       ) do
    pending_effects = Store.list_effects(store, thread_id: thread_id, status: :pending)
    running_effects = Store.list_effects(store, thread_id: thread_id, status: :running)
    unsettled_effects = pending_effects ++ running_effects

    pending_cp_run_ids =
      for eff <- unsettled_effects,
          eff.request.type == :"checkpoint.capture",
          rid = Map.get(eff.request, :run_id),
          is_binary(rid),
          into: MapSet.new() do
        rid
      end

    has_pending_continue? =
      Enum.any?(unsettled_effects, &(&1.request.type == :"provider-runtime.continue"))

    orphaned_runs = Enum.filter(proj.runs, &(&1.status in @active_statuses))
    orphaned_run_ids = MapSet.new(orphaned_runs, & &1.id)

    stale_cp_runs =
      Enum.filter(proj.runs, fn r ->
        r.status == :completed and r.checkpoint_pending == true and
          not MapSet.member?(pending_cp_run_ids, r.id)
      end)

    orphaned_attempts = Enum.filter(proj.attempts, &(&1.status in @active_attempt_statuses))
    orphaned_turns = Enum.filter(proj.provider_turns, &(&1.status in @active_turn_statuses))
    open_sessions = Enum.filter(proj.provider_sessions, &(&1.status not in [:closed, :error]))
    pending_requests = Enum.filter(proj.runtime_requests, &(&1.status == :pending))

    orphaned_nodes =
      Enum.filter(
        proj.nodes,
        &(MapSet.member?(orphaned_run_ids, &1.run_id) and &1.status in @active_attempt_statuses)
      )

    orphaned_subagents =
      Enum.filter(
        proj.subagents,
        &(MapSet.member?(orphaned_run_ids, &1.run_id) and &1.status in @active_attempt_statuses)
      )

    orphaned_items =
      Enum.filter(
        proj.turn_items,
        &(MapSet.member?(orphaned_run_ids, &1.run_id) and &1.status in [:pending, :running])
      )

    streaming_messages =
      Enum.filter(
        proj.messages,
        &(MapSet.member?(orphaned_run_ids, &1.run_id) and &1.streaming == true)
      )

    repair_events =
      build_run_events(thread_id, orphaned_runs, stale_cp_runs, now) ++
        build_attempt_events(thread_id, orphaned_attempts, now) ++
        build_turn_events(thread_id, orphaned_turns, now) ++
        build_session_events(thread_id, open_sessions, now) ++
        build_request_events(thread_id, pending_requests, now) ++
        build_node_events(thread_id, orphaned_nodes, now) ++
        build_subagent_events(thread_id, orphaned_subagents, now) ++
        build_item_events(thread_id, orphaned_items, now) ++
        build_message_events(thread_id, streaming_messages, now)

    post_proj = Projector.apply_events(proj, repair_events)
    next_queued = eligible_next_queued_run(post_proj, now)

    continue_effects =
      if not is_nil(next_queued) and not has_pending_continue? do
        [
          %{
            thread_id: thread_id,
            request: %{type: :"provider-runtime.continue", reason: :runtime_recovery}
          }
        ]
      else
        []
      end

    if repair_events == [] and continue_effects == [] do
      nil
    else
      command_id =
        recovery_command_id(epoch, thread_id, %{
          orphaned_runs: Enum.map(orphaned_runs, & &1.id) |> Enum.sort(),
          stale_cp_runs: Enum.map(stale_cp_runs, & &1.id) |> Enum.sort(),
          orphaned_attempts: Enum.map(orphaned_attempts, & &1.id) |> Enum.sort(),
          orphaned_turns: Enum.map(orphaned_turns, & &1.id) |> Enum.sort(),
          open_sessions: Enum.map(open_sessions, & &1.id) |> Enum.sort(),
          pending_requests: Enum.map(pending_requests, & &1.id) |> Enum.sort(),
          next_queued_id: next_queued && next_queued.id
        })

      %{
        command_id: command_id,
        command_type: :"provider-runtime.recover",
        thread_id: thread_id,
        events: repair_events,
        effects: continue_effects,
        result: %{
          recovered: repair_events != [],
          enqueued_continue: continue_effects != []
        },
        now: now
      }
    end
  end

  defp build_run_events(thread_id, orphaned_runs, stale_cp_runs, now) do
    orphaned_events =
      Enum.map(orphaned_runs, fn %Run{} = run ->
        %DomainEvent{
          type: :"run.updated",
          thread_id: thread_id,
          run_id: run.id,
          provider_instance_id: run.provider_instance_id,
          occurred_at: now,
          payload: %{
            run
            | status: :interrupted,
              checkpoint_pending: false,
              stop_reason: run.stop_reason || "Interrupted by runtime recovery.",
              completed_at: run.completed_at || now
          }
        }
      end)

    stale_cp_events =
      Enum.map(stale_cp_runs, fn %Run{} = run ->
        %DomainEvent{
          type: :"run.updated",
          thread_id: thread_id,
          run_id: run.id,
          provider_instance_id: run.provider_instance_id,
          occurred_at: now,
          payload: %{run | checkpoint_pending: false}
        }
      end)

    orphaned_events ++ stale_cp_events
  end

  defp build_attempt_events(thread_id, attempts, now) do
    Enum.map(attempts, fn att ->
      %DomainEvent{
        type: :"run-attempt.updated",
        thread_id: thread_id,
        run_id: att.run_id,
        provider_instance_id: att.provider_instance_id,
        occurred_at: now,
        payload: %{att | status: :interrupted, completed_at: att.completed_at || now}
      }
    end)
  end

  defp build_turn_events(thread_id, turns, now) do
    Enum.map(turns, fn pt ->
      %DomainEvent{
        type: :"provider-turn.updated",
        thread_id: thread_id,
        occurred_at: now,
        payload: %{pt | status: :interrupted, completed_at: pt.completed_at || now}
      }
    end)
  end

  defp build_session_events(thread_id, sessions, now) do
    Enum.map(sessions, fn ps ->
      %DomainEvent{
        type: :"provider-session.detached",
        thread_id: thread_id,
        provider_instance_id: ps.provider_instance_id,
        occurred_at: now,
        payload: %{provider_session_id: ps.id, reason: "Detached during runtime recovery."}
      }
    end)
  end

  defp build_request_events(thread_id, requests, now) do
    Enum.map(requests, fn req ->
      cap =
        case req.response_capability do
          {:live, _, _} -> {:not_resumable, "Runtime restarted before request was answered."}
          other -> other
        end

      %DomainEvent{
        type: :"runtime-request.updated",
        thread_id: thread_id,
        occurred_at: now,
        payload: %{
          req
          | status: :cancelled,
            response_capability: cap,
            resolved_at: req.resolved_at || now
        }
      }
    end)
  end

  defp build_node_events(thread_id, nodes, now) do
    Enum.map(nodes, fn node ->
      %DomainEvent{
        type: :"node.updated",
        thread_id: thread_id,
        run_id: node.run_id,
        occurred_at: now,
        payload: %{
          node
          | status: :interrupted,
            completed_at: node.completed_at || now,
            updated_at: now
        }
      }
    end)
  end

  defp build_subagent_events(thread_id, subagents, now) do
    Enum.map(subagents, fn sub ->
      %DomainEvent{
        type: :"subagent.updated",
        thread_id: thread_id,
        run_id: sub.run_id,
        occurred_at: now,
        payload: %{
          sub
          | status: :interrupted,
            completed_at: sub.completed_at || now,
            updated_at: now
        }
      }
    end)
  end

  defp build_item_events(thread_id, items, now) do
    Enum.map(items, fn item ->
      %DomainEvent{
        type: :"turn-item.updated",
        thread_id: thread_id,
        run_id: item.run_id,
        occurred_at: now,
        payload: %{
          item
          | status: :interrupted,
            completed_at: item.completed_at || now,
            updated_at: now
        }
      }
    end)
  end

  defp build_message_events(thread_id, messages, now) do
    Enum.map(messages, fn msg ->
      %DomainEvent{
        type: :"message.updated",
        thread_id: thread_id,
        run_id: msg.run_id,
        occurred_at: now,
        payload: %{msg | streaming: false, updated_at: now}
      }
    end)
  end

  defp eligible_next_queued_run(%ThreadProjection{thread: thread} = proj, now) do
    active? =
      Enum.any?(proj.runs, fn r ->
        Domain.decision_run_status(r) in @active_statuses
      end)

    if not is_nil(thread.deleted_at) or not is_nil(thread.archived_at) or active? do
      nil
    else
      candidate =
        proj.runs
        |> Enum.filter(&(&1.status == :queued and not &1.queue_held))
        |> Enum.sort_by(&{&1.queue_position || 999_999, &1.ordinal})
        |> List.first()

      case candidate do
        nil ->
          nil

        %Run{} = qrun ->
          target_instance_id = qrun.provider_instance_id || thread.provider_instance_id

          if Domain.usage_limit_holds_queue?(proj, target_instance_id, now) do
            nil
          else
            qrun
          end
      end
    end
  end

  defp recovery_command_id(epoch, thread_id, _fingerprint) when not is_nil(epoch) do
    "recovery:#{epoch}:#{thread_id}"
  end

  defp recovery_command_id(nil, thread_id, fingerprint) do
    digest =
      fingerprint
      |> :erlang.term_to_binary()
      |> then(&:crypto.hash(:sha256, &1))
      |> Base.encode16(case: :lower)
      |> binary_part(0, 16)

    "recovery:#{digest}:#{thread_id}"
  end

  # --- Commit Helpers ---

  defp commit_recovery_under_lock(store, event_sink, orchestrator, thread_id, builder) do
    if server_alive?(orchestrator) do
      try do
        case Orchestrator.commit_under_lock(orchestrator, thread_id, builder) do
          {:ok, committed} -> {:ok, committed}
          :ok -> :skipped
          {:error, {:duplicate, receipt}} -> {:duplicate, receipt}
          {:error, _} = err -> err
        end
      catch
        :exit, {:noproc, _} ->
          commit_without_orchestrator(store, event_sink, thread_id, builder)

        :exit, {:normal, _} ->
          commit_without_orchestrator(store, event_sink, thread_id, builder)

        :exit, {:shutdown, _} ->
          commit_without_orchestrator(store, event_sink, thread_id, builder)

        :exit, {{:shutdown, _}, _} ->
          commit_without_orchestrator(store, event_sink, thread_id, builder)
      end
    else
      commit_without_orchestrator(store, event_sink, thread_id, builder)
    end
  end

  defp commit_without_orchestrator(store, event_sink, thread_id, builder) do
    case builder.(Store.get_projection(store, thread_id)) do
      nil ->
        :skipped

      input ->
        commit_input =
          Map.merge(
            %{thread_id: thread_id, events: [], effects: [], now: DateTime.utc_now()},
            input
          )

        if match?(%EventSink{}, event_sink) do
          EventSink.write_with_effects(event_sink, commit_input)
        else
          Store.commit(store, commit_input)
        end
    end
  end

  defp server_alive?(nil), do: false
  defp server_alive?(pid) when is_pid(pid), do: Process.alive?(pid)
  defp server_alive?(name), do: GenServer.whereis(name) != nil
end
