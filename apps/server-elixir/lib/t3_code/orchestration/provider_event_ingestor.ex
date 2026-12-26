defmodule T3Code.Orchestration.ProviderEventIngestor do
  @moduledoc """
  Normalizes `ProviderAdapterEvent`s from live provider sessions into domain
  events committed atomically via `EventSink`, mirroring
  `apps/server/src/orchestration-v2/ProviderEventIngestor.ts` in T3 Code v0.1.17.

  Enforces critical T3 Code invariants:
  - Terminal settlement: every terminal path (completion, interrupt, failure,
    cancellation, or unexpected provider process exit) settles open tool calls,
    open subagents (unless `child_turns_continue: true`), and non-retained
    pending live runtime requests.
  - Turn completion vs checkpoint capture: a completed run transitions to
    `:completed` immediately with `checkpoint_pending: true`, and enqueues
    `:"checkpoint.capture"` on the `:housekeeping` lane.
  - Subagent updates never close a parent run.
  - Unpersisted ephemeral deltas (`:"command_output.delta"`,
    `:"prompt_suggestion.updated"`) broadcast directly to subscribers without
    bloating the durable event log.
  """

  alias T3Code.Contracts.Domain.{
    CheckpointScope,
    ConversationMessage,
    DomainEvent,
    ExecutionNode,
    PlanArtifact,
    ProviderSession,
    ProviderThread,
    ProviderTurn,
    Run,
    RunAttempt,
    RuntimeRequest,
    Subagent,
    ThreadProjection,
    TurnItem
  }

  alias T3Code.Contracts.{Domain, Failure, Ids}
  alias T3Code.Orchestration.{EventSink, Orchestrator, Store}

  @spec ingest(EventSink.t(), String.t(), map(), keyword()) :: :ok | {:error, term()}
  def ingest(%EventSink{} = sink, provider_session_id, event, opts \\ []) when is_map(event) do
    now = Keyword.get(opts, :now, DateTime.utc_now())

    case event do
      %{type: :"command_output.delta", thread_id: thread_id} = delta ->
        broadcast_ephemeral(sink.pubsub, thread_id, {:t3_command_output_delta, delta})
        :ok

      %{type: :"prompt_suggestion.updated", thread_id: thread_id} = suggestion ->
        broadcast_ephemeral(sink.pubsub, thread_id, {:t3_prompt_suggestion, suggestion})
        :ok

      %{type: :"provider_session.updated", provider_session: %ProviderSession{} = ps} ->
        thread_id = Map.get(event, :thread_id) || ps.startup_phase_thread_id

        if is_binary(thread_id) do
          ev = %DomainEvent{
            type: :"provider-session.updated",
            thread_id: thread_id,
            provider_instance_id: ps.provider_instance_id,
            occurred_at: now,
            payload: %{ps | id: provider_session_id, updated_at: now}
          }

          commit_if_live_thread(sink, thread_id, opts, [ev], now)
        else
          :ok
        end

      %{type: :"provider_thread.updated", provider_thread: %ProviderThread{} = pt} ->
        thread_id = Map.get(event, :thread_id) || pt.app_thread_id

        if is_binary(thread_id) do
          ev = %DomainEvent{
            type: :"provider-thread.updated",
            thread_id: thread_id,
            provider_instance_id: pt.provider_instance_id,
            occurred_at: now,
            payload: %{pt | updated_at: now}
          }

          commit_if_live_thread(sink, thread_id, opts, [ev], now)
        else
          :ok
        end

      %{type: :"provider_turn.updated", provider_turn: %ProviderTurn{} = pturn} ->
        ingest_provider_turn_updated(sink, provider_session_id, event, pturn, now, opts)

      %{type: :"node.updated", node: %ExecutionNode{} = node} ->
        ev = %DomainEvent{
          type: :"node.updated",
          thread_id: node.thread_id,
          run_id: node.run_id,
          occurred_at: now,
          payload: %{node | updated_at: now}
        }

        commit_if_live_thread(sink, node.thread_id, opts, [ev], now)

      %{type: :"subagent.updated", subagent: %Subagent{} = subagent} ->
        ev = %DomainEvent{
          type: :"subagent.updated",
          thread_id: subagent.thread_id,
          run_id: subagent.run_id,
          occurred_at: now,
          payload: %{subagent | updated_at: now}
        }

        commit_if_live_thread(sink, subagent.thread_id, opts, [ev], now)

      %{type: :"message.updated", message: %ConversationMessage{} = msg} ->
        ingest_message_updated(sink, provider_session_id, msg, now, opts)

      %{type: :"turn_item.updated", turn_item: %TurnItem{} = item} ->
        ev = %DomainEvent{
          type: :"turn-item.updated",
          thread_id: item.thread_id,
          run_id: item.run_id,
          occurred_at: now,
          payload: %{item | updated_at: now}
        }

        commit_if_live_thread(sink, item.thread_id, opts, [ev], now)

      %{type: :"runtime_request.updated", runtime_request: %RuntimeRequest{} = req} ->
        ingest_runtime_request_updated(sink, event, req, now, opts)

      %{type: :"plan.updated", plan: %PlanArtifact{} = plan} ->
        ev = %DomainEvent{
          type: :"plan.updated",
          thread_id: plan.thread_id,
          run_id: plan.run_id,
          occurred_at: now,
          payload: %{plan | updated_at: now}
        }

        commit_if_live_thread(sink, plan.thread_id, opts, [ev], now)

      %{
        type: :"steer.updated",
        thread_id: thread_id,
        run_id: run_id,
        message_id: msg_id,
        status: steer_status
      } ->
        ingest_steer_updated(sink, thread_id, run_id, msg_id, steer_status, now, opts)

      %{type: :"turn.terminal"} = terminal ->
        ingest_turn_terminal(sink, provider_session_id, terminal, now, opts)

      _other ->
        :ok
    end
  end

  @doc """
  Settles every active run owned by a provider session whose underlying process
  exited unexpectedly, enforcing terminal settlement without stranding tool calls,
  subagents, or live runtime requests.
  """
  @spec settle_session_crash(EventSink.t(), map(), term(), keyword()) :: :ok
  def settle_session_crash(%EventSink{} = sink, live_session, reason, opts \\ []) do
    now = Keyword.get(opts, :now, DateTime.utc_now())

    failure =
      Failure.new(
        class: :transport_error,
        code: "provider_session_exited",
        message: "Provider session exited unexpectedly: #{inspect(reason)}",
        retryable: true
      )

    Enum.each(live_session.active_runs, fn {provider_turn_id, run_info} ->
      terminal_event = %{
        type: :"turn.terminal",
        driver: live_session.driver,
        thread_id: run_info.thread_id,
        provider_thread_id: run_info.provider_thread_id,
        provider_turn_id: provider_turn_id,
        run_ordinal: run_info.run_ordinal,
        status: :failed,
        failure: failure,
        thread_disposition: :broken
      }

      ingest(sink, live_session.id, terminal_event, Keyword.put(opts, :now, now))
    end)

    Enum.each(live_session.thread_ids, fn thread_id ->
      detach_ev = %DomainEvent{
        type: :"provider-session.detached",
        thread_id: thread_id,
        provider_instance_id: live_session.instance_id,
        occurred_at: now,
        payload: %{
          provider_session_id: live_session.id,
          reason: "Provider session crashed: #{inspect(reason)}"
        }
      }

      commit_under_lock(sink, thread_id, opts, fn
        %ThreadProjection{} -> %{events: [detach_ev], effects: [], now: now}
        nil -> nil
      end)
    end)

    :ok
  end

  # --- Handlers ---

  defp ingest_provider_turn_updated(sink, provider_session_id, event, pturn, now, opts) do
    thread_id = resolve_thread_id(sink.store, event, pturn.provider_thread_id)

    if is_binary(thread_id) do
      commit_under_lock(sink, thread_id, opts, fn
        %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
          nil

        proj ->
          attempt = proj && Enum.find(proj.attempts, &(&1.id == pturn.run_attempt_id))
          run = proj && attempt && Enum.find(proj.runs, &(&1.id == attempt.run_id))

          turn_ev = %DomainEvent{
            type: :"provider-turn.updated",
            thread_id: thread_id,
            run_id: run && run.id,
            occurred_at: now,
            payload: pturn
          }

          lifecycle_events =
            if pturn.status == :running and not is_nil(run) and run.status == :starting do
              [
                %DomainEvent{
                  type: :"run.updated",
                  thread_id: thread_id,
                  run_id: run.id,
                  occurred_at: now,
                  payload: %{run | status: :running, provider_thread_id: pturn.provider_thread_id}
                },
                %DomainEvent{
                  type: :"run-attempt.updated",
                  thread_id: thread_id,
                  run_id: run.id,
                  occurred_at: now,
                  payload: %{attempt | status: :running, provider_turn_id: pturn.id}
                }
              ] ++ clear_startup_phase_event(proj, provider_session_id, now)
            else
              []
            end

          %{events: [turn_ev | lifecycle_events], effects: [], now: now}
      end)
    else
      :ok
    end
  end

  defp ingest_message_updated(sink, provider_session_id, msg, now, opts) do
    commit_under_lock(sink, msg.thread_id, opts, fn
      %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
        nil

      proj ->
        msg_ev = %DomainEvent{
          type: :"message.updated",
          thread_id: msg.thread_id,
          run_id: msg.run_id,
          occurred_at: now,
          payload: %{msg | updated_at: now}
        }

        phase_events = clear_startup_phase_event(proj, provider_session_id, now)

        %{events: [msg_ev | phase_events], effects: [], now: now}
    end)
  end

  defp ingest_runtime_request_updated(sink, event, req, now, opts) do
    thread_id =
      Map.get(event, :thread_id) ||
        find_thread_id_by_turn(sink.store, req.provider_turn_id)

    if is_binary(thread_id) do
      commit_under_lock(sink, thread_id, opts, fn
        %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
          nil

        proj ->
          run = find_run_for_turn_or_node(proj, req.provider_turn_id, req.node_id)

          req_ev = %DomainEvent{
            type: :"runtime-request.updated",
            thread_id: thread_id,
            run_id: run && run.id,
            occurred_at: now,
            payload: req
          }

          run_events =
            cond do
              is_nil(run) ->
                []

              req.status == :pending and run.status in [:starting, :running] ->
                [
                  %DomainEvent{
                    type: :"run.updated",
                    thread_id: thread_id,
                    run_id: run.id,
                    occurred_at: now,
                    payload: %{run | status: :waiting}
                  }
                ]

              req.status in [:resolved, :cancelled, :expired] and run.status == :waiting ->
                other_pending? =
                  Enum.any?(proj.runtime_requests, fn r ->
                    r.id != req.id and r.provider_turn_id == req.provider_turn_id and
                      r.status == :pending
                  end)

                if other_pending? do
                  []
                else
                  [
                    %DomainEvent{
                      type: :"run.updated",
                      thread_id: thread_id,
                      run_id: run.id,
                      occurred_at: now,
                      payload: %{run | status: :running}
                    }
                  ]
                end

              true ->
                []
            end

          %{events: [req_ev | run_events], effects: [], now: now}
      end)
    else
      :ok
    end
  end

  defp ingest_steer_updated(sink, thread_id, run_id, msg_id, steer_status, now, opts) do
    commit_under_lock(sink, thread_id, opts, fn
      %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
        nil

      proj ->
        case proj &&
               Enum.find(proj.turn_items, fn item ->
                 item.type == :user_message and item.run_id == run_id and
                   Map.get(item.payload, :message_id) == msg_id
               end) do
          nil ->
            nil

          %TurnItem{} = item ->
            updated = %{
              item
              | status: steer_status,
                completed_at: if(steer_status == :pending, do: nil, else: now),
                updated_at: now
            }

            ev = %DomainEvent{
              type: :"turn-item.updated",
              thread_id: thread_id,
              run_id: run_id,
              occurred_at: now,
              payload: updated
            }

            %{events: [ev], effects: [], now: now}
        end
    end)
  end

  defp ingest_turn_terminal(sink, _provider_session_id, terminal, now, opts) do
    provider_thread_id = Map.fetch!(terminal, :provider_thread_id)
    provider_turn_id = Map.fetch!(terminal, :provider_turn_id)
    status = Map.fetch!(terminal, :status)
    failure = Map.get(terminal, :failure)
    reason = Map.get(terminal, :reason)
    thread_disposition = Map.get(terminal, :thread_disposition, :reusable)
    retained_request_ids = MapSet.new(Map.get(terminal, :retained_runtime_request_ids, []))
    child_turns_continue? = Map.get(terminal, :child_turns_continue, false) == true
    prompt_dropped? = Map.get(terminal, :prompt_dropped, false) == true

    thread_id = resolve_thread_id(sink.store, terminal, provider_thread_id)

    if is_binary(thread_id) do
      commit_under_lock(sink, thread_id, opts, fn
        nil ->
          nil

        %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
          nil

        %ThreadProjection{} = proj ->
          pturn = Enum.find(proj.provider_turns, &(&1.id == provider_turn_id))
          attempt = pturn && Enum.find(proj.attempts, &(&1.id == pturn.run_attempt_id))

          run =
            (attempt && Enum.find(proj.runs, &(&1.id == attempt.run_id))) ||
              Enum.find(
                proj.runs,
                &(&1.provider_thread_id == provider_thread_id and
                    &1.status in [:starting, :running, :waiting])
              )

          # Ignore terminal events for already-superseded attempts (e.g. after restart_active)
          # or runs that already settled terminally (e.g. cancelled/rolled back).
          cond do
            attempt && attempt.status == :superseded ->
              nil

            run && Domain.run_terminal?(run.status) ->
              nil

            true ->
              settled_status = normalize_terminal_status(status)

              settled_item_status =
                if(settled_status == :completed, do: :completed, else: settled_status)

              run_id = run && run.id
              root_node_id = (run && run.root_node_id) || (pturn && pturn.node_id)

              # 1. Settle ProviderTurn
              pturn_events =
                if pturn do
                  [
                    %DomainEvent{
                      type: :"provider-turn.updated",
                      thread_id: thread_id,
                      run_id: run_id,
                      occurred_at: now,
                      payload: %{
                        pturn
                        | status: settled_status,
                          completed_at: now,
                          prompt_dropped: prompt_dropped?
                      }
                    }
                  ]
                else
                  []
                end

              # 2. Mark ProviderThread broken if disposition == :broken
              pthread_events =
                case Enum.find(proj.provider_threads, &(&1.id == provider_thread_id)) do
                  %ProviderThread{} = pt when thread_disposition == :broken ->
                    [
                      %DomainEvent{
                        type: :"provider-thread.updated",
                        thread_id: thread_id,
                        run_id: run_id,
                        provider_instance_id: pt.provider_instance_id,
                        occurred_at: now,
                        payload: %{pt | status: :broken, updated_at: now}
                      }
                    ]

                  _ ->
                    []
                end

              # 3. Settle RunAttempt and root ExecutionNode
              attempt_events =
                if attempt do
                  [
                    %DomainEvent{
                      type: :"run-attempt.updated",
                      thread_id: thread_id,
                      run_id: run_id,
                      occurred_at: now,
                      payload: %{attempt | status: settled_status, completed_at: now}
                    }
                  ]
                else
                  []
                end

              node_events =
                case Enum.find(proj.nodes, &(&1.id == root_node_id)) do
                  %ExecutionNode{} = node ->
                    [
                      %DomainEvent{
                        type: :"node.updated",
                        thread_id: thread_id,
                        run_id: run_id,
                        occurred_at: now,
                        payload: %{
                          node
                          | status: settled_status,
                            completed_at: now,
                            updated_at: now
                        }
                      }
                    ]

                  nil ->
                    []
                end

              # 4. Terminal settlement: settle all open TurnItems for this turn/run
              open_item_events =
                proj.turn_items
                |> Enum.filter(fn item ->
                  item.status in [:pending, :running] and
                    (item.provider_turn_id == provider_turn_id or
                       (is_binary(run_id) and item.run_id == run_id))
                end)
                |> Enum.map(fn item ->
                  %DomainEvent{
                    type: :"turn-item.updated",
                    thread_id: thread_id,
                    run_id: run_id,
                    occurred_at: now,
                    payload: %{
                      item
                      | status: settled_item_status,
                        completed_at: now,
                        updated_at: now
                    }
                  }
                end)

              # 5. Terminal settlement: settle streaming assistant messages
              open_msg_events =
                proj.messages
                |> Enum.filter(&(&1.streaming == true and &1.run_id == run_id))
                |> Enum.map(fn msg ->
                  %DomainEvent{
                    type: :"message.updated",
                    thread_id: thread_id,
                    run_id: run_id,
                    occurred_at: now,
                    payload: %{msg | streaming: false, updated_at: now}
                  }
                end)

              # 6. Terminal settlement: settle open Subagents unless child_turns_continue
              open_subagent_events =
                if child_turns_continue? do
                  []
                else
                  proj.subagents
                  |> Enum.filter(
                    &(&1.run_id == run_id and &1.status in [:pending, :running, :waiting])
                  )
                  |> Enum.map(fn sub ->
                    %DomainEvent{
                      type: :"subagent.updated",
                      thread_id: thread_id,
                      run_id: run_id,
                      occurred_at: now,
                      payload: %{
                        sub
                        | status: settled_item_status,
                          completed_at: now,
                          updated_at: now
                      }
                    }
                  end)
                end

              # 7. Terminal settlement: settle non-retained pending live RuntimeRequests
              open_request_events =
                proj.runtime_requests
                |> Enum.filter(fn req ->
                  req.status == :pending and
                    req.provider_turn_id == provider_turn_id and
                    not MapSet.member?(retained_request_ids, req.id)
                end)
                |> Enum.map(fn req ->
                  req_status = if(settled_status == :interrupted, do: :cancelled, else: :expired)

                  %DomainEvent{
                    type: :"runtime-request.updated",
                    thread_id: thread_id,
                    run_id: run_id,
                    occurred_at: now,
                    payload: %{req | status: req_status, resolved_at: now}
                  }
                end)

              # 8. Failure turn item when status == :failed
              failure_item_events =
                if settled_status == :failed and not is_nil(failure) do
                  next_ord =
                    Map.get(terminal, :failure_item_ordinal) ||
                      case proj.turn_items do
                        [] -> 1
                        items -> Enum.max_by(items, & &1.ordinal).ordinal + 1
                      end

                  fail_item =
                    Failure.make_failure_turn_item(%{
                      id: Map.get(terminal, :failure_item_id),
                      driver: Map.get(terminal, :driver, :unknown),
                      thread_id: thread_id,
                      run_id: run_id,
                      node_id: root_node_id,
                      provider_thread_id: provider_thread_id,
                      provider_turn_id: provider_turn_id,
                      item_ordinal: next_ord,
                      failure: failure,
                      retry: Map.get(terminal, :retry),
                      retry_started_at: Map.get(terminal, :retry_started_at),
                      occurred_at: now
                    })

                  [
                    %DomainEvent{
                      type: :"turn-item.updated",
                      thread_id: thread_id,
                      run_id: run_id,
                      occurred_at: now,
                      payload: fail_item
                    }
                  ]
                else
                  []
                end

              # 9. Decide post-turn checkpoint capture & Run settlement
              capture_checkpoint? =
                settled_status == :completed and
                  not is_nil(run) and
                  Keyword.get(opts, :capture_checkpoints, true)

              {scope_events, scope_id} =
                if capture_checkpoint? do
                  case proj.checkpoint_scopes do
                    [%CheckpointScope{id: sid} | _] ->
                      {[], sid}

                    [] ->
                      sid = Ids.checkpoint_scope_id()

                      scope = %CheckpointScope{
                        id: sid,
                        thread_id: thread_id,
                        workspace_root: proj.thread.worktree_path || ".",
                        created_at: now
                      }

                      {[
                         %DomainEvent{
                           type: :"checkpoint-scope.created",
                           thread_id: thread_id,
                           run_id: run_id,
                           occurred_at: now,
                           payload: scope
                         }
                       ], sid}
                  end
                else
                  {[], nil}
                end

              run_events =
                if run do
                  settled_run = %{
                    run
                    | status: settled_status,
                      completed_at: now,
                      failure: failure,
                      stop_reason: reason || run.stop_reason,
                      checkpoint_pending: capture_checkpoint?
                  }

                  [
                    %DomainEvent{
                      type: :"run.updated",
                      thread_id: thread_id,
                      run_id: run.id,
                      occurred_at: now,
                      payload: settled_run
                    }
                  ]
                else
                  []
                end

              checkpoint_effects =
                if capture_checkpoint? and is_binary(scope_id) do
                  [
                    %{
                      thread_id: thread_id,
                      request: %{
                        type: :"checkpoint.capture",
                        run_id: run.id,
                        scope_id: scope_id
                      }
                    }
                  ]
                else
                  []
                end

              # If no checkpoint capture is pending (e.g. failed/interrupted or checkpoints disabled),
              # automatically start the next unheld queued run immediately if one exists.
              usage_limit_failed? =
                settled_status == :failed and match?(%{class: :usage_limit}, failure)

              {queue_events, queue_effects} =
                if not capture_checkpoint? and settled_status != :interrupted and
                     not usage_limit_failed? do
                  maybe_promote_next_queued_run(proj, run_id, now)
                else
                  {[], []}
                end

              all_events =
                pturn_events ++
                  pthread_events ++
                  attempt_events ++
                  node_events ++
                  open_item_events ++
                  open_msg_events ++
                  open_subagent_events ++
                  open_request_events ++
                  failure_item_events ++
                  scope_events ++
                  run_events ++
                  queue_events

              %{
                events: all_events,
                effects: checkpoint_effects ++ queue_effects,
                now: now
              }
          end
      end)
    else
      :ok
    end
  end

  @doc """
  Builds events and effects to promote the next unheld `:queued` run on a thread
  into `:starting` once the previous run and its checkpoint capture settle.
  """
  @spec maybe_promote_next_queued_run(ThreadProjection.t(), String.t() | nil, DateTime.t()) ::
          {[DomainEvent.t()], [map()]}
  def maybe_promote_next_queued_run(
        %ThreadProjection{thread: thread} = proj,
        completed_run_id,
        now
      ) do
    other_active? =
      Enum.any?(proj.runs, fn r ->
        r.id != completed_run_id and
          Domain.decision_run_status(r) in [:preparing, :starting, :running, :waiting]
      end)

    if not is_nil(thread.deleted_at) or not is_nil(thread.archived_at) or other_active? do
      {[], []}
    else
      next_queued =
        proj.runs
        |> Enum.filter(&(&1.status == :queued and not &1.queue_held))
        |> Enum.sort_by(&{&1.queue_position || 999_999, &1.ordinal})
        |> List.first()

      case next_queued do
        nil ->
          {[], []}

        %Run{} = qrun ->
          target_instance_id = qrun.provider_instance_id || thread.provider_instance_id

          if Domain.usage_limit_holds_queue?(proj, target_instance_id, now) do
            {[], []}
          else
            root_node_id = qrun.root_node_id || Ids.node_id()
            attempt_id = Ids.run_attempt_id()

            started_run = %{
              qrun
              | status: :starting,
                root_node_id: root_node_id,
                active_attempt_id: attempt_id,
                queue_position: nil,
                started_at: now,
                work_started_at: now
            }

            attempt = %RunAttempt{
              id: attempt_id,
              run_id: qrun.id,
              attempt_ordinal: 1,
              root_node_id: root_node_id,
              provider_instance_id: target_instance_id,
              reason: :initial,
              status: :pending,
              started_at: now,
              started_modes: %{
                runtime_mode: thread.runtime_mode,
                interaction_mode: thread.interaction_mode
              }
            }

            root_node = %ExecutionNode{
              id: root_node_id,
              thread_id: thread.id,
              run_id: qrun.id,
              parent_node_id: nil,
              root_node_id: root_node_id,
              kind: :root_turn,
              status: :pending,
              started_at: now,
              updated_at: now
            }

            superseded_events =
              if qrun.fresh_context == true do
                Orchestrator.superseded_for_fresh_context_events(proj, thread.id, now)
              else
                []
              end

            events =
              superseded_events ++
                [
                  %DomainEvent{
                    type: :"run.updated",
                    thread_id: thread.id,
                    run_id: qrun.id,
                    occurred_at: now,
                    payload: started_run
                  },
                  %DomainEvent{
                    type: :"run-attempt.created",
                    thread_id: thread.id,
                    run_id: qrun.id,
                    occurred_at: now,
                    payload: attempt
                  },
                  %DomainEvent{
                    type: :"node.updated",
                    thread_id: thread.id,
                    run_id: qrun.id,
                    occurred_at: now,
                    payload: root_node
                  }
                ]

            effects = [
              %{thread_id: thread.id, request: %{type: :"provider-turn.start", run_id: qrun.id}}
            ]

            {events, effects}
          end
      end
    end
  end

  # --- Helpers ---

  defp clear_startup_phase_event(nil, _session_id, _now), do: []

  defp clear_startup_phase_event(
         %ThreadProjection{thread: thread, provider_sessions: sessions},
         session_id,
         now
       ) do
    case Enum.find(sessions, &(&1.id == session_id and not is_nil(&1.startup_phase))) do
      nil ->
        []

      %ProviderSession{} = ps ->
        [
          %DomainEvent{
            type: :"provider-session.updated",
            thread_id: thread.id,
            provider_instance_id: ps.provider_instance_id,
            occurred_at: now,
            payload: %{
              ps
              | startup_phase: nil,
                startup_phase_thread_id: nil,
                status: :running,
                updated_at: now
            }
          }
        ]
    end
  end

  defp resolve_thread_id(_store, %{thread_id: tid}, _pt_id) when is_binary(tid), do: tid

  defp resolve_thread_id(store, _event, provider_thread_id) do
    store
    |> Store.list_projections()
    |> Enum.find_value(fn proj ->
      if Enum.any?(proj.provider_threads, &(&1.id == provider_thread_id)), do: proj.thread.id
    end)
  end

  defp find_thread_id_by_turn(_store, nil), do: nil

  defp find_thread_id_by_turn(store, provider_turn_id) do
    store
    |> Store.list_projections()
    |> Enum.find_value(fn proj ->
      if Enum.any?(proj.provider_turns, &(&1.id == provider_turn_id)), do: proj.thread.id
    end)
  end

  defp find_run_for_turn_or_node(nil, _turn_id, _node_id), do: nil

  defp find_run_for_turn_or_node(%ThreadProjection{} = proj, turn_id, node_id) do
    pturn = turn_id && Enum.find(proj.provider_turns, &(&1.id == turn_id))
    attempt = pturn && Enum.find(proj.attempts, &(&1.id == pturn.run_attempt_id))

    (attempt && Enum.find(proj.runs, &(&1.id == attempt.run_id))) ||
      Enum.find(proj.runs, &(&1.root_node_id == node_id))
  end

  defp normalize_terminal_status(s) when s in [:completed, :interrupted, :failed, :cancelled],
    do: s

  defp normalize_terminal_status(_), do: :failed

  defp broadcast_ephemeral(pubsub, thread_id, msg) do
    Registry.dispatch(pubsub, :all, fn entries ->
      for {pid, _} <- entries, do: send(pid, msg)
    end)

    Registry.dispatch(pubsub, thread_id, fn entries ->
      for {pid, _} <- entries, do: send(pid, msg)
    end)
  end

  defp commit_ok({:ok, _}), do: :ok
  defp commit_ok({:duplicate, _}), do: :ok
  defp commit_ok({:error, _} = err), do: err

  defp commit_if_live_thread(sink, thread_id, opts, events, now) do
    commit_under_lock(sink, thread_id, opts, fn
      %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
        nil

      _proj ->
        %{events: events, effects: [], now: now}
    end)
  end

  defp commit_under_lock(sink, thread_id, opts, builder) when is_function(builder, 1) do
    case Keyword.get(opts, :orchestrator) do
      nil ->
        case builder.(Store.get_projection(sink.store, thread_id)) do
          nil ->
            :ok

          input ->
            commit_ok(
              EventSink.write_with_effects(
                sink,
                Map.merge(
                  %{thread_id: thread_id, events: [], effects: [], now: DateTime.utc_now()},
                  input
                )
              )
            )
        end

      orchestrator ->
        try do
          case Orchestrator.commit_under_lock(orchestrator, thread_id, builder) do
            {:ok, _} -> :ok
            :ok -> :ok
            {:error, {:duplicate, _}} -> :ok
            {:error, _} = err -> err
          end
        catch
          :exit, {:noproc, _} -> :ok
          :exit, {:normal, _} -> :ok
          :exit, {:shutdown, _} -> :ok
          :exit, {{:shutdown, _}, _} -> :ok
        end
    end
  end
end
