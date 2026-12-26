defmodule T3Code.Orchestration.EffectExecutor do
  @moduledoc """
  Executes committed outbox effects against `SessionManager`, `AdapterRegistry`,
  and `EventSink`, mirroring `OrchestrationEffectExecutorV2` plus
  `ProviderTurnStartService`, `ProviderTurnControlService`,
  `RuntimeRequestService`, `CheckpointCaptureService`, and
  `CheckpointRollbackService` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Domain.{
    Checkpoint,
    ContextHandoff,
    ConversationMessage,
    DomainEvent,
    OutboxEffect,
    ProviderThread,
    ProviderTurn,
    Run,
    RunAttempt,
    RuntimeRequest,
    ThreadProjection
  }

  alias T3Code.Contracts.{Domain, Failure, Ids, RuntimePolicy}

  alias T3Code.Orchestration.{
    CheckpointRestoreSafety,
    CheckpointRollbackService,
    ConversationHistory,
    EventSink,
    Orchestrator,
    ProviderEventIngestor,
    ProviderRuntimeRecoveryService,
    Store
  }

  alias T3Code.Provider.SessionManager

  defstruct [
    :store,
    :event_sink,
    :session_manager,
    :checkpoint_handler,
    :max_runtime_mode,
    :orchestrator
  ]

  @type t :: %__MODULE__{
          store: GenServer.server(),
          event_sink: EventSink.t(),
          session_manager: GenServer.server(),
          checkpoint_handler:
            (ThreadProjection.t(), Run.t(), String.t() -> {:ok, map()} | {:error, term()}) | nil,
          max_runtime_mode: RuntimePolicy.runtime_mode() | nil,
          orchestrator: GenServer.server() | nil
        }

  @spec new(keyword()) :: t()
  def new(opts) do
    %__MODULE__{
      store: Keyword.fetch!(opts, :store),
      event_sink: Keyword.fetch!(opts, :event_sink),
      session_manager: Keyword.fetch!(opts, :session_manager),
      checkpoint_handler: Keyword.get(opts, :checkpoint_handler),
      max_runtime_mode: Keyword.get(opts, :max_runtime_mode),
      orchestrator: Keyword.get(opts, :orchestrator)
    }
  end

  @doc """
  Commits a finalization built from the thread's projection at commit time,
  serialized against command dispatch by the orchestrator's lock.
  """
  @spec commit_finalization(t(), String.t(), (ThreadProjection.t() | nil -> map() | nil)) ::
          :ok | {:error, term()}
  def commit_finalization(%__MODULE__{} = exec, thread_id, builder) do
    case commit_finalization_result(exec, thread_id, builder) do
      {:ok, _} -> :ok
      :skipped -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp commit_finalization_result(%__MODULE__{orchestrator: nil} = exec, thread_id, builder) do
    case builder.(Store.get_projection(exec.store, thread_id)) do
      nil ->
        :skipped

      input ->
        commit =
          EventSink.write_with_effects(
            exec.event_sink,
            Map.merge(%{thread_id: thread_id, effects: [], now: DateTime.utc_now()}, input)
          )

        case commit do
          {:ok, committed} -> {:ok, committed}
          {:duplicate, receipt} -> {:error, {:duplicate, receipt}}
          {:error, reason} -> {:error, reason}
        end
    end
  end

  defp commit_finalization_result(%__MODULE__{orchestrator: orchestrator}, thread_id, builder) do
    case Orchestrator.commit_under_lock(orchestrator, thread_id, builder) do
      {:ok, committed} -> {:ok, committed}
      :ok -> :skipped
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Matches `isNonRetryableProviderTurnControlFailure` in `EffectWorker.ts`:
  never applied to `:"provider-turn.restart"`, only to `:"provider-turn.interrupt"`.
  """
  @spec non_retryable_control_failure?(atom(), term()) :: boolean()
  def non_retryable_control_failure?(:"provider-turn.interrupt", error) do
    text = to_string_error(error)

    Regex.match?(
      ~r/(is not active|hard teardown is already in progress|treating as already interrupted|treating as already stopped|turn_not_active|already_terminal)/i,
      text
    )
  end

  def non_retryable_control_failure?(_type, _error), do: false

  @spec execute(t(), OutboxEffect.t(), keyword()) :: :ok | {:error, term()}
  def execute(%__MODULE__{} = exec, %OutboxEffect{thread_id: thread_id, request: req}, opts \\ []) do
    case req do
      %{type: :"provider-turn.start", run_id: run_id} ->
        execute_turn_start(exec, thread_id, run_id, opts)

      %{type: :"provider-turn.steer"} = steer ->
        execute_turn_steer(exec, thread_id, steer)

      %{type: :"provider-turn.interrupt"} = intr ->
        execute_turn_interrupt(exec, thread_id, intr)

      %{type: :"provider-turn.restart"} = restart ->
        execute_turn_restart(exec, thread_id, restart, opts)

      %{type: :"runtime-request.respond"} = resp ->
        execute_runtime_request_respond(exec, thread_id, resp)

      %{type: :"provider-session.detach"} = detach ->
        execute_session_detach(exec, thread_id, detach)

      %{type: :"provider-session.apply-model-selection"} ->
        :ok

      %{type: :"provider-session.apply-thread-title"} ->
        :ok

      %{type: :"checkpoint.capture", run_id: run_id, scope_id: scope_id} ->
        execute_checkpoint_capture(exec, thread_id, run_id, scope_id)

      %{type: :"provider-thread.rollback"} = rb ->
        execute_rollback(exec, thread_id, rb)

      %{type: :"provider-runtime.continue"} = cont ->
        ProviderRuntimeRecoveryService.execute_continue(exec, thread_id, cont)

      %{type: type}
      when type in [
             :"thread-content.purge",
             :"scheduled-tasks.cleanup",
             :"terminal.cleanup",
             :"preview.cleanup",
             :"attachment.cleanup",
             :"thread-title.generate"
           ] ->
        :ok

      %{type: other} ->
        {:error, {:unknown_effect_type, other}}
    end
  end

  @doc """
  Settles a `:starting` run as `:failed` when its last retry attempt is exhausted.
  """
  @spec fail_starting_run(t(), String.t(), String.t(), term()) :: :ok
  def fail_starting_run(%__MODULE__{} = exec, thread_id, run_id, reason) do
    now = DateTime.utc_now()
    failure = Failure.classify(to_string_error(reason))

    _ =
      commit_finalization(exec, thread_id, fn
        %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
          nil

        %ThreadProjection{} = proj ->
          case Enum.find(proj.runs, &(&1.id == run_id and &1.status == :starting)) do
            nil ->
              nil

            %Run{} = run ->
              attempt = Enum.find(proj.attempts, &(&1.id == run.active_attempt_id))

              run_events =
                [
                  %DomainEvent{
                    type: :"run.updated",
                    thread_id: thread_id,
                    run_id: run.id,
                    occurred_at: now,
                    payload: %{run | status: :failed, failure: failure, completed_at: now}
                  }
                ] ++
                  if attempt do
                    [
                      %DomainEvent{
                        type: :"run-attempt.updated",
                        thread_id: thread_id,
                        run_id: run.id,
                        occurred_at: now,
                        payload: %{attempt | status: :failed, completed_at: now}
                      }
                    ]
                  else
                    []
                  end

              {queue_events, queue_effects} =
                if failure.class == :usage_limit do
                  {[], []}
                else
                  ProviderEventIngestor.maybe_promote_next_queued_run(proj, run.id, now)
                end

              %{events: run_events ++ queue_events, effects: queue_effects, now: now}
          end

        nil ->
          nil
      end)

    :ok
  end

  @doc """
  Clears `checkpoint_pending` on a run whose `checkpoint.capture` effect exhausted
  its retries and advances the next unheld queued run if appropriate.

  Mirrors `reactAfterFailedCapture` in `Orchestrator.ts` (T3 Code v0.1.17).
  """
  @spec fail_checkpoint_capture(t(), String.t(), String.t(), term()) :: :ok
  def fail_checkpoint_capture(%__MODULE__{} = exec, thread_id, run_id, _reason) do
    now = DateTime.utc_now()

    _ =
      commit_finalization(exec, thread_id, fn
        nil ->
          nil

        %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
          nil

        %ThreadProjection{} = current ->
          case Enum.find(current.runs, &(&1.id == run_id)) do
            nil ->
              nil

            %Run{status: status} when status in [:rolled_back, :cancelled] ->
              nil

            %Run{checkpoint_pending: false} ->
              nil

            %Run{} = run ->
              clear_ev = %DomainEvent{
                type: :"run.updated",
                thread_id: thread_id,
                run_id: run.id,
                occurred_at: now,
                payload: %{run | checkpoint_pending: false}
              }

              # Mirrors Orchestrator.ts: a newer started run has its own reaction decide on the queue.
              latest_started = Domain.latest_started_run(current.runs)

              {queue_events, queue_effects} =
                if latest_started && latest_started.id == run.id do
                  ProviderEventIngestor.maybe_promote_next_queued_run(current, run.id, now)
                else
                  {[], []}
                end

              %{events: [clear_ev | queue_events], effects: queue_effects, now: now}
          end
      end)

    :ok
  end

  # --- Effect Implementations ---

  defp execute_turn_start(exec, thread_id, run_id, _opts) do
    now = DateTime.utc_now()

    with %ThreadProjection{thread: thread} = proj <-
           Store.get_projection(exec.store, thread_id) || {:error, :thread_not_found},
         true <- is_nil(thread.deleted_at) || :skip_non_starting,
         %Run{status: :starting} = run <-
           Enum.find(proj.runs, &(&1.id == run_id)) || :skip_non_starting,
         %RunAttempt{} = attempt <-
           Enum.find(proj.attempts, &(&1.id == run.active_attempt_id)) ||
             {:error, :attempt_not_found},
         %ConversationMessage{} = user_msg <-
           Enum.find(proj.messages, &(&1.id == run.user_message_id)) ||
             {:error, :user_message_not_found} do
      policy =
        RuntimePolicy.new(
          runtime_mode: thread.runtime_mode,
          interaction_mode: thread.interaction_mode,
          cwd: thread.worktree_path,
          max_runtime_mode: exec.max_runtime_mode
        )

      with {:ok, live_session} <-
             SessionManager.acquire_session(
               exec.session_manager,
               run.provider_instance_id,
               thread_id,
               policy
             ),
           {handoff, pending_fork_transfer} <- resolve_handoff_and_fork(proj, run),
           {:ok, provider_thread, handoff, handoff_events} <-
             ensure_or_resume_provider_thread(
               exec,
               live_session,
               proj,
               run,
               policy,
               handoff,
               pending_fork_transfer,
               now
             ),
           :ok <-
             SessionManager.mark_thread_loaded(
               exec.session_manager,
               live_session.id,
               provider_thread
             ) do
        provider_turn_id = Ids.provider_turn_id()

        # Commit session/thread/turn binding under the orchestrator lock BEFORE sending the
        # prompt to the provider, re-checking that the thread was not deleted and the run
        # is still `:starting` on this attempt (mirrors ProviderTurnStartService.ts:966).
        bind_result =
          commit_finalization_result(exec, thread_id, fn
            %ThreadProjection{thread: %{deleted_at: nil}} = current ->
              current_run = Enum.find(current.runs, &(&1.id == run_id))
              current_attempt = Enum.find(current.attempts, &(&1.id == attempt.id))

              if match?(%Run{status: :starting}, current_run) and
                   current_run.active_attempt_id == attempt.id and
                   not is_nil(current_attempt) do
                provider_turn = %ProviderTurn{
                  id: provider_turn_id,
                  provider_thread_id: provider_thread.id,
                  node_id: current_run.root_node_id,
                  run_attempt_id: current_attempt.id,
                  ordinal: next_provider_turn_ordinal(current, provider_thread.id),
                  status: :pending,
                  started_at: now
                }

                updated_run = %{
                  current_run
                  | provider_thread_id: provider_thread.id,
                    context_handoff_id: handoff && handoff.id
                }

                updated_attempt = %{
                  current_attempt
                  | provider_thread_id: provider_thread.id,
                    provider_turn_id: provider_turn_id
                }

                bind_events =
                  [
                    %DomainEvent{
                      type: :"provider-session.updated",
                      thread_id: thread_id,
                      run_id: current_run.id,
                      provider_instance_id: live_session.instance_id,
                      occurred_at: now,
                      payload: %{live_session.provider_session | updated_at: now}
                    },
                    %DomainEvent{
                      type: :"provider-thread.updated",
                      thread_id: thread_id,
                      run_id: current_run.id,
                      provider_instance_id: live_session.instance_id,
                      occurred_at: now,
                      payload: provider_thread
                    },
                    %DomainEvent{
                      type: :"provider-turn.updated",
                      thread_id: thread_id,
                      run_id: current_run.id,
                      provider_instance_id: live_session.instance_id,
                      occurred_at: now,
                      payload: provider_turn
                    },
                    %DomainEvent{
                      type: :"run.updated",
                      thread_id: thread_id,
                      run_id: current_run.id,
                      occurred_at: now,
                      payload: updated_run
                    },
                    %DomainEvent{
                      type: :"run-attempt.updated",
                      thread_id: thread_id,
                      run_id: current_run.id,
                      occurred_at: now,
                      payload: updated_attempt
                    }
                  ] ++ handoff_events

                %{events: bind_events, effects: [], now: now}
              else
                nil
              end

            _ ->
              nil
          end)

        case bind_result do
          :skipped ->
            :ok

          {:error, reason} ->
            {:error, reason}

          {:ok, _} ->
            SessionManager.track_active_run(exec.session_manager, live_session.id, %{
              thread_id: thread_id,
              run_id: run.id,
              run_ordinal: run.ordinal,
              provider_thread_id: provider_thread.id,
              provider_thread: provider_thread,
              provider_turn_id: provider_turn_id
            })

            start_input = %{
              thread_id: thread_id,
              run_id: run.id,
              run_ordinal: run.ordinal,
              attempt_id: attempt.id,
              root_node_id: run.root_node_id,
              provider_thread: provider_thread,
              provider_turn_id: provider_turn_id,
              message: %{
                message_id: user_msg.id,
                text: user_msg.text,
                attachments: user_msg.attachments,
                created_by: user_msg.created_by,
                creation_source: user_msg.creation_source
              },
              model_selection: run.model_selection,
              runtime_policy: policy,
              turn_active?: fn ->
                bound_turn_active?(exec.store, thread_id, run.id, attempt.id, provider_turn_id)
              end,
              handoff_context:
                handoff &&
                  %{handoff_id: handoff.id, summary: handoff.summary, messages: handoff.messages}
            }

            case live_session.module.start_turn(live_session.pid, start_input) do
              :ok ->
                :ok

              {:error, reason} ->
                SessionManager.untrack_active_run(
                  exec.session_manager,
                  live_session.id,
                  provider_turn_id,
                  forget_loaded: true
                )

                {:error, reason}
            end
        end
      end
    else
      :skip_non_starting -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  # A local callback can arrive after a cancellation commits and before detach runs.
  defp bound_turn_active?(store, thread_id, run_id, attempt_id, provider_turn_id) do
    case Store.get_projection(store, thread_id) do
      %ThreadProjection{thread: %{deleted_at: nil}, runs: runs, provider_turns: turns} ->
        Enum.any?(runs, fn run ->
          run.id == run_id and run.active_attempt_id == attempt_id and
            run.status in [:starting, :running, :waiting]
        end) and
          Enum.any?(turns, fn turn ->
            turn.id == provider_turn_id and turn.status in [:pending, :running]
          end)

      _ ->
        false
    end
  end

  defp execute_turn_steer(exec, thread_id, steer) do
    with %ThreadProjection{} = proj <-
           Store.get_projection(exec.store, thread_id) || {:error, :thread_not_found},
         {:ok, live_session} <-
           SessionManager.get_session(exec.session_manager, steer.provider_session_id),
         %ProviderThread{} = pt <-
           Enum.find(proj.provider_threads, &(&1.id == steer.provider_thread_id)) ||
             {:error, :provider_thread_not_found},
         %ConversationMessage{} = msg <-
           Enum.find(proj.messages, &(&1.id == steer.message_id)) || {:error, :message_not_found} do
      if function_exported?(live_session.module, :steer_turn, 2) do
        live_session.module.steer_turn(live_session.pid, %{
          thread_id: thread_id,
          run_id: msg.run_id,
          provider_thread: pt,
          provider_turn_id: steer.provider_turn_id,
          message: %{message_id: msg.id, text: msg.text, attachments: msg.attachments},
          model_selection: Map.get(steer, :model_selection)
        })
      else
        {:error, :steer_turn_not_implemented}
      end
    end
  end

  defp execute_turn_interrupt(exec, thread_id, intr) do
    with %ThreadProjection{} = proj <-
           Store.get_projection(exec.store, thread_id) || {:error, :thread_not_found},
         {:ok, live_session} <-
           SessionManager.get_session(exec.session_manager, intr.provider_session_id),
         %ProviderThread{} = pt <-
           Enum.find(proj.provider_threads, &(&1.id == intr.provider_thread_id)) ||
             {:error, :provider_thread_not_found} do
      live_session.module.interrupt_turn(live_session.pid, %{
        thread_id: thread_id,
        provider_thread: pt,
        provider_turn_id: intr.provider_turn_id,
        subagent: Map.get(intr, :subagent)
      })
    else
      {:error, :not_found} ->
        # Session already closed/detached: treat interrupt as already stopped.
        :ok

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp execute_turn_restart(exec, thread_id, restart, opts) do
    # 1. Best-effort interrupt of superseded turn
    _ =
      execute_turn_interrupt(exec, thread_id, %{
        provider_session_id: restart.provider_session_id,
        provider_thread_id: restart.provider_thread_id,
        provider_turn_id: restart.provider_turn_id
      })

    # 2. Start the new attempt on the run
    execute_turn_start(exec, thread_id, restart.run_id, opts)
  end

  defp execute_runtime_request_respond(exec, thread_id, %{
         provider_session_id: session_id,
         request_id: request_id
       }) do
    with %ThreadProjection{thread: %{deleted_at: nil}, runtime_requests: requests} <-
           Store.get_projection(exec.store, thread_id),
         %RuntimeRequest{status: :resolved, response_capability: {:live, ^session_id, _}} =
           request <-
           Enum.find(requests, &(&1.id == request_id)),
         {:ok, live_session} <- SessionManager.get_session(exec.session_manager, session_id) do
      case live_session.module.respond_to_runtime_request(live_session.pid, %{
             thread_id: thread_id,
             request_id: request.id,
             native_request_ref: request.native_request_ref,
             decision: request.decision,
             feedback: request.feedback,
             answers: request.answers
           }) do
        {:error, :runtime_request_not_pending} -> :ok
        result -> result
      end
    else
      _ -> :ok
    end
  end

  defp execute_session_detach(exec, thread_id, detach) do
    reason = Map.get(detach, :detail)

    with :ok <-
           SessionManager.detach(exec.session_manager, detach.provider_session_id,
             thread_id: thread_id,
             reason: reason
           ) do
      now = DateTime.utc_now()

      commit_finalization(exec, thread_id, fn
        %ThreadProjection{} = proj ->
          session = Enum.find(proj.provider_sessions, &(&1.id == detach.provider_session_id))

          if session && session.status != :closed do
            ev = %DomainEvent{
              type: :"provider-session.detached",
              thread_id: thread_id,
              provider_instance_id: session.provider_instance_id,
              occurred_at: now,
              payload: %{provider_session_id: session.id, reason: reason}
            }

            %{events: [ev], effects: [], now: now}
          end

        nil ->
          nil
      end)
    end
  end

  defp execute_checkpoint_capture(exec, thread_id, run_id, scope_id) do
    now = DateTime.utc_now()

    case Store.get_projection(exec.store, thread_id) do
      nil ->
        :ok

      %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
        :ok

      %ThreadProjection{} = proj ->
        case Enum.find(proj.runs, &(&1.id == run_id)) do
          nil ->
            :ok

          %Run{status: :rolled_back} ->
            # Discard capture if conversation-only rollback already rolled back this run.
            :ok

          %Run{} = run ->
            capture_result =
              if is_function(exec.checkpoint_handler, 3) do
                exec.checkpoint_handler.(proj, run, scope_id)
              else
                {:ok,
                 %{
                   git_ref: "refs/t3code/checkpoints/#{thread_id}/#{run.ordinal}",
                   tree_sha: nil,
                   files_changed: []
                 }}
              end

            with {:ok, meta} <- capture_result do
              cp_ev = %DomainEvent{
                type: :"checkpoint.captured",
                thread_id: thread_id,
                run_id: run.id,
                occurred_at: now,
                payload: %Checkpoint{
                  id: Ids.checkpoint_id(),
                  thread_id: thread_id,
                  scope_id: scope_id,
                  run_id: run.id,
                  git_ref: Map.get(meta, :git_ref),
                  tree_sha: Map.get(meta, :tree_sha),
                  files_changed: Map.get(meta, :files_changed, []),
                  captured_at: now
                }
              }

              # Git captured outside the command lock: Stop, `queued-run.cancel`
              # and fresh dispatches may have committed since `proj` was read.
              # Decide the queue advance from the projection at commit time
              # (CheckpointCaptureService.ts: "reread under their lock before
              # finalizing"), so a cancelled run never starts and a message
              # queued during capture is not left stranded.
              commit_finalization(exec, thread_id, fn
                %ThreadProjection{thread: %{deleted_at: deleted_at}}
                when not is_nil(deleted_at) ->
                  nil

                %ThreadProjection{} = current ->
                  case Enum.find(current.runs, &(&1.id == run_id)) do
                    nil ->
                      nil

                    # A conversation-only rollback or cancellation may land while Git captures.
                    %Run{status: status} when status in [:rolled_back, :cancelled] ->
                      nil

                    %Run{checkpoint_pending: false} ->
                      nil

                    %Run{} = current_run ->
                      if current_run.active_attempt_id != run.active_attempt_id do
                        nil
                      else
                        {queue_events, queue_effects} =
                          ProviderEventIngestor.maybe_promote_next_queued_run(
                            current,
                            run_id,
                            now
                          )

                        %{events: [cp_ev | queue_events], effects: queue_effects, now: now}
                      end
                  end

                nil ->
                  nil
              end)
            end
        end
    end
  end

  defp execute_rollback(exec, thread_id, rb) do
    now = DateTime.utc_now()

    with %ThreadProjection{thread: thread} = proj <-
           Store.get_projection(exec.store, thread_id) || {:error, :thread_not_found},
         %Checkpoint{} = checkpoint <-
           Enum.find(proj.checkpoints, &(&1.id == rb.checkpoint_id)) ||
             {:error, :checkpoint_not_found},
         %Run{} = target_run <-
           Enum.find(proj.runs, &(&1.id == checkpoint.run_id)) || {:error, :run_not_found},
         %ProviderThread{} = pt <-
           Enum.find(proj.provider_threads, &(&1.id == rb.provider_thread_id)) ||
             {:error, :provider_thread_not_found} do
      real_file_restore? =
        Map.get(rb, :restore_files, false) == true and
          (is_function(exec.checkpoint_handler, 3) or is_binary(checkpoint.tree_sha))

      other_projections = if real_file_restore?, do: Store.list_projections(exec.store), else: []
      scope_cwd = resolve_checkpoint_scope_cwd(proj, checkpoint)

      safety_result =
        if real_file_restore? do
          CheckpointRestoreSafety.check_isolated(proj, scope_cwd,
            other_projections: other_projections
          )
        else
          :ok
        end

      case safety_result do
        {:error, {:unsafe_restore, _reason, message}} ->
          commit_rollback_failure(exec, thread_id, message, now)

        :ok ->
          perform_rollback(
            exec,
            thread_id,
            thread,
            proj,
            checkpoint,
            target_run,
            pt,
            real_file_restore?,
            other_projections,
            now
          )
      end
    end
  end

  defp perform_rollback(
         exec,
         thread_id,
         thread,
         proj,
         checkpoint,
         target_run,
         pt,
         real_file_restore?,
         other_projections,
         now
       ) do
    policy =
      RuntimePolicy.new(
        runtime_mode: thread.runtime_mode,
        interaction_mode: thread.interaction_mode,
        cwd: thread.worktree_path,
        max_runtime_mode: exec.max_runtime_mode
      )

    with {:ok, live_session} <-
           SessionManager.acquire_session(
             exec.session_manager,
             pt.provider_instance_id,
             thread_id,
             policy
           ),
         true <-
           function_exported?(live_session.module, :rollback_thread, 2) ||
             {:error, :rollback_not_implemented},
         {:ok, _snapshot} <-
           live_session.module.rollback_thread(live_session.pid, %{
             thread_id: thread_id,
             provider_thread: pt,
             target_turn_ordinal: target_run.ordinal,
             checkpoint_id: checkpoint.id
           }) do
      restore_result =
        if real_file_restore? do
          CheckpointRollbackService.restore_checkpoint(proj, checkpoint.id,
            mode: :restore_files,
            other_projections: other_projections
          )
        else
          CheckpointRollbackService.restore_checkpoint(proj, checkpoint.id,
            mode: :conversation_only
          )
        end

      case restore_result do
        {:ok, _restore_meta} ->
          commit_finalization(exec, thread_id, fn
            %ThreadProjection{thread: %{deleted_at: nil}} = current ->
              rolled_back_events =
                current.runs
                |> Enum.filter(&(&1.ordinal > target_run.ordinal and &1.status != :rolled_back))
                |> Enum.map(fn r ->
                  %DomainEvent{
                    type: :"run.updated",
                    thread_id: thread_id,
                    run_id: r.id,
                    occurred_at: now,
                    payload: %{r | status: :rolled_back, checkpoint_pending: false}
                  }
                end)

              clear_ev = %DomainEvent{
                type: :"thread.updated",
                thread_id: thread_id,
                occurred_at: now,
                payload: %{rollback_request_id: nil, rollback_failure: nil}
              }

              %{events: rolled_back_events ++ [clear_ev], effects: [], now: now}

            _ ->
              nil
          end)

        {:error, reason} ->
          commit_rollback_failure(exec, thread_id, format_rollback_failure(reason), now)
      end
    end
  end

  defp resolve_checkpoint_scope_cwd(%ThreadProjection{} = proj, %Checkpoint{} = checkpoint) do
    case Enum.find(proj.checkpoint_scopes || [], &(&1.id == checkpoint.scope_id)) do
      %{workspace_root: root} when is_binary(root) and root != "" -> root
      _ -> proj.thread.worktree_path
    end
  end

  defp commit_rollback_failure(exec, thread_id, message, now) do
    commit_finalization(exec, thread_id, fn
      %ThreadProjection{thread: %{deleted_at: nil}} ->
        clear_ev = %DomainEvent{
          type: :"thread.updated",
          thread_id: thread_id,
          occurred_at: now,
          payload: %{rollback_request_id: nil, rollback_failure: message}
        }

        %{events: [clear_ev], effects: [], now: now}

      _ ->
        nil
    end)
  end

  defp format_rollback_failure({:unsafe_restore, _reason, message}) when is_binary(message),
    do: message

  defp format_rollback_failure(reason), do: to_string_error(reason)

  # --- Provider Thread Resolution ---

  defp resolve_handoff_and_fork(%ThreadProjection{} = _proj, %Run{fresh_context: true}),
    do: {nil, nil}

  defp resolve_handoff_and_fork(%ThreadProjection{thread: thread} = proj, %Run{} = run) do
    pending_fork =
      Enum.find(proj.context_transfers, fn xfr ->
        xfr.type == :fork and xfr.target_thread_id == thread.id and xfr.status == :pending
      end)

    superseded_handoff_ids =
      proj.context_transfers
      |> Enum.filter(&(&1.status == :superseded and is_binary(&1.handoff_id)))
      |> MapSet.new(& &1.handoff_id)

    ready_handoff =
      if is_nil(active_provider_thread(proj, run)) do
        Enum.find(Enum.reverse(proj.context_handoffs), fn h ->
          h.status == :ready and
            h.target_provider_instance_id == run.provider_instance_id and
            not MapSet.member?(superseded_handoff_ids, h.id)
        end)
      else
        nil
      end

    {ready_handoff, pending_fork}
  end

  defp active_provider_thread(%ThreadProjection{thread: thread} = proj, %Run{} = run) do
    if not run.fresh_context and is_binary(thread.active_provider_thread_id) do
      Enum.find(proj.provider_threads, fn pt ->
        pt.id == thread.active_provider_thread_id and
          pt.provider_instance_id == run.provider_instance_id and
          pt.status == :active
      end)
    else
      nil
    end
  end

  defp ensure_or_resume_provider_thread(
         exec,
         live_session,
         %ThreadProjection{thread: thread} = proj,
         %Run{} = run,
         policy,
         handoff,
         pending_fork,
         now
       ) do
    existing_pt = active_provider_thread(proj, run)

    cond do
      not is_nil(existing_pt) ->
        load_provider_thread(exec, live_session, proj, existing_pt, run, policy, handoff, now)

      not is_nil(pending_fork) and pending_fork.resolution == :native_fork and
          function_exported?(live_session.module, :fork_thread, 2) ->
        source_proj = Store.get_projection(exec.store, pending_fork.source_thread_id)
        source_point = pending_fork.source_point || %{}
        source_pt_id = Map.get(source_point, :provider_thread_id)

        source_pt =
          source_proj && Enum.find(source_proj.provider_threads, &(&1.id == source_pt_id))

        if source_pt && source_pt.provider_instance_id == live_session.instance_id do
          new_pt_id = Ids.provider_thread_id()
          lookup = &Store.get_projection(exec.store, &1)

          fork_point =
            source_point
            |> Map.put(:thread_id, pending_fork.source_thread_id)
            |> Map.put(:provider_thread_id, source_pt.id)

          source_run =
            source_proj &&
              Enum.find(source_proj.runs, &(&1.id == Map.get(fork_point, :run_id)))

          source_attempt =
            source_run &&
              Enum.find(source_proj.attempts, &(&1.id == source_run.active_attempt_id))

          source_provider_turn_id = source_attempt && source_attempt.provider_turn_id
          inherited_history = ConversationHistory.inherited_fork_history(fork_point, lookup)

          case live_session.module.fork_thread(live_session.pid, %{
                 source_provider_thread: source_pt,
                 target_app_thread_id: thread.id,
                 target_provider_thread_id: new_pt_id,
                 from_provider_turn_id: source_provider_turn_id,
                 from_run_ordinal: Map.get(fork_point, :run_ordinal),
                 conversation_history: inherited_history
               }) do
            {:ok, forked_pt} ->
              transfer_ev = %DomainEvent{
                type: :"context-transfer.updated",
                thread_id: thread.id,
                run_id: run.id,
                occurred_at: now,
                payload: %{pending_fork | status: :completed, updated_at: now}
              }

              {:ok,
               %{
                 forked_pt
                 | id: new_pt_id,
                   app_thread_id: thread.id,
                   provider_session_id: live_session.id,
                   provider_instance_id: live_session.instance_id,
                   first_run_ordinal: run.ordinal,
                   last_run_ordinal: run.ordinal,
                   forked_from: fork_point,
                   updated_at: now
               }, handoff, [transfer_ev]}

            {:error, :native_thread_unavailable} ->
              fallback_handoff =
                handoff || fork_fallback_handoff(thread, source_pt, inherited_history, now)

              fallback_transfer = %{
                pending_fork
                | resolution: :handoff,
                  handoff_id: fallback_handoff && fallback_handoff.id
              }

              create_fresh_provider_thread(
                live_session,
                thread,
                run,
                policy,
                fallback_handoff,
                fallback_transfer,
                now,
                new_pt_id
              )

            {:error, _} = error ->
              error
          end
        else
          create_fresh_provider_thread(
            live_session,
            thread,
            run,
            policy,
            handoff,
            pending_fork,
            now
          )
        end

      true ->
        create_fresh_provider_thread(
          live_session,
          thread,
          run,
          policy,
          handoff,
          pending_fork,
          now
        )
    end
  end

  defp load_provider_thread(exec, live, proj, pt, run, policy, handoff, now) do
    if SessionManager.thread_loaded?(live, pt) do
      {:ok, %{pt | last_run_ordinal: run.ordinal, updated_at: now}, nil, []}
    else
      history =
        ConversationHistory.provider_thread_history(
          proj,
          pt,
          run.ordinal,
          &Store.get_projection(exec.store, &1)
        )

      result =
        live.module.resume_thread(live.pid, %{
          provider_thread: pt,
          thread_id: proj.thread.id,
          model_selection: run.model_selection,
          runtime_policy: policy,
          conversation_history: history
        })

      case result do
        {:ok, resumed} ->
          {:ok,
           %{
             resumed
             | provider_session_id: live.id,
               last_run_ordinal: run.ordinal,
               forked_from: resumed.forked_from || pt.forked_from,
               updated_at: now
           }, nil, []}

        {:error, :native_thread_unavailable} ->
          handoff = handoff || recovery_handoff(pt, history, now)

          with {:ok, replacement, handoff, events} <-
                 create_fresh_provider_thread(
                   live,
                   proj.thread,
                   run,
                   policy,
                   handoff,
                   nil,
                   now,
                   pt.id
                 ) do
            {:ok,
             %{
               replacement
               | created_at: pt.created_at || replacement.created_at,
                 first_run_ordinal: pt.first_run_ordinal || run.ordinal,
                 handoff_ids: Enum.uniq((pt.handoff_ids || []) ++ replacement.handoff_ids),
                 forked_from: pt.forked_from
             }, handoff, events}
          end

        {:error, _} = error ->
          error
      end
    end
  end

  defp fork_fallback_handoff(_thread, _source_pt, [], _now), do: nil

  defp fork_fallback_handoff(thread, source_pt, history, now) do
    messages = Enum.flat_map(history, & &1.messages)

    %ContextHandoff{
      id: Ids.context_handoff_id(),
      thread_id: thread.id,
      source_provider_instance_id: source_pt.provider_instance_id,
      target_provider_instance_id: thread.provider_instance_id,
      source_provider_thread_id: source_pt.id,
      summary: ContextHandoff.summarize_messages(messages),
      messages: messages,
      created_at: now,
      updated_at: now
    }
  end

  defp recovery_handoff(_pt, [], _now), do: nil

  defp recovery_handoff(pt, history, now) do
    messages = Enum.flat_map(history, & &1.messages)

    %ContextHandoff{
      id: Ids.context_handoff_id(),
      thread_id: pt.app_thread_id,
      source_provider_instance_id: pt.provider_instance_id,
      target_provider_instance_id: pt.provider_instance_id,
      source_provider_thread_id: pt.id,
      summary: ContextHandoff.summarize_messages(messages),
      messages: messages,
      created_at: now,
      updated_at: now
    }
  end

  defp create_fresh_provider_thread(
         live_session,
         thread,
         run,
         policy,
         handoff,
         pending_fork,
         now,
         new_pt_id \\ Ids.provider_thread_id()
       ) do
    ensure_input = %{
      app_thread_id: thread.id,
      provider_thread_id: new_pt_id,
      provider_session_id: live_session.id,
      model_selection: run.model_selection,
      runtime_policy: policy,
      handoff_context:
        handoff && %{handoff_id: handoff.id, summary: handoff.summary, messages: handoff.messages}
    }

    with {:ok, %ProviderThread{} = pt} <-
           live_session.module.ensure_thread(live_session.pid, ensure_input) do
      handoff_ids =
        if handoff,
          do: Enum.uniq((pt.handoff_ids || []) ++ [handoff.id]),
          else: pt.handoff_ids || []

      handoff_ev =
        if handoff do
          [
            %DomainEvent{
              type: :"context-handoff.updated",
              thread_id: thread.id,
              run_id: run.id,
              provider_instance_id: live_session.instance_id,
              occurred_at: now,
              payload: %{handoff | status: :applied, updated_at: now}
            }
          ]
        else
          []
        end

      transfer_ev =
        if pending_fork do
          [
            %DomainEvent{
              type: :"context-transfer.updated",
              thread_id: thread.id,
              run_id: run.id,
              provider_instance_id: live_session.instance_id,
              occurred_at: now,
              payload: %{pending_fork | status: :completed, updated_at: now}
            }
          ]
        else
          []
        end

      final_pt = %{
        pt
        | id: new_pt_id,
          app_thread_id: thread.id,
          provider_session_id: live_session.id,
          provider_instance_id: live_session.instance_id,
          driver: live_session.driver,
          status: :active,
          first_run_ordinal: run.ordinal,
          last_run_ordinal: run.ordinal,
          handoff_ids: handoff_ids,
          created_at: pt.created_at || now,
          updated_at: now
      }

      {:ok, final_pt, handoff, handoff_ev ++ transfer_ev}
    end
  end

  defp next_provider_turn_ordinal(%ThreadProjection{provider_turns: turns}, provider_thread_id) do
    turns
    |> Enum.filter(&(&1.provider_thread_id == provider_thread_id))
    |> case do
      [] -> 1
      list -> Enum.max_by(list, & &1.ordinal).ordinal + 1
    end
  end

  defp to_string_error(err) when is_binary(err), do: err
  defp to_string_error(err), do: inspect(err)
end
