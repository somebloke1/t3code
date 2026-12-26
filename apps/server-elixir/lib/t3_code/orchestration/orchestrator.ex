defmodule T3Code.Orchestration.Orchestrator do
  @moduledoc """
  Pure command decider and per-thread serialized command dispatcher mirroring
  `apps/server/src/orchestration-v2/Orchestrator.ts` in T3 Code v0.1.17.

  Architectural invariants:
  - `decide/3` is completely pure: zero I/O, deterministic given `(command, projection, ctx)`.
  - Reads declared `T3Code.Contracts.Capabilities`, never provider driver names.
  - Serializes command dispatch per thread and commits `(events, projections, receipt, effects)`
    atomically through `T3Code.Orchestration.EventSink`.
  - Returning `{:ok, receipt}` means intent committed durably; side effects execute
    asynchronously on `EffectWorker` lanes.
  """

  use GenServer

  alias T3Code.Contracts.Capabilities
  alias T3Code.Contracts.Domain

  alias T3Code.Contracts.Domain.{
    AppThread,
    ContextHandoff,
    ContextTransfer,
    ConversationMessage,
    DomainEvent,
    ExecutionNode,
    ProviderThread,
    Run,
    RunAttempt,
    RuntimeRequest,
    Subagent,
    ThreadProjection,
    TurnItem
  }

  alias T3Code.Contracts.Ids
  alias T3Code.Contracts.RuntimePolicy
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.{ContextHandoffBudget, ConversationHistory, EventSink, Store}
  alias T3Code.Provider.AdapterRegistry

  @run_stopped_by_user_reason "Stopped by user."

  defstruct [:store, :event_sink, :adapter_registry, :max_runtime_mode]

  @type decision_context :: %{
          optional(:capabilities) => Capabilities.t(),
          optional(:target_capabilities) => Capabilities.t(),
          optional(:provider_enabled) => boolean(),
          optional(:max_runtime_mode) => RuntimePolicy.runtime_mode() | nil,
          optional(:now) => DateTime.t(),
          optional(:source_projection) => ThreadProjection.t() | nil
        }

  @type decision :: %{
          events: [DomainEvent.t()],
          effects: [map()],
          result: map(),
          cancel_effects: map() | nil
        }

  # --- Client API ---

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @doc """
  Dispatches a command through the orchestrator. Idempotent by `:command_id`.
  """
  @spec dispatch(GenServer.server(), map()) :: {:ok, map()} | {:error, term()}
  def dispatch(orchestrator, command) when is_map(command) do
    GenServer.call(orchestrator, {:dispatch, command})
  end

  @doc """
  Runs `builder.(projection)` against the thread's *current* projection inside
  this orchestrator's command serialization boundary and atomically commits what
  it returns (`%{events: [...], effects: [...]}`; `nil` commits nothing).

  Mirrors `threadCommands.withLock(threadId, reread; eventSink.commitCommand)` in
  `CheckpointCaptureService.ts`: slow work (Git) runs outside the lock, and the
  finalization rereads state under it, so commands that committed meanwhile
  (Stop, `queued-run.cancel`, a message queued after the capture began) are
  honored instead of a pre-capture snapshot.
  """
  @spec commit_under_lock(
          GenServer.server(),
          String.t(),
          (ThreadProjection.t() | nil -> map() | nil)
        ) :: :ok | {:ok, map()} | {:error, term()}
  def commit_under_lock(orchestrator, thread_id, builder) when is_function(builder, 1) do
    GenServer.call(orchestrator, {:commit_under_lock, thread_id, builder})
  end

  @doc """
  Builds superseding events for pending `:fork` transfers and `:ready` context
  handoffs targeting `thread_id` when a `fresh_context: true` run starts.
  """
  @spec superseded_for_fresh_context_events(ThreadProjection.t(), String.t(), DateTime.t()) ::
          [DomainEvent.t()]
  def superseded_for_fresh_context_events(%ThreadProjection{} = proj, thread_id, now) do
    transfer_events =
      proj.context_transfers
      |> Enum.filter(
        &(&1.type == :fork and &1.target_thread_id == thread_id and &1.status == :pending)
      )
      |> Enum.map(fn xfr ->
        %DomainEvent{
          type: :"context-transfer.updated",
          thread_id: thread_id,
          provider_instance_id: proj.thread.provider_instance_id,
          occurred_at: now,
          payload: %{
            xfr
            | status: :superseded,
              error: "Superseded by a fresh session.",
              updated_at: now
          }
        }
      end)

    handoff_events =
      proj.context_handoffs
      |> Enum.filter(&(&1.status == :ready and &1.thread_id == thread_id))
      |> Enum.map(fn handoff ->
        %DomainEvent{
          type: :"context-handoff.updated",
          thread_id: thread_id,
          provider_instance_id:
            handoff.target_provider_instance_id || proj.thread.provider_instance_id,
          occurred_at: now,
          payload: %{handoff | status: :superseded, updated_at: now}
        }
      end)

    transfer_events ++ handoff_events
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    {:ok,
     %__MODULE__{
       store: Keyword.fetch!(opts, :store),
       event_sink: Keyword.fetch!(opts, :event_sink),
       adapter_registry: Keyword.fetch!(opts, :adapter_registry),
       max_runtime_mode: Keyword.get(opts, :max_runtime_mode)
     }}
  end

  @impl true
  def handle_call({:dispatch, command}, _from, state) do
    command_id = Map.get(command, :command_id) || Ids.command_id()
    command = Map.put(command, :command_id, command_id)

    case Store.get_receipt(state.store, command_id) do
      %Domain.CommandReceipt{} = receipt ->
        {:reply, {:ok, %{duplicate: true, receipt: receipt, result: receipt.result}}, state}

      nil ->
        {:reply, execute_command(command, state), state}
    end
  end

  def handle_call({:commit_under_lock, thread_id, builder}, _from, state) do
    case builder.(Store.get_projection(state.store, thread_id)) do
      nil ->
        {:reply, :ok, state}

      input when is_map(input) ->
        commit_input =
          %{thread_id: thread_id, events: [], effects: [], now: DateTime.utc_now()}
          |> Map.merge(input)

        reply =
          case EventSink.write_with_effects(state.event_sink, commit_input) do
            {:ok, committed} -> {:ok, committed}
            {:duplicate, receipt} -> {:error, {:duplicate, receipt}}
            {:error, reason} -> {:error, reason}
          end

        {:reply, reply, state}
    end
  end

  defp execute_command(command, state) do
    thread_id = Map.get(command, :thread_id)

    projection =
      if is_binary(thread_id), do: Store.get_projection(state.store, thread_id), else: nil

    with {:ok, ctx} <- build_context(command, projection, state),
         {:ok, decision} <- decide(command, projection, ctx) do
      commit_input = %{
        command_id: command.command_id,
        command_type: command.type,
        thread_id: Map.get(decision.result, :thread_id) || thread_id,
        events: decision.events,
        effects: decision.effects,
        result: decision.result,
        cancel_effects: Map.get(decision, :cancel_effects),
        now: ctx.now
      }

      case EventSink.write_with_effects(state.event_sink, commit_input) do
        {:ok, committed} ->
          {:ok,
           %{
             duplicate: false,
             receipt: committed.receipt,
             result: decision.result,
             stored_events: committed.stored_events,
             effects: committed.effects,
             projection: committed.projection
           }}

        {:duplicate, receipt} ->
          {:ok, %{duplicate: true, receipt: receipt, result: receipt.result}}

        {:error, reason} ->
          {:error, reason}
      end
    end
  end

  defp build_context(command, projection, state) do
    source_projection =
      case Map.get(command, :source_thread_id) do
        sid when is_binary(sid) -> Store.get_projection(state.store, sid)
        _ -> nil
      end

    instance_id =
      Map.get(command, :provider_instance_id) ||
        case Map.get(command, :model_selection) do
          %ModelSelection{instance_id: id} ->
            id

          _ ->
            cond do
              not is_nil(projection) -> projection.thread.provider_instance_id
              not is_nil(source_projection) -> source_projection.thread.provider_instance_id
              true -> nil
            end
        end

    target_instance_id = Map.get(command, :target_provider_instance_id)

    ancestor_projections =
      case Map.get(command, :type) do
        type when type in [:"thread.fork", :"provider.switch"] ->
          root_proj = source_projection || projection

          ConversationHistory.collect_ancestor_projections(
            &Store.get_projection(state.store, &1),
            root_proj
          )

        _ ->
          %{}
      end

    with {:ok, meta} <- fetch_provider_meta(state.adapter_registry, instance_id),
         {:ok, target_meta} <- fetch_optional_meta(state.adapter_registry, target_instance_id) do
      {:ok,
       %{
         capabilities: meta.capabilities,
         provider_enabled: meta.enabled,
         driver: meta.driver,
         target_capabilities: target_meta && target_meta.capabilities,
         target_enabled: target_meta && target_meta.enabled,
         max_runtime_mode: state.max_runtime_mode,
         now: DateTime.utc_now(),
         source_projection: source_projection,
         ancestor_projections: ancestor_projections
       }}
    end
  end

  defp fetch_provider_meta(_registry, nil) do
    {:ok, %{capabilities: %Capabilities{}, enabled: true, driver: :unknown}}
  end

  defp fetch_provider_meta(registry, instance_id) do
    AdapterRegistry.get_metadata(registry, instance_id)
  end

  defp fetch_optional_meta(_registry, nil), do: {:ok, nil}

  defp fetch_optional_meta(registry, instance_id) do
    AdapterRegistry.get_metadata(registry, instance_id)
  end

  # ============================================================================
  # PURE COMMAND DECIDER (zero I/O)
  # ============================================================================

  @spec decide(map(), ThreadProjection.t() | nil, decision_context()) ::
          {:ok, decision()} | {:error, term()}
  def decide(%{type: :"thread.create"} = cmd, existing, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})
    max_mode = Map.get(ctx, :max_runtime_mode)
    runtime_mode = Map.get(cmd, :runtime_mode, RuntimePolicy.default_runtime_mode())
    interaction_mode = Map.get(cmd, :interaction_mode, RuntimePolicy.default_interaction_mode())

    cond do
      not is_nil(existing) ->
        {:error, :thread_already_exists}

      Map.get(ctx, :provider_enabled, true) == false ->
        {:error, {:provider_instance_disabled, cmd.provider_instance_id}}

      not RuntimePolicy.valid_runtime_mode?(runtime_mode) ->
        {:error, {:invalid_runtime_mode, runtime_mode}}

      RuntimePolicy.runtime_mode_above?(runtime_mode, max_mode) ->
        {:error, {:runtime_mode_above_ceiling, runtime_mode, max_mode}}

      not RuntimePolicy.valid_interaction_mode?(interaction_mode) ->
        {:error, {:invalid_interaction_mode, interaction_mode}}

      interaction_mode == :plan and not Capabilities.supports_plan_mode?(caps) ->
        {:error, :plan_mode_not_supported}

      true ->
        thread_id = Map.get(cmd, :thread_id) || Ids.thread_id()

        model_selection =
          case Map.get(cmd, :model_selection) do
            %ModelSelection{} = ms ->
              ms

            nil ->
              ModelSelection.new(cmd.provider_instance_id, RuntimePolicy.default_model_sentinel())
          end

        thread = %AppThread{
          id: thread_id,
          project_id: Map.fetch!(cmd, :project_id),
          title: Map.get(cmd, :title, "New thread"),
          provider_instance_id: Map.fetch!(cmd, :provider_instance_id),
          model_selection: model_selection,
          runtime_mode: runtime_mode,
          interaction_mode: interaction_mode,
          branch: Map.get(cmd, :branch),
          worktree_path: Map.get(cmd, :worktree_path),
          lineage: Map.get(cmd, :lineage, %{parent_thread_id: nil, relationship_to_parent: nil}),
          delegated_from: Map.get(cmd, :delegated_from),
          created_by: Map.get(cmd, :created_by, :user),
          creation_source: Map.get(cmd, :creation_source, :user),
          created_at: now,
          updated_at: now
        }

        ev = %DomainEvent{
          type: :"thread.created",
          thread_id: thread_id,
          provider_instance_id: thread.provider_instance_id,
          occurred_at: now,
          payload: thread
        }

        {:ok, %{events: [ev], effects: [], result: %{thread_id: thread_id}, cancel_effects: nil}}
    end
  end

  def decide(%{type: :"thread.fork"} = cmd, existing, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})
    source_proj = Map.get(ctx, :source_projection)
    ancestor_projections = Map.get(ctx, :ancestor_projections, %{})

    cond do
      not is_nil(existing) ->
        {:error, :thread_already_exists}

      is_nil(source_proj) ->
        {:error, :source_thread_not_found}

      true ->
        case ConversationHistory.fork_source_run(source_proj,
               from_run_id: Map.get(cmd, :from_run_id),
               from_checkpoint_id: Map.get(cmd, :from_checkpoint_id)
             ) do
          {:error, reason} ->
            {:error, reason}

          {:ok, %Run{status: :rolled_back}} ->
            {:error, :cannot_fork_rolled_back_run}

          {:ok, %Run{checkpoint_pending: true}} ->
            {:error, :source_checkpoint_pending}

          {:ok, source_run} ->
            target_thread_id = Map.get(cmd, :thread_id) || Ids.thread_id()
            source_thread = source_proj.thread

            target_instance_id =
              Map.get(cmd, :provider_instance_id, source_thread.provider_instance_id)

            target_selection =
              Map.get(cmd, :model_selection) ||
                %ModelSelection{
                  instance_id: target_instance_id,
                  model: source_thread.model_selection.model,
                  options: source_thread.model_selection.options
                }

            source_pt_id =
              (source_run && source_run.provider_thread_id) ||
                source_thread.active_provider_thread_id

            source_pt =
              source_pt_id && Enum.find(source_proj.provider_threads, &(&1.id == source_pt_id))

            source_run_ids =
              ConversationHistory.snapshot_fork_source_run_ids(source_proj, source_run)

            same_instance? =
              target_instance_id ==
                ((source_pt && source_pt.provider_instance_id) ||
                   (source_run && source_run.provider_instance_id) ||
                   source_thread.provider_instance_id)

            from_earlier_turn? =
              not is_nil(source_run) and
                Enum.any?(source_proj.runs, fn run ->
                  run.provider_thread_id == source_pt_id and
                    run.ordinal > source_run.ordinal and
                    run.status not in [:queued, :rolled_back]
                end)

            source_running? = Domain.work_active?(source_proj)

            can_native_fork? =
              same_instance? and
                caps.threads.can_fork_thread and
                (not from_earlier_turn? or caps.threads.can_fork_from_turn == true) and
                (not source_running? or caps.threads.can_fork_while_source_running == true) and
                not is_nil(source_pt_id)

            resolution = if can_native_fork?, do: :native_fork, else: :handoff

            handoff =
              if resolution == :handoff do
                build_context_handoff(
                  source_proj,
                  target_thread_id,
                  target_instance_id,
                  now,
                  ancestor_projections,
                  through_run_ordinal: source_run && source_run.ordinal,
                  source_run_ids: source_run_ids,
                  source_provider_thread_id: source_pt_id
                )
              else
                nil
              end

            source_point = %{
              thread_id: source_thread.id,
              run_id: source_run && source_run.id,
              run_ordinal: source_run && source_run.ordinal,
              provider_thread_id: source_pt_id,
              source_run_ids: source_run_ids
            }

            transfer = %ContextTransfer{
              id: Ids.context_transfer_id(),
              type: :fork,
              source_thread_id: source_thread.id,
              target_thread_id: target_thread_id,
              source_point: source_point,
              resolution: resolution,
              status: :pending,
              handoff_id: handoff && handoff.id,
              created_at: now,
              updated_at: now
            }

            target_thread = %AppThread{
              id: target_thread_id,
              project_id: source_thread.project_id,
              title: Map.get(cmd, :title, "Fork of #{source_thread.title}"),
              provider_instance_id: target_instance_id,
              model_selection: target_selection,
              runtime_mode: source_thread.runtime_mode,
              interaction_mode: source_thread.interaction_mode,
              branch: source_thread.branch,
              worktree_path: source_thread.worktree_path,
              lineage: %{parent_thread_id: source_thread.id, relationship_to_parent: :fork},
              forked_from: Map.put(source_point, :type, :run),
              created_at: now,
              updated_at: now
            }

            events =
              [
                %DomainEvent{
                  type: :"thread.created",
                  thread_id: target_thread_id,
                  provider_instance_id: target_instance_id,
                  occurred_at: now,
                  payload: target_thread
                }
              ] ++
                if(handoff,
                  do: [
                    %DomainEvent{
                      type: :"context-handoff.updated",
                      thread_id: target_thread_id,
                      provider_instance_id: target_instance_id,
                      occurred_at: now,
                      payload: handoff
                    }
                  ],
                  else: []
                ) ++
                [
                  %DomainEvent{
                    type: :"context-transfer.created",
                    thread_id: target_thread_id,
                    provider_instance_id: target_instance_id,
                    occurred_at: now,
                    payload: transfer
                  }
                ]

            {:ok,
             %{
               events: events,
               effects: [],
               result: %{
                 thread_id: target_thread_id,
                 resolution: resolution,
                 transfer_id: transfer.id,
                 handoff_id: handoff && handoff.id
               },
               cancel_effects: nil
             }}
        end
    end
  end

  # All commands below require an existing thread projection.
  def decide(_cmd, nil, _ctx), do: {:error, :thread_not_found}

  def decide(%{type: :"thread.archive"}, %ThreadProjection{thread: thread}, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())

    cond do
      not is_nil(thread.deleted_at) ->
        {:error, :thread_deleted}

      not is_nil(thread.archived_at) ->
        {:error, :thread_already_archived}

      true ->
        ev = %DomainEvent{
          type: :"thread.updated",
          thread_id: thread.id,
          occurred_at: now,
          payload: %{archived_at: now}
        }

        {:ok,
         %{
           events: [ev],
           effects: [],
           result: %{thread_id: thread.id, archived_at: now},
           cancel_effects: nil
         }}
    end
  end

  def decide(%{type: :"thread.unarchive"}, %ThreadProjection{thread: thread}, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())

    cond do
      not is_nil(thread.deleted_at) ->
        {:error, :thread_deleted}

      is_nil(thread.archived_at) ->
        {:error, :thread_not_archived}

      true ->
        ev = %DomainEvent{
          type: :"thread.updated",
          thread_id: thread.id,
          occurred_at: now,
          payload: %{archived_at: nil}
        }

        {:ok, %{events: [ev], effects: [], result: %{thread_id: thread.id}, cancel_effects: nil}}
    end
  end

  def decide(%{type: :"thread.delete"}, %ThreadProjection{thread: thread} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    deleted_at = thread.deleted_at || now

    deleted_ev = %DomainEvent{
      type: :"thread.deleted",
      thread_id: thread.id,
      provider_instance_id: thread.provider_instance_id,
      occurred_at: now,
      payload: %{thread | deleted_at: deleted_at, updated_at: now}
    }

    active_runs =
      Enum.filter(proj.runs, &(&1.status in [:preparing, :queued, :starting, :running, :waiting]))

    active_run_by_id = Map.new(active_runs, &{&1.id, &1})

    cancelled_run_events =
      Enum.map(active_runs, fn run ->
        %DomainEvent{
          type: :"run.updated",
          thread_id: thread.id,
          run_id: run.id,
          provider_instance_id: run.provider_instance_id,
          occurred_at: now,
          payload: %{
            run
            | status: :cancelled,
              queue_position: nil,
              checkpoint_pending: false,
              completed_at: now
          }
        }
      end)

    pending_capture_run_events =
      proj.runs
      |> Enum.filter(fn run ->
        not Map.has_key?(active_run_by_id, run.id) and run.checkpoint_pending == true
      end)
      |> Enum.map(fn run ->
        %DomainEvent{
          type: :"run.updated",
          thread_id: thread.id,
          run_id: run.id,
          provider_instance_id: run.provider_instance_id,
          occurred_at: now,
          payload: %{run | checkpoint_pending: false}
        }
      end)

    cancelled_attempt_events =
      for attempt <- proj.attempts,
          run = Map.get(active_run_by_id, attempt.run_id),
          not is_nil(run),
          attempt.status in [:pending, :running] do
        %DomainEvent{
          type: :"run-attempt.updated",
          thread_id: thread.id,
          run_id: run.id,
          provider_instance_id: run.provider_instance_id,
          occurred_at: now,
          payload: %{attempt | status: :cancelled, completed_at: now}
        }
      end

    cancelled_node_events =
      for node <- proj.nodes,
          is_binary(node.run_id),
          run = Map.get(active_run_by_id, node.run_id),
          not is_nil(run),
          node.status in [:pending, :running, :waiting] do
        %DomainEvent{
          type: :"node.updated",
          thread_id: thread.id,
          run_id: run.id,
          provider_instance_id: run.provider_instance_id,
          occurred_at: now,
          payload: %{node | status: :cancelled, completed_at: now, updated_at: now}
        }
      end

    active_run_by_attempt_id =
      for attempt <- proj.attempts,
          run = Map.get(active_run_by_id, attempt.run_id),
          not is_nil(run),
          into: %{} do
        {attempt.id, run}
      end

    cancelled_turn_events =
      for pturn <- proj.provider_turns,
          is_binary(pturn.run_attempt_id),
          run = Map.get(active_run_by_attempt_id, pturn.run_attempt_id),
          not is_nil(run),
          pturn.status in [:pending, :running] do
        %DomainEvent{
          type: :"provider-turn.updated",
          thread_id: thread.id,
          run_id: run.id,
          provider_instance_id: run.provider_instance_id,
          occurred_at: now,
          payload: %{pturn | status: :cancelled, completed_at: now}
        }
      end

    cancelled_request_events =
      for req <- proj.runtime_requests, req.status == :pending do
        %DomainEvent{
          type: :"runtime-request.updated",
          thread_id: thread.id,
          occurred_at: now,
          payload: %{
            req
            | status: :cancelled,
              response_capability: {:not_resumable, "The thread was deleted."},
              resolved_at: now
          }
        }
      end

    cancelled_tool_events =
      for item <- proj.turn_items,
          item.type == :dynamic_tool and item.status in [:pending, :running],
          Map.has_key?(active_run_by_id, item.run_id) do
        %DomainEvent{
          type: :"turn-item.updated",
          thread_id: thread.id,
          run_id: item.run_id,
          occurred_at: now,
          payload: %{item | status: :cancelled, completed_at: now, updated_at: now}
        }
      end

    live_sessions = Enum.filter(proj.provider_sessions, &(&1.status not in [:closed, :stopped]))

    detach_events =
      Enum.map(live_sessions, fn s ->
        %DomainEvent{
          type: :"provider-session.detached",
          thread_id: thread.id,
          provider_instance_id: s.provider_instance_id,
          occurred_at: now,
          payload: %{provider_session_id: s.id, reason: "Thread deleted."}
        }
      end)

    detach_effects =
      Enum.map(live_sessions, fn s ->
        %{
          thread_id: thread.id,
          request: %{
            type: :"provider-session.detach",
            provider_session_id: s.id,
            detail: "Thread deleted."
          }
        }
      end)

    cleanup_effects =
      detach_effects ++
        [
          %{thread_id: thread.id, request: %{type: :"scheduled-tasks.cleanup"}},
          %{thread_id: thread.id, request: %{type: :"terminal.cleanup"}},
          %{thread_id: thread.id, request: %{type: :"preview.cleanup"}},
          %{thread_id: thread.id, request: %{type: :"thread-content.purge"}}
        ]

    events =
      [deleted_ev] ++
        cancelled_run_events ++
        pending_capture_run_events ++
        cancelled_attempt_events ++
        cancelled_node_events ++
        cancelled_turn_events ++
        cancelled_request_events ++
        cancelled_tool_events ++
        detach_events

    {:ok,
     %{
       events: events,
       effects: cleanup_effects,
       result: %{thread_id: thread.id, deleted_at: deleted_at},
       cancel_effects: %{
         thread_id: thread.id,
         types: [
           :"provider-runtime.continue",
           :"thread-title.generate",
           :"provider-turn.start",
           :"provider-turn.restart",
           :"provider-turn.steer",
           :"runtime-request.respond",
           :"provider-thread.rollback",
           :"checkpoint.capture"
         ]
       }
     }}
  end

  def decide(%{type: :"thread.metadata.update"} = cmd, %ThreadProjection{thread: thread}, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    allowed = Map.take(cmd, [:title, :branch, :worktree_path, :tags, :group])

    ev = %DomainEvent{
      type: :"thread.updated",
      thread_id: thread.id,
      occurred_at: now,
      payload: allowed
    }

    effects =
      if Map.has_key?(allowed, :title) do
        [
          %{
            thread_id: thread.id,
            request: %{type: :"provider-session.apply-thread-title", title: allowed.title}
          }
        ]
      else
        []
      end

    {:ok, %{events: [ev], effects: effects, result: %{thread_id: thread.id}, cancel_effects: nil}}
  end

  def decide(
        %{type: :"thread.runtime-mode.set", runtime_mode: mode},
        %ThreadProjection{thread: thread},
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    max_mode = Map.get(ctx, :max_runtime_mode)

    cond do
      not RuntimePolicy.valid_runtime_mode?(mode) ->
        {:error, {:invalid_runtime_mode, mode}}

      RuntimePolicy.runtime_mode_above?(mode, max_mode) ->
        {:error, {:runtime_mode_above_ceiling, mode, max_mode}}

      true ->
        ev = %DomainEvent{
          type: :"thread.updated",
          thread_id: thread.id,
          occurred_at: now,
          payload: %{runtime_mode: mode}
        }

        {:ok,
         %{
           events: [ev],
           effects: [],
           result: %{thread_id: thread.id, runtime_mode: mode},
           cancel_effects: nil
         }}
    end
  end

  def decide(
        %{type: :"thread.interaction-mode.set", interaction_mode: mode},
        %ThreadProjection{thread: thread},
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})

    cond do
      not RuntimePolicy.valid_interaction_mode?(mode) ->
        {:error, {:invalid_interaction_mode, mode}}

      mode == :plan and not Capabilities.supports_plan_mode?(caps) ->
        {:error, :plan_mode_not_supported}

      true ->
        ev = %DomainEvent{
          type: :"thread.updated",
          thread_id: thread.id,
          occurred_at: now,
          payload: %{interaction_mode: mode}
        }

        {:ok,
         %{
           events: [ev],
           effects: [],
           result: %{thread_id: thread.id, interaction_mode: mode},
           cancel_effects: nil
         }}
    end
  end

  def decide(
        %{type: :"thread.model-selection.set", model_selection: %ModelSelection{} = selection},
        %ThreadProjection{thread: thread} = proj,
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})

    cond do
      selection.instance_id != thread.provider_instance_id ->
        {:error, :use_provider_switch_for_cross_instance_change}

      true ->
        ev = %DomainEvent{
          type: :"thread.updated",
          thread_id: thread.id,
          provider_instance_id: thread.provider_instance_id,
          occurred_at: now,
          payload: %{model_selection: selection}
        }

        effects =
          with true <- caps.sessions.supports_model_switch_in_session,
               %ProviderThread{id: pt_id, provider_session_id: ps_id} when is_binary(ps_id) <-
                 active_provider_thread(proj) do
            [
              %{
                thread_id: thread.id,
                request: %{
                  type: :"provider-session.apply-model-selection",
                  provider_session_id: ps_id,
                  provider_thread_id: pt_id,
                  model_selection: selection
                }
              }
            ]
          else
            _ -> []
          end

        {:ok,
         %{
           events: [ev],
           effects: effects,
           result: %{thread_id: thread.id, model_selection: selection},
           cancel_effects: nil
         }}
    end
  end

  def decide(%{type: :"provider.switch"} = cmd, %ThreadProjection{thread: thread} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    target_instance_id = Map.fetch!(cmd, :target_provider_instance_id)
    target_caps = Map.get(ctx, :target_capabilities)
    target_enabled = Map.get(ctx, :target_enabled, true)

    blocking_run =
      Enum.find(proj.runs, fn r ->
        Domain.decision_run_status(r) in Domain.handoff_blocking_run_statuses()
      end)

    cond do
      not is_nil(thread.deleted_at) ->
        {:error, :thread_deleted}

      not is_nil(blocking_run) ->
        {:error, {:handoff_blocked_by_active_run, blocking_run.id, blocking_run.status}}

      is_nil(target_caps) ->
        {:error, {:unknown_provider_instance, target_instance_id}}

      target_enabled == false ->
        {:error, {:provider_instance_disabled, target_instance_id}}

      not target_caps.sessions.supports_provider_switching_via_handoff ->
        {:error, :target_provider_does_not_support_handoff}

      true ->
        ancestor_projections = Map.get(ctx, :ancestor_projections, %{})

        target_selection =
          case Map.get(cmd, :model_selection) do
            %ModelSelection{} = ms -> %{ms | instance_id: target_instance_id}
            nil -> ModelSelection.new(target_instance_id, RuntimePolicy.default_model_sentinel())
          end

        handoff =
          build_context_handoff(proj, thread.id, target_instance_id, now, ancestor_projections)

        pending_fork_updates =
          if target_instance_id != thread.provider_instance_id do
            proj.context_transfers
            |> Enum.filter(
              &(&1.type == :fork and &1.target_thread_id == thread.id and &1.status == :pending and
                  &1.resolution == :native_fork)
            )
            |> Enum.map(fn xfr ->
              %DomainEvent{
                type: :"context-transfer.updated",
                thread_id: thread.id,
                provider_instance_id: target_instance_id,
                occurred_at: now,
                payload: %{
                  xfr
                  | resolution: :handoff,
                    handoff_id: handoff.id,
                    updated_at: now
                }
              }
            end)
          else
            []
          end

        next_interaction =
          if thread.interaction_mode == :plan and
               not Capabilities.supports_plan_mode?(target_caps) do
            :default
          else
            thread.interaction_mode
          end

        thread_ev = %DomainEvent{
          type: :"thread.updated",
          thread_id: thread.id,
          provider_instance_id: target_instance_id,
          occurred_at: now,
          payload: %{
            provider_instance_id: target_instance_id,
            model_selection: target_selection,
            interaction_mode: next_interaction,
            active_provider_thread_id: nil
          }
        }

        handoff_ev = %DomainEvent{
          type: :"context-handoff.updated",
          thread_id: thread.id,
          provider_instance_id: target_instance_id,
          occurred_at: now,
          payload: handoff
        }

        handoff_item = %TurnItem{
          id: Ids.turn_item_id(),
          thread_id: thread.id,
          type: :handoff,
          ordinal: next_turn_item_ordinal(proj),
          status: :completed,
          title: "Switched provider to #{target_instance_id}",
          payload: %{
            handoff_id: handoff.id,
            from_instance_id: thread.provider_instance_id,
            to_instance_id: target_instance_id,
            model: target_selection.model
          },
          started_at: now,
          completed_at: now,
          updated_at: now
        }

        item_ev = %DomainEvent{
          type: :"turn-item.updated",
          thread_id: thread.id,
          provider_instance_id: target_instance_id,
          occurred_at: now,
          payload: handoff_item
        }

        detach_effects =
          proj.provider_sessions
          |> Enum.filter(
            &(&1.provider_instance_id == thread.provider_instance_id and &1.status != :closed)
          )
          |> Enum.map(fn s ->
            %{
              thread_id: thread.id,
              request: %{
                type: :"provider-session.detach",
                provider_session_id: s.id,
                detail: "Switched provider to #{target_instance_id}"
              }
            }
          end)

        {:ok,
         %{
           events: [thread_ev, handoff_ev, item_ev | pending_fork_updates],
           effects: detach_effects,
           result: %{
             thread_id: thread.id,
             provider_instance_id: target_instance_id,
             handoff_id: handoff.id
           },
           cancel_effects: nil
         }}
    end
  end

  def decide(%{type: :"message.dispatch"} = cmd, %ThreadProjection{} = proj, ctx) do
    decide_message_dispatch(cmd, proj, ctx)
  end

  def decide(%{type: :"prepared-run.release", run_id: run_id}, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())

    cond do
      not is_nil(proj.thread.deleted_at) ->
        {:error, :thread_deleted}

      not is_nil(proj.thread.archived_at) ->
        {:error, :thread_archived}

      true ->
        case find_run(proj, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{status: :preparing} = run ->
            has_active? = has_active_or_waiting_run?(proj, exclude_run_id: run_id)

            if has_active? do
              next_pos = next_queue_position(proj)
              updated = %{run | status: :queued, queue_position: next_pos}

              ev = %DomainEvent{
                type: :"run.updated",
                thread_id: proj.thread.id,
                run_id: run.id,
                occurred_at: now,
                payload: updated
              }

              {:ok,
               %{
                 events: [ev],
                 effects: [],
                 result: %{run_id: run.id, status: :queued},
                 cancel_effects: nil
               }}
            else
              start_prepared_or_queued_run(run, proj, now)
            end

          %Run{status: other} ->
            {:error, {:run_not_preparing, other}}
        end
    end
  end

  def decide(
        %{type: :"prepared-run.fail", run_id: run_id, failure: failure},
        %ThreadProjection{} = proj,
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())

    case find_run(proj, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{status: :preparing} = run ->
        updated = %{run | status: :failed, failure: failure, completed_at: now}

        ev = %DomainEvent{
          type: :"run.updated",
          thread_id: proj.thread.id,
          run_id: run.id,
          occurred_at: now,
          payload: updated
        }

        {:ok,
         %{
           events: [ev],
           effects: [],
           result: %{run_id: run.id, status: :failed},
           cancel_effects: nil
         }}

      %Run{status: other} ->
        {:error, {:run_not_preparing, other}}
    end
  end

  def decide(%{type: :"queued-run.start", run_id: run_id}, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    max_mode = Map.get(ctx, :max_runtime_mode)

    cond do
      not is_nil(proj.thread.deleted_at) ->
        {:error, :thread_deleted}

      not is_nil(proj.thread.archived_at) ->
        {:error, :thread_archived}

      true ->
        case find_run(proj, run_id) do
          nil ->
            {:error, :run_not_found}

          %Run{status: :queued} = run ->
            next_instance_id = run.provider_instance_id || proj.thread.provider_instance_id

            cond do
              has_active_or_waiting_run?(proj) ->
                {:error, :active_run_in_progress}

              Map.get(ctx, :provider_enabled, true) == false ->
                {:error, {:provider_instance_disabled, next_instance_id}}

              Domain.usage_limit_holds_queue?(proj, next_instance_id) ->
                {:error, :usage_limit_holds_queue}

              RuntimePolicy.runtime_mode_above?(proj.thread.runtime_mode, max_mode) ->
                {:error, {:runtime_mode_above_ceiling, proj.thread.runtime_mode, max_mode}}

              true ->
                other_unholds =
                  proj.runs
                  |> Enum.filter(&(&1.status == :queued and &1.queue_held and &1.id != run.id))
                  |> Enum.map(fn r ->
                    %DomainEvent{
                      type: :"run.updated",
                      thread_id: proj.thread.id,
                      run_id: r.id,
                      occurred_at: now,
                      payload: %{r | queue_held: false}
                    }
                  end)

                {:ok, start_dec} =
                  start_prepared_or_queued_run(
                    %{run | queue_position: nil, queue_held: false},
                    proj,
                    now
                  )

                {:ok, %{start_dec | events: other_unholds ++ start_dec.events}}
            end

          %Run{status: other} ->
            {:error, {:run_not_queued, other}}
        end
    end
  end

  def decide(%{type: :"queue.resume"}, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    max_mode = Map.get(ctx, :max_runtime_mode)

    cond do
      not is_nil(proj.thread.deleted_at) ->
        {:error, :thread_deleted}

      not is_nil(proj.thread.archived_at) ->
        {:error, :thread_archived}

      true ->
        next_queued =
          proj.runs
          |> Enum.filter(&(&1.status == :queued))
          |> Enum.sort_by(&{&1.queue_position || 999_999, &1.ordinal})
          |> List.first()

        next_instance_id =
          (next_queued && next_queued.provider_instance_id) || proj.thread.provider_instance_id

        if Domain.usage_limit_holds_queue?(proj, next_instance_id) do
          {:error, :usage_limit_holds_queue}
        else
          held_runs =
            proj.runs
            |> Enum.filter(&(&1.status == :queued and &1.queue_held))
            |> Enum.sort_by(&{&1.queue_position || 999_999, &1.ordinal})

          unhold_events =
            Enum.map(held_runs, fn r ->
              %DomainEvent{
                type: :"run.updated",
                thread_id: proj.thread.id,
                run_id: r.id,
                occurred_at: now,
                payload: %{r | queue_held: false}
              }
            end)

          can_start_now? =
            not is_nil(next_queued) and
              not has_active_or_waiting_run?(proj) and
              not RuntimePolicy.runtime_mode_above?(proj.thread.runtime_mode, max_mode)

          if can_start_now? do
            {:ok, start_dec} =
              start_prepared_or_queued_run(
                %{next_queued | queue_position: nil, queue_held: false},
                proj,
                now
              )

            other_unholds = Enum.reject(unhold_events, &(&1.run_id == next_queued.id))

            {:ok,
             %{
               events: other_unholds ++ start_dec.events,
               effects: start_dec.effects,
               result: %{resumed: true, started_run_id: next_queued.id},
               cancel_effects: nil
             }}
          else
            {:ok,
             %{
               events: unhold_events,
               effects: [],
               result: %{resumed: true, started_run_id: nil},
               cancel_effects: nil
             }}
          end
        end
    end
  end

  def decide(%{type: :"queued-run.cancel", run_id: run_id}, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())

    case find_run(proj, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{status: :queued} = run ->
        updated = %{run | status: :cancelled, queue_position: nil, completed_at: now}

        ev = %DomainEvent{
          type: :"run.updated",
          thread_id: proj.thread.id,
          run_id: run.id,
          occurred_at: now,
          payload: updated
        }

        {:ok,
         %{
           events: [ev],
           effects: [],
           result: %{run_id: run.id, status: :cancelled},
           cancel_effects: nil
         }}

      %Run{status: other} ->
        {:error, {:run_not_queued, other}}
    end
  end

  def decide(
        %{type: :"queued-run.edit", run_id: run_id, text: new_text},
        %ThreadProjection{} = proj,
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())

    with %Run{status: :queued, user_message_id: msg_id} <-
           find_run(proj, run_id) || {:error, :run_not_found},
         %ConversationMessage{} = msg <-
           Enum.find(proj.messages, &(&1.id == msg_id)) || {:error, :message_not_found} do
      ev = %DomainEvent{
        type: :"message.updated",
        thread_id: proj.thread.id,
        run_id: run_id,
        occurred_at: now,
        payload: %{msg | text: new_text, updated_at: now}
      }

      {:ok,
       %{
         events: [ev],
         effects: [],
         result: %{run_id: run_id, message_id: msg_id},
         cancel_effects: nil
       }}
    else
      %Run{status: other} -> {:error, {:run_not_queued, other}}
      {:error, reason} -> {:error, reason}
    end
  end

  def decide(
        %{type: :"queued-run.reorder", ordered_run_ids: ordered_ids},
        %ThreadProjection{} = proj,
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    queued_by_id = proj.runs |> Enum.filter(&(&1.status == :queued)) |> Map.new(&{&1.id, &1})

    events =
      ordered_ids
      |> Enum.with_index(1)
      |> Enum.flat_map(fn {rid, pos} ->
        case Map.get(queued_by_id, rid) do
          nil ->
            []

          run ->
            [
              %DomainEvent{
                type: :"run.updated",
                thread_id: proj.thread.id,
                run_id: rid,
                occurred_at: now,
                payload: %{run | queue_position: pos}
              }
            ]
        end
      end)

    {:ok,
     %{events: events, effects: [], result: %{reordered: length(events)}, cancel_effects: nil}}
  end

  def decide(
        %{
          type: :"queued-message.promote-to-steer",
          queued_run_id: queued_run_id,
          target_run_id: target_run_id
        },
        %ThreadProjection{} = proj,
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})

    with :ok <- if(is_nil(proj.thread.deleted_at), do: :ok, else: {:error, :thread_deleted}),
         :ok <- if(is_nil(proj.thread.archived_at), do: :ok, else: {:error, :thread_archived}),
         %Run{status: :queued} = qrun <-
           find_run(proj, queued_run_id) || {:error, :queued_run_not_found},
         %Run{} = target <- find_run(proj, target_run_id) || {:error, :target_run_not_found},
         %ConversationMessage{} = msg <-
           Enum.find(proj.messages, &(&1.id == qrun.user_message_id)) ||
             {:error, :message_not_found} do
      cond do
        not caps.turns.supports_active_steering ->
          {:error, :active_steering_not_supported}

        Domain.decision_run_status(target) not in [:running, :waiting] ->
          {:error, {:target_run_not_steerable, target.status}}

        Domain.live_question_request_ids(proj) != [] ->
          {:error, :live_question_blocks_steer}

        true ->
          case active_turn_for_run(proj, target) do
            {:ok, ps_id, pt_id, pturn_id} ->
              cancel_ev = %DomainEvent{
                type: :"run.updated",
                thread_id: proj.thread.id,
                run_id: qrun.id,
                occurred_at: now,
                payload: %{qrun | status: :cancelled, queue_position: nil, completed_at: now}
              }

              steer_item = %TurnItem{
                id: Ids.turn_item_id(),
                thread_id: proj.thread.id,
                run_id: target.id,
                node_id: target.root_node_id,
                provider_thread_id: pt_id,
                provider_turn_id: pturn_id,
                type: :user_message,
                ordinal: next_turn_item_ordinal(proj),
                status: :pending,
                title: "Steer message",
                payload: %{
                  message_id: msg.id,
                  text: msg.text,
                  intent: :promoted_queued_to_steer
                },
                started_at: now,
                updated_at: now
              }

              item_ev = %DomainEvent{
                type: :"turn-item.updated",
                thread_id: proj.thread.id,
                run_id: target.id,
                occurred_at: now,
                payload: steer_item
              }

              effect = %{
                thread_id: proj.thread.id,
                request: %{
                  type: :"provider-turn.steer",
                  provider_session_id: ps_id,
                  provider_thread_id: pt_id,
                  provider_turn_id: pturn_id,
                  message_id: msg.id,
                  model_selection: qrun.model_selection
                }
              }

              {:ok,
               %{
                 events: [cancel_ev, item_ev],
                 effects: [effect],
                 result: %{
                   promoted_from_run_id: qrun.id,
                   target_run_id: target.id,
                   message_id: msg.id
                 },
                 cancel_effects: nil
               }}

            :error ->
              {:error, :no_active_provider_turn}
          end
      end
    else
      %Run{status: other} -> {:error, {:run_not_queued, other}}
      {:error, reason} -> {:error, reason}
    end
  end

  def decide(%{type: :"run.interrupt"} = cmd, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})
    run_id = Map.fetch!(cmd, :run_id)
    reason = Map.get(cmd, :reason, @run_stopped_by_user_reason)
    hold_queue? = Map.get(cmd, :hold_queue, false)

    {hold_events, held_run_ids} =
      if hold_queue?, do: hold_queued_runs_events(proj, now), else: {[], []}

    case find_run(proj, run_id) do
      nil ->
        {:error, :run_not_found}

      %Run{status: status}
      when status in [:completed, :interrupted, :failed, :cancelled, :rolled_back] ->
        result =
          if hold_queue? do
            %{run_id: run_id, already_terminal: true, held_run_ids: held_run_ids}
          else
            %{run_id: run_id, already_terminal: true}
          end

        {:ok,
         %{
           events: hold_events,
           effects: [],
           result: result,
           cancel_effects: nil
         }}

      %Run{status: :preparing} = run ->
        ev = %DomainEvent{
          type: :"run.updated",
          thread_id: proj.thread.id,
          run_id: run.id,
          occurred_at: now,
          payload: %{run | status: :interrupted, stop_reason: reason, completed_at: now}
        }

        {:ok,
         %{
           events: hold_events ++ [ev],
           effects: [],
           result: %{run_id: run.id, interrupted: true},
           cancel_effects: nil
         }}

      %Run{} = run ->
        if not caps.turns.supports_interrupt do
          {:error, :interrupt_not_supported}
        else
          interrupt_item = %TurnItem{
            id: Ids.turn_item_id(),
            thread_id: proj.thread.id,
            run_id: run.id,
            node_id: run.root_node_id,
            type: :run_interrupt_request,
            ordinal: next_turn_item_ordinal(proj),
            status: :pending,
            title: "Stop requested",
            payload: %{reason: reason},
            started_at: now,
            updated_at: now
          }

          item_ev = %DomainEvent{
            type: :"turn-item.updated",
            thread_id: proj.thread.id,
            run_id: run.id,
            occurred_at: now,
            payload: interrupt_item
          }

          case active_turn_for_run(proj, run) do
            {:ok, ps_id, pt_id, pturn_id} ->
              eff = %{
                thread_id: proj.thread.id,
                request: %{
                  type: :"provider-turn.interrupt",
                  provider_session_id: ps_id,
                  provider_thread_id: pt_id,
                  provider_turn_id: pturn_id
                }
              }

              {:ok,
               %{
                 events: hold_events ++ [item_ev],
                 effects: [eff],
                 result: %{run_id: run.id, interrupt_dispatched: true},
                 cancel_effects: nil
               }}

            :error ->
              # Run has not yet opened a provider turn (still starting): interrupt immediately & cancel start effect.
              run_ev = %DomainEvent{
                type: :"run.updated",
                thread_id: proj.thread.id,
                run_id: run.id,
                occurred_at: now,
                payload: %{run | status: :interrupted, stop_reason: reason, completed_at: now}
              }

              attempt_events =
                case find_attempt(proj, run.active_attempt_id) do
                  nil ->
                    []

                  att ->
                    [
                      %DomainEvent{
                        type: :"run-attempt.updated",
                        thread_id: proj.thread.id,
                        run_id: run.id,
                        occurred_at: now,
                        payload: %{att | status: :interrupted, completed_at: now}
                      }
                    ]
                end

              {:ok,
               %{
                 events: hold_events ++ [item_ev, run_ev | attempt_events],
                 effects: [],
                 result: %{run_id: run.id, interrupted_before_turn_start: true},
                 cancel_effects: %{
                   thread_id: proj.thread.id,
                   types: [:"provider-turn.start", :"provider-turn.restart"]
                 }
               }}
          end
        end
    end
  end

  def decide(%{type: :"thread.stop"} = cmd, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())

    if not is_nil(proj.thread.deleted_at) do
      {:ok,
       %{
         events: [],
         effects: [],
         result: %{stopped: false, reason: :thread_deleted},
         cancel_effects: nil
       }}
    else
      case find_interruptible_run(proj) do
        nil ->
          decide_hold_stopped_queue(proj, now)

        %Run{id: run_id} ->
          case decide(
                 %{
                   type: :"run.interrupt",
                   command_id: cmd.command_id,
                   thread_id: proj.thread.id,
                   run_id: run_id,
                   reason: Map.get(cmd, :reason, @run_stopped_by_user_reason),
                   hold_queue: true
                 },
                 proj,
                 ctx
               ) do
            {:ok, decision} ->
              {:ok, decision}

            {:error, :interrupt_not_supported} ->
              decide_hold_stopped_queue(proj, now)

            {:error, _} = err ->
              err
          end
      end
    end
  end

  def decide(
        %{type: :"subagent.stop", run_id: run_id, subagent_id: subagent_id},
        %ThreadProjection{} = proj,
        ctx
      ) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})

    with %Run{} = run <- find_run(proj, run_id) || {:error, :run_not_found},
         %Subagent{} = sub <-
           Enum.find(proj.subagents, &(&1.id == subagent_id)) || {:error, :subagent_not_found} do
      cond do
        not caps.subagents.can_close_subagents ->
          {:error, :stop_subagent_not_supported}

        sub.status in [:completed, :interrupted, :failed, :cancelled] ->
          {:ok,
           %{
             events: [],
             effects: [],
             result: %{subagent_id: subagent_id, already_terminal: true},
             cancel_effects: nil
           }}

        true ->
          case active_turn_for_run(proj, run) do
            {:ok, ps_id, pt_id, pturn_id} ->
              eff = %{
                thread_id: proj.thread.id,
                request: %{
                  type: :"provider-turn.interrupt",
                  provider_session_id: ps_id,
                  provider_thread_id: pt_id,
                  provider_turn_id: pturn_id,
                  subagent: %{id: sub.id, native_task_id: sub.native_task_id || sub.id}
                }
              }

              {:ok,
               %{
                 events: [],
                 effects: [eff],
                 result: %{subagent_id: sub.id, stop_dispatched: true},
                 cancel_effects: nil
               }}

            :error ->
              ev = %DomainEvent{
                type: :"subagent.updated",
                thread_id: proj.thread.id,
                run_id: run.id,
                occurred_at: now,
                payload: %{sub | status: :interrupted, completed_at: now, updated_at: now}
              }

              {:ok,
               %{
                 events: [ev],
                 effects: [],
                 result: %{subagent_id: sub.id, interrupted: true},
                 cancel_effects: nil
               }}
          end
      end
    end
  end

  def decide(%{type: :"runtime-request.respond"} = cmd, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    request_id = Map.fetch!(cmd, :request_id)
    decision = Map.get(cmd, :decision)
    feedback = Map.get(cmd, :feedback)
    answers = Map.get(cmd, :answers)

    case Enum.find(proj.runtime_requests, &(&1.id == request_id)) do
      nil ->
        {:error, :runtime_request_not_found}

      %RuntimeRequest{status: status} when status != :pending ->
        {:error, {:runtime_request_not_pending, status}}

      %RuntimeRequest{response_capability: {:not_resumable, reason}} ->
        {:error, {:runtime_request_not_resumable, reason}}

      %RuntimeRequest{} = req ->
        if not is_nil(decision) and not RuntimePolicy.valid_approval_decision?(decision) do
          {:error, {:invalid_approval_decision, decision}}
        else
          resolved = %{
            req
            | status: :resolved,
              decision: decision,
              feedback: feedback,
              answers: answers,
              resolved_at: now
          }

          ev = %DomainEvent{
            type: :"runtime-request.updated",
            thread_id: proj.thread.id,
            occurred_at: now,
            payload: resolved
          }

          effects =
            case req.response_capability do
              {:live, ps_id, _opts} ->
                [
                  %{
                    thread_id: proj.thread.id,
                    request: %{
                      type: :"runtime-request.respond",
                      provider_session_id: ps_id,
                      request_id: req.id,
                      native_request_ref: req.native_request_ref,
                      decision: decision,
                      feedback: feedback,
                      answers: answers
                    }
                  }
                ]

              :message ->
                []
            end

          {:ok,
           %{
             events: [ev],
             effects: effects,
             result: %{request_id: req.id, status: :resolved},
             cancel_effects: nil
           }}
        end
    end
  end

  def decide(
        %{type: :"provider-session.detach", provider_session_id: ps_id} = cmd,
        %ThreadProjection{} = proj,
        _ctx
      ) do
    eff = %{
      thread_id: proj.thread.id,
      request: %{
        type: :"provider-session.detach",
        provider_session_id: ps_id,
        detail: Map.get(cmd, :reason)
      }
    }

    {:ok,
     %{events: [], effects: [eff], result: %{provider_session_id: ps_id}, cancel_effects: nil}}
  end

  def decide(%{type: :"checkpoint.rollback"} = cmd, %ThreadProjection{} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})
    checkpoint_id = Map.fetch!(cmd, :checkpoint_id)
    restore_files = Map.get(cmd, :restore_files, true)

    checkpoint = Enum.find(proj.checkpoints, &(&1.id == checkpoint_id))

    cond do
      not is_nil(proj.thread.deleted_at) ->
        {:error, :thread_deleted}

      not is_nil(proj.thread.archived_at) ->
        {:error, :thread_archived}

      # Golden T3 Code invariant (01_architecture.md & 03_providers.md):
      # Reject conversation rollback BEFORE touching any files when provider cannot roll back!
      not caps.checkpointing.provider_can_rollback_conversation ->
        {:error, :provider_cannot_rollback_conversation}

      has_active_or_waiting_run?(proj) ->
        {:error, :cannot_rollback_while_run_active}

      is_nil(checkpoint) ->
        {:error, :checkpoint_not_found}

      is_nil(proj.thread.active_provider_thread_id) ->
        {:error, :no_active_provider_thread}

      true ->
        ev = %DomainEvent{
          type: :"checkpoint.rollback-requested",
          thread_id: proj.thread.id,
          occurred_at: now,
          payload: %{
            request_id: cmd.command_id,
            checkpoint_id: checkpoint.id,
            scope_id: checkpoint.scope_id,
            restore_files: restore_files
          }
        }

        eff = %{
          thread_id: proj.thread.id,
          request: %{
            type: :"provider-thread.rollback",
            restore_files: restore_files,
            provider_thread_id: proj.thread.active_provider_thread_id,
            checkpoint_id: checkpoint.id,
            scope_id: checkpoint.scope_id
          }
        }

        {:ok,
         %{
           events: [ev],
           effects: [eff],
           result: %{checkpoint_id: checkpoint.id, request_id: cmd.command_id},
           cancel_effects: nil
         }}
    end
  end

  def decide(%{type: type}, _proj, _ctx), do: {:error, {:unsupported_command, type}}

  # ============================================================================
  # MESSAGE DISPATCH (all 5 T3 Code dispatch modes)
  # ============================================================================

  defp decide_message_dispatch(cmd, %ThreadProjection{thread: thread} = proj, ctx) do
    now = Map.get(ctx, :now, DateTime.utc_now())
    caps = Map.get(ctx, :capabilities, %Capabilities{})
    dispatch_mode = Map.get(cmd, :dispatch_mode, %{type: :start_immediately})
    fresh_context? = Map.get(cmd, :fresh_context, false)
    output_schema = Map.get(cmd, :output_schema)
    attachments = Map.get(cmd, :attachments, [])
    text = Map.get(cmd, :text, "")

    cond do
      not is_nil(thread.deleted_at) ->
        {:error, :thread_deleted}

      not is_nil(thread.archived_at) ->
        {:error, :thread_archived}

      Map.get(ctx, :provider_enabled, true) == false ->
        {:error, {:provider_instance_disabled, thread.provider_instance_id}}

      true ->
        case dispatch_mode do
          %{type: :steer_active, target_run_id: target_run_id} ->
            decide_steer_active(
              cmd,
              proj,
              caps,
              target_run_id,
              text,
              attachments,
              fresh_context?,
              output_schema,
              now
            )

          %{type: :restart_active, target_run_id: target_run_id} ->
            decide_restart_active(cmd, proj, caps, target_run_id, text, attachments, now)

          %{type: :defer_start} = mode ->
            decide_defer_start(
              cmd,
              proj,
              mode,
              text,
              attachments,
              fresh_context?,
              output_schema,
              now
            )

          %{type: :queue_after_active} ->
            if has_active_or_waiting_run?(proj) or Map.get(cmd, :explicit_queue, false) do
              decide_enqueue_run(cmd, proj, text, attachments, fresh_context?, output_schema, now)
            else
              decide_start_immediately(
                cmd,
                proj,
                text,
                attachments,
                fresh_context?,
                output_schema,
                now
              )
            end

          %{type: :start_immediately} ->
            if has_active_or_waiting_run?(proj) do
              {:error, :active_run_in_progress}
            else
              decide_start_immediately(
                cmd,
                proj,
                text,
                attachments,
                fresh_context?,
                output_schema,
                now
              )
            end

          other ->
            {:error, {:invalid_dispatch_mode, other}}
        end
    end
  end

  defp decide_start_immediately(
         cmd,
         %ThreadProjection{thread: thread} = proj,
         text,
         attachments,
         fresh_context?,
         output_schema,
         now
       ) do
    run_id = Map.get(cmd, :run_id) || Ids.run_id()
    message_id = Map.get(cmd, :message_id) || Ids.message_id()
    root_node_id = Ids.node_id()
    attempt_id = Ids.run_attempt_id()
    ordinal = next_run_ordinal(proj)
    selection = resolve_run_model_selection(cmd, thread)

    msg = %ConversationMessage{
      id: message_id,
      thread_id: thread.id,
      run_id: run_id,
      node_id: root_node_id,
      role: :user,
      text: text,
      attachments: attachments,
      streaming: false,
      follows_thread_selection: is_nil(Map.get(cmd, :model_selection)),
      created_by: Map.get(cmd, :created_by, :user),
      creation_source: Map.get(cmd, :creation_source, :user),
      created_at: now,
      updated_at: now
    }

    run = %Run{
      id: run_id,
      thread_id: thread.id,
      ordinal: ordinal,
      provider_instance_id: thread.provider_instance_id,
      model_selection: selection,
      user_message_id: message_id,
      root_node_id: root_node_id,
      active_attempt_id: attempt_id,
      status: :starting,
      requested_at: now,
      started_at: now,
      work_started_at: now,
      fresh_context: fresh_context?,
      output_schema: output_schema
    }

    attempt = %RunAttempt{
      id: attempt_id,
      run_id: run_id,
      attempt_ordinal: 1,
      root_node_id: root_node_id,
      provider_instance_id: thread.provider_instance_id,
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
      run_id: run_id,
      parent_node_id: nil,
      root_node_id: root_node_id,
      kind: :root_turn,
      status: :pending,
      started_at: now,
      updated_at: now
    }

    user_item = %TurnItem{
      id: Ids.turn_item_id(),
      thread_id: thread.id,
      run_id: run_id,
      node_id: root_node_id,
      type: :user_message,
      ordinal: next_turn_item_ordinal(proj),
      status: :completed,
      title: "User message",
      payload: %{message_id: message_id, text: text, intent: :turn_start},
      started_at: now,
      completed_at: now,
      updated_at: now
    }

    # If a fork transfer or ready handoff was pending and this run asks for fresh_context, supersede it.
    superseded_events =
      if fresh_context? do
        superseded_for_fresh_context_events(proj, thread.id, now)
      else
        []
      end

    events =
      superseded_events ++
        [
          %DomainEvent{
            type: :"message.updated",
            thread_id: thread.id,
            run_id: run_id,
            occurred_at: now,
            payload: msg
          },
          %DomainEvent{
            type: :"run.created",
            thread_id: thread.id,
            run_id: run_id,
            occurred_at: now,
            payload: run
          },
          %DomainEvent{
            type: :"run-attempt.created",
            thread_id: thread.id,
            run_id: run_id,
            occurred_at: now,
            payload: attempt
          },
          %DomainEvent{
            type: :"node.updated",
            thread_id: thread.id,
            run_id: run_id,
            occurred_at: now,
            payload: root_node
          },
          %DomainEvent{
            type: :"turn-item.updated",
            thread_id: thread.id,
            run_id: run_id,
            occurred_at: now,
            payload: user_item
          }
        ]

    effects = [
      %{
        thread_id: thread.id,
        request: %{type: :"provider-turn.start", run_id: run_id}
      }
    ]

    {:ok,
     %{
       events: events,
       effects: effects,
       result: %{
         run_id: run_id,
         message_id: message_id,
         attempt_id: attempt_id,
         status: :starting
       },
       cancel_effects: nil
     }}
  end

  defp decide_enqueue_run(
         cmd,
         %ThreadProjection{thread: thread} = proj,
         text,
         attachments,
         fresh_context?,
         output_schema,
         now
       ) do
    run_id = Map.get(cmd, :run_id) || Ids.run_id()
    message_id = Map.get(cmd, :message_id) || Ids.message_id()
    ordinal = next_run_ordinal(proj)
    queue_pos = next_queue_position(proj)
    selection = resolve_run_model_selection(cmd, thread)

    msg = %ConversationMessage{
      id: message_id,
      thread_id: thread.id,
      run_id: run_id,
      role: :user,
      text: text,
      attachments: attachments,
      streaming: false,
      follows_thread_selection: is_nil(Map.get(cmd, :model_selection)),
      created_by: Map.get(cmd, :created_by, :user),
      creation_source: Map.get(cmd, :creation_source, :user),
      created_at: now,
      updated_at: now
    }

    run = %Run{
      id: run_id,
      thread_id: thread.id,
      ordinal: ordinal,
      provider_instance_id: thread.provider_instance_id,
      model_selection: selection,
      user_message_id: message_id,
      status: :queued,
      queue_position: queue_pos,
      queue_held: queue_currently_held?(proj),
      explicit_queue: Map.get(cmd, :explicit_queue, false),
      requested_at: now,
      fresh_context: fresh_context?,
      output_schema: output_schema
    }

    events = [
      %DomainEvent{
        type: :"message.updated",
        thread_id: thread.id,
        run_id: run_id,
        occurred_at: now,
        payload: msg
      },
      %DomainEvent{
        type: :"run.created",
        thread_id: thread.id,
        run_id: run_id,
        occurred_at: now,
        payload: run
      }
    ]

    {:ok,
     %{
       events: events,
       effects: [],
       result: %{
         run_id: run_id,
         message_id: message_id,
         status: :queued,
         queue_position: queue_pos
       },
       cancel_effects: nil
     }}
  end

  defp decide_defer_start(
         cmd,
         %ThreadProjection{thread: thread} = proj,
         mode,
         text,
         attachments,
         fresh_context?,
         output_schema,
         now
       ) do
    run_id = Map.get(cmd, :run_id) || Ids.run_id()
    message_id = Map.get(cmd, :message_id) || Ids.message_id()
    ordinal = next_run_ordinal(proj)
    selection = resolve_run_model_selection(cmd, thread)

    msg = %ConversationMessage{
      id: message_id,
      thread_id: thread.id,
      run_id: run_id,
      role: :user,
      text: text,
      attachments: attachments,
      streaming: false,
      created_by: Map.get(cmd, :created_by, :user),
      creation_source: Map.get(cmd, :creation_source, :user),
      created_at: now,
      updated_at: now
    }

    run = %Run{
      id: run_id,
      thread_id: thread.id,
      ordinal: ordinal,
      provider_instance_id: thread.provider_instance_id,
      model_selection: selection,
      user_message_id: message_id,
      status: :preparing,
      workspace_preparation: Map.get(mode, :workspace_strategy),
      requested_at: now,
      fresh_context: fresh_context?,
      output_schema: output_schema
    }

    events = [
      %DomainEvent{
        type: :"message.updated",
        thread_id: thread.id,
        run_id: run_id,
        occurred_at: now,
        payload: msg
      },
      %DomainEvent{
        type: :"run.created",
        thread_id: thread.id,
        run_id: run_id,
        occurred_at: now,
        payload: run
      }
    ]

    {:ok,
     %{
       events: events,
       effects: [],
       result: %{run_id: run_id, message_id: message_id, status: :preparing},
       cancel_effects: nil
     }}
  end

  defp decide_steer_active(
         cmd,
         %ThreadProjection{thread: thread} = proj,
         caps,
         target_run_id,
         text,
         attachments,
         fresh_context?,
         output_schema,
         now
       ) do
    cond do
      fresh_context? ->
        {:error, :fresh_context_cannot_steer}

      not is_nil(output_schema) ->
        {:error, :output_schema_cannot_steer}

      Domain.live_question_request_ids(proj) != [] ->
        {:error, :live_question_blocks_steer}

      not caps.turns.supports_active_steering ->
        {:error, :active_steering_not_supported}

      attachments != [] and not caps.turns.active_steering_accepts_attachments ->
        {:error, :active_steering_does_not_accept_attachments}

      true ->
        with %Run{} = target <- find_run(proj, target_run_id) || {:error, :target_run_not_found},
             true <-
               Domain.decision_run_status(target) in [:running, :waiting] ||
                 {:error, {:target_run_not_steerable, target.status}},
             {:ok, ps_id, pt_id, pturn_id} <- active_turn_for_run(proj, target) do
          message_id = Map.get(cmd, :message_id) || Ids.message_id()

          msg = %ConversationMessage{
            id: message_id,
            thread_id: thread.id,
            run_id: target.id,
            node_id: target.root_node_id,
            role: :user,
            text: text,
            attachments: attachments,
            streaming: false,
            created_by: Map.get(cmd, :created_by, :user),
            creation_source: Map.get(cmd, :creation_source, :user),
            created_at: now,
            updated_at: now
          }

          steer_item = %TurnItem{
            id: Ids.turn_item_id(),
            thread_id: thread.id,
            run_id: target.id,
            node_id: target.root_node_id,
            provider_thread_id: pt_id,
            provider_turn_id: pturn_id,
            type: :user_message,
            ordinal: next_turn_item_ordinal(proj),
            status: :pending,
            title: "Steer message",
            payload: %{message_id: message_id, text: text, intent: :steer},
            started_at: now,
            updated_at: now
          }

          events = [
            %DomainEvent{
              type: :"message.updated",
              thread_id: thread.id,
              run_id: target.id,
              occurred_at: now,
              payload: msg
            },
            %DomainEvent{
              type: :"turn-item.updated",
              thread_id: thread.id,
              run_id: target.id,
              occurred_at: now,
              payload: steer_item
            }
          ]

          effects = [
            %{
              thread_id: thread.id,
              request: %{
                type: :"provider-turn.steer",
                provider_session_id: ps_id,
                provider_thread_id: pt_id,
                provider_turn_id: pturn_id,
                message_id: message_id,
                model_selection: Map.get(cmd, :model_selection)
              }
            }
          ]

          {:ok,
           %{
             events: events,
             effects: effects,
             result: %{target_run_id: target.id, message_id: message_id, steered: true},
             cancel_effects: nil
           }}
        else
          :error -> {:error, :no_active_provider_turn}
          {:error, reason} -> {:error, reason}
        end
    end
  end

  defp decide_restart_active(
         cmd,
         %ThreadProjection{thread: thread} = proj,
         caps,
         target_run_id,
         text,
         attachments,
         now
       ) do
    cond do
      not caps.turns.supports_steering_by_interrupt_restart ->
        {:error, :restart_active_not_supported}

      true ->
        with %Run{} = target <- find_run(proj, target_run_id) || {:error, :target_run_not_found},
             true <-
               Domain.decision_run_status(target) in [:starting, :running, :waiting] ||
                 {:error, {:target_run_not_restartable, target.status}},
             {:ok, ps_id, pt_id, pturn_id} <- active_turn_for_run(proj, target) do
          message_id = Map.get(cmd, :message_id) || Ids.message_id()
          new_attempt_id = Ids.run_attempt_id()
          prev_attempt = find_attempt(proj, target.active_attempt_id)
          next_attempt_ordinal = if(prev_attempt, do: prev_attempt.attempt_ordinal + 1, else: 2)
          selection = resolve_run_model_selection(cmd, thread)

          msg = %ConversationMessage{
            id: message_id,
            thread_id: thread.id,
            run_id: target.id,
            node_id: target.root_node_id,
            role: :user,
            text: text,
            attachments: attachments,
            streaming: false,
            created_at: now,
            updated_at: now
          }

          updated_run = %{
            target
            | user_message_id: message_id,
              active_attempt_id: new_attempt_id,
              model_selection: selection,
              status: :starting
          }

          new_attempt = %RunAttempt{
            id: new_attempt_id,
            run_id: target.id,
            attempt_ordinal: next_attempt_ordinal,
            root_node_id: target.root_node_id || Ids.node_id(),
            provider_instance_id: thread.provider_instance_id,
            provider_thread_id: pt_id,
            reason: :steering_restart,
            status: :pending,
            started_at: now,
            started_modes: %{
              runtime_mode: thread.runtime_mode,
              interaction_mode: thread.interaction_mode
            }
          }

          prev_attempt_ev =
            if prev_attempt do
              [
                %DomainEvent{
                  type: :"run-attempt.updated",
                  thread_id: thread.id,
                  run_id: target.id,
                  occurred_at: now,
                  payload: %{prev_attempt | status: :superseded, completed_at: now}
                }
              ]
            else
              []
            end

          events =
            prev_attempt_ev ++
              [
                %DomainEvent{
                  type: :"message.updated",
                  thread_id: thread.id,
                  run_id: target.id,
                  occurred_at: now,
                  payload: msg
                },
                %DomainEvent{
                  type: :"run.updated",
                  thread_id: thread.id,
                  run_id: target.id,
                  occurred_at: now,
                  payload: updated_run
                },
                %DomainEvent{
                  type: :"run-attempt.created",
                  thread_id: thread.id,
                  run_id: target.id,
                  occurred_at: now,
                  payload: new_attempt
                }
              ]

          effects = [
            %{
              thread_id: thread.id,
              request: %{
                type: :"provider-turn.restart",
                provider_session_id: ps_id,
                provider_thread_id: pt_id,
                provider_turn_id: pturn_id,
                interrupted_attempt_id: target.active_attempt_id,
                run_id: target.id
              }
            }
          ]

          {:ok,
           %{
             events: events,
             effects: effects,
             result: %{
               run_id: target.id,
               attempt_id: new_attempt_id,
               message_id: message_id,
               restarted: true
             },
             cancel_effects: nil
           }}
        else
          :error -> {:error, :no_active_provider_turn}
          {:error, reason} -> {:error, reason}
        end
    end
  end

  # ============================================================================
  # INTERNAL HELPERS
  # ============================================================================

  defp start_prepared_or_queued_run(%Run{} = run, %ThreadProjection{thread: thread} = proj, now) do
    root_node_id = run.root_node_id || Ids.node_id()
    attempt_id = Ids.run_attempt_id()

    updated_run = %{
      run
      | status: :starting,
        root_node_id: root_node_id,
        active_attempt_id: attempt_id,
        queue_position: nil,
        queue_held: false,
        started_at: now,
        work_started_at: now
    }

    attempt = %RunAttempt{
      id: attempt_id,
      run_id: run.id,
      attempt_ordinal: 1,
      root_node_id: root_node_id,
      provider_instance_id: thread.provider_instance_id,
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
      run_id: run.id,
      parent_node_id: nil,
      root_node_id: root_node_id,
      kind: :root_turn,
      status: :pending,
      started_at: now,
      updated_at: now
    }

    msg = Enum.find(proj.messages, &(&1.id == run.user_message_id))

    user_item_ev =
      if msg do
        [
          %DomainEvent{
            type: :"turn-item.updated",
            thread_id: thread.id,
            run_id: run.id,
            occurred_at: now,
            payload: %TurnItem{
              id: Ids.turn_item_id(),
              thread_id: thread.id,
              run_id: run.id,
              node_id: root_node_id,
              type: :user_message,
              ordinal: next_turn_item_ordinal(proj),
              status: :completed,
              title: "User message",
              payload: %{message_id: msg.id, text: msg.text, intent: :queued_turn},
              started_at: now,
              completed_at: now,
              updated_at: now
            }
          }
        ]
      else
        []
      end

    superseded_events =
      if run.fresh_context == true do
        superseded_for_fresh_context_events(proj, thread.id, now)
      else
        []
      end

    events =
      superseded_events ++
        [
          %DomainEvent{
            type: :"run.updated",
            thread_id: thread.id,
            run_id: run.id,
            occurred_at: now,
            payload: updated_run
          },
          %DomainEvent{
            type: :"run-attempt.created",
            thread_id: thread.id,
            run_id: run.id,
            occurred_at: now,
            payload: attempt
          },
          %DomainEvent{
            type: :"node.updated",
            thread_id: thread.id,
            run_id: run.id,
            occurred_at: now,
            payload: root_node
          }
        ] ++ user_item_ev

    effects = [%{thread_id: thread.id, request: %{type: :"provider-turn.start", run_id: run.id}}]

    {:ok,
     %{
       events: events,
       effects: effects,
       result: %{run_id: run.id, attempt_id: attempt_id, status: :starting},
       cancel_effects: nil
     }}
  end

  defp build_context_handoff(
         %ThreadProjection{thread: source_thread} = source_proj,
         target_thread_id,
         target_instance_id,
         now,
         ancestor_projections,
         opts \\ []
       ) do
    lookup = Map.put(ancestor_projections, source_thread.id, source_proj)

    fit_opts =
      opts
      |> Keyword.take([:through_run_ordinal, :source_run_ids, :token_cap, :byte_cap])
      |> Keyword.put(:projection_lookup, lookup)

    {:ok, fit} = ContextHandoffBudget.fit_handoff(source_proj, fit_opts)
    history_messages = fit.retained_messages
    summary = fit.summary || ContextHandoff.summarize_messages(history_messages)

    %ContextHandoff{
      id: Ids.context_handoff_id(),
      thread_id: target_thread_id,
      source_provider_instance_id: source_thread.provider_instance_id,
      target_provider_instance_id: target_instance_id,
      source_provider_thread_id:
        Keyword.get(opts, :source_provider_thread_id, source_thread.active_provider_thread_id),
      summary: summary,
      messages: history_messages,
      status: :ready,
      created_at: now,
      updated_at: now
    }
  end

  defp find_run(%ThreadProjection{runs: runs}, run_id), do: Enum.find(runs, &(&1.id == run_id))

  defp find_attempt(%ThreadProjection{attempts: attempts}, attempt_id),
    do: Enum.find(attempts, &(&1.id == attempt_id))

  defp find_interruptible_run(%ThreadProjection{runs: runs}) do
    runs
    |> Enum.reverse()
    |> Enum.find(&(&1.status in [:preparing, :starting, :running, :waiting]))
  end

  defp hold_queued_runs_events(%ThreadProjection{thread: thread, runs: runs}, now) do
    to_hold = Enum.filter(runs, &(&1.status == :queued and not &1.queue_held))

    events =
      Enum.map(to_hold, fn q ->
        %DomainEvent{
          type: :"run.updated",
          thread_id: thread.id,
          run_id: q.id,
          occurred_at: now,
          payload: %{q | queue_held: true}
        }
      end)

    {events, Enum.map(to_hold, & &1.id)}
  end

  defp decide_hold_stopped_queue(%ThreadProjection{} = proj, now) do
    {hold_events, held_run_ids} = hold_queued_runs_events(proj, now)

    if held_run_ids != [] do
      {:ok,
       %{
         events: hold_events,
         effects: [],
         result: %{stopped: true, held_run_ids: held_run_ids},
         cancel_effects: nil
       }}
    else
      {:ok,
       %{
         events: [],
         effects: [],
         result: %{stopped: false, reason: :no_active_run, held_run_ids: []},
         cancel_effects: nil
       }}
    end
  end

  defp has_active_or_waiting_run?(%ThreadProjection{runs: runs}, opts \\ []) do
    exclude = Keyword.get(opts, :exclude_run_id)

    Enum.any?(runs, fn r ->
      r.id != exclude and
        Domain.decision_run_status(r) in [:preparing, :starting, :running, :waiting]
    end)
  end

  defp queue_currently_held?(%ThreadProjection{runs: runs}) do
    Enum.any?(runs, &(&1.status == :queued and &1.queue_held == true))
  end

  defp active_provider_thread(%ThreadProjection{thread: %{active_provider_thread_id: nil}}),
    do: nil

  defp active_provider_thread(%ThreadProjection{
         thread: %{active_provider_thread_id: pt_id},
         provider_threads: pts
       }) do
    Enum.find(pts, &(&1.id == pt_id))
  end

  defp active_turn_for_run(%ThreadProjection{} = proj, %Run{} = run) do
    attempt = find_attempt(proj, run.active_attempt_id)
    pturn_id = attempt && attempt.provider_turn_id

    pt_id =
      (attempt && attempt.provider_thread_id) || run.provider_thread_id ||
        proj.thread.active_provider_thread_id

    pthread = Enum.find(proj.provider_threads, &(&1.id == pt_id))
    ps_id = pthread && pthread.provider_session_id

    if is_binary(ps_id) and is_binary(pt_id) and is_binary(pturn_id) do
      {:ok, ps_id, pt_id, pturn_id}
    else
      :error
    end
  end

  defp resolve_run_model_selection(cmd, %AppThread{model_selection: thread_sel}) do
    case Map.get(cmd, :model_selection) do
      %ModelSelection{} = ms -> ms
      _ -> thread_sel
    end
  end

  defp next_run_ordinal(%ThreadProjection{runs: []}), do: 1

  defp next_run_ordinal(%ThreadProjection{runs: runs}),
    do: Enum.max_by(runs, & &1.ordinal).ordinal + 1

  defp next_queue_position(%ThreadProjection{runs: runs}) do
    runs
    |> Enum.filter(&(&1.status == :queued and is_integer(&1.queue_position)))
    |> case do
      [] -> 1
      queued -> Enum.max_by(queued, & &1.queue_position).queue_position + 1
    end
  end

  defp next_turn_item_ordinal(%ThreadProjection{turn_items: []}), do: 1

  defp next_turn_item_ordinal(%ThreadProjection{turn_items: items}) do
    Enum.max_by(items, & &1.ordinal).ordinal + 1
  end
end
