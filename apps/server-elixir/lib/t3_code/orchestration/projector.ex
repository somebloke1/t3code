defmodule T3Code.Orchestration.Projector do
  @moduledoc """
  Pure, deterministic event-to-projection reducer mirroring `ProjectionStore.ts`
  in T3 Code v0.1.17.

  Given a current `ThreadProjection.t() | nil` and a `DomainEvent.t()` (or list of
  events), produces the updated `ThreadProjection.t()` with zero side effects.
  """

  alias T3Code.Contracts.Domain.{
    AppThread,
    Checkpoint,
    CheckpointScope,
    ContextHandoff,
    ContextTransfer,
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

  @spec apply_events(ThreadProjection.t() | nil, [DomainEvent.t()]) :: ThreadProjection.t() | nil
  def apply_events(projection, events) when is_list(events) do
    Enum.reduce(events, projection, &apply_event(&2, &1))
  end

  @spec apply_event(ThreadProjection.t() | nil, DomainEvent.t()) :: ThreadProjection.t()
  def apply_event(nil, %DomainEvent{
        type: :"thread.created",
        payload: %AppThread{} = thread,
        occurred_at: at
      }) do
    now = at || thread.updated_at || DateTime.utc_now()
    %ThreadProjection{thread: %{thread | updated_at: now}, updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"thread.created",
        payload: %AppThread{} = thread,
        occurred_at: at
      }) do
    now = at || thread.updated_at || DateTime.utc_now()
    %{proj | thread: %{thread | updated_at: now}, updated_at: now}
  end

  def apply_event(%ThreadProjection{thread: thread} = proj, %DomainEvent{
        type: :"thread.updated",
        payload: updates,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()

    updated_thread =
      case updates do
        %AppThread{} = full -> %{full | updated_at: now}
        map when is_map(map) -> struct(thread, Map.put(map, :updated_at, now))
      end

    %{proj | thread: updated_thread, updated_at: now}
  end

  def apply_event(%ThreadProjection{thread: thread} = proj, %DomainEvent{
        type: :"thread.deleted",
        payload: updates,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()

    updated_thread =
      case updates do
        %AppThread{} = full ->
          %{full | deleted_at: full.deleted_at || thread.deleted_at || now, updated_at: now}

        map when is_map(map) ->
          deleted_at = Map.get(map, :deleted_at) || thread.deleted_at || now
          struct(thread, map |> Map.put(:deleted_at, deleted_at) |> Map.put(:updated_at, now))
      end

    %{proj | thread: updated_thread, updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"run.created",
        payload: %Run{} = run,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | runs: upsert_by_id(proj.runs, run), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"run.updated",
        payload: %Run{} = run,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    # Preserve `output` written by `run.output-submitted` unless explicitly present.
    existing = Enum.find(proj.runs, &(&1.id == run.id))

    merged =
      if existing && is_nil(run.output) && not is_nil(existing.output) do
        %{run | output: existing.output}
      else
        run
      end

    %{proj | runs: upsert_by_id(proj.runs, merged), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"run.output-submitted",
        payload: %{run_id: run_id, output: output},
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()

    runs =
      Enum.map(proj.runs, fn
        %Run{id: ^run_id} = r -> %{r | output: output}
        r -> r
      end)

    %{proj | runs: runs, updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"run-attempt.created",
        payload: %RunAttempt{} = attempt,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | attempts: upsert_by_id(proj.attempts, attempt), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"run-attempt.updated",
        payload: %RunAttempt{} = attempt,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | attempts: upsert_by_id(proj.attempts, attempt), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"node.updated",
        payload: %ExecutionNode{} = node,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | nodes: upsert_by_id(proj.nodes, node), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"subagent.updated",
        payload: %Subagent{} = subagent,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | subagents: upsert_by_id(proj.subagents, subagent), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"provider-session.updated",
        payload: %ProviderSession{} = session,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | provider_sessions: upsert_by_id(proj.provider_sessions, session), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"provider-session.detached",
        payload: %{provider_session_id: session_id} = payload,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    reason = Map.get(payload, :reason)

    sessions =
      Enum.map(proj.provider_sessions, fn
        %ProviderSession{id: ^session_id} = s ->
          %{s | status: :closed, detached_at: now, detach_reason: reason, updated_at: now}

        s ->
          s
      end)

    %{proj | provider_sessions: sessions, updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"provider-thread.updated",
        payload: %ProviderThread{} = pthread,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()

    updated_thread =
      if pthread.status == :active and pthread.app_thread_id == proj.thread.id do
        %{proj.thread | active_provider_thread_id: pthread.id, updated_at: now}
      else
        proj.thread
      end

    %{
      proj
      | thread: updated_thread,
        provider_threads: upsert_by_id(proj.provider_threads, pthread),
        updated_at: now
    }
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"provider-turn.updated",
        payload: %ProviderTurn{} = pturn,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | provider_turns: upsert_by_id(proj.provider_turns, pturn), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"runtime-request.updated",
        payload: %RuntimeRequest{} = req,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | runtime_requests: upsert_by_id(proj.runtime_requests, req), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"message.updated",
        payload: %ConversationMessage{} = msg,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | messages: upsert_by_id(proj.messages, msg), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"turn-item.updated",
        payload: %TurnItem{} = item,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()

    items =
      proj.turn_items
      |> upsert_by_id(item)
      |> Enum.sort_by(&{&1.ordinal, &1.id})

    %{proj | turn_items: items, updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"plan.updated",
        payload: %PlanArtifact{} = plan,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | plans: upsert_by_id(proj.plans, plan), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"checkpoint-scope.created",
        payload: %CheckpointScope{} = scope,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | checkpoint_scopes: upsert_by_id(proj.checkpoint_scopes, scope), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"checkpoint.captured",
        payload: %Checkpoint{} = checkpoint,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()

    runs =
      Enum.map(proj.runs, fn
        %Run{id: id} = r when id == checkpoint.run_id ->
          %{r | checkpoint_id: checkpoint.id, checkpoint_pending: false}

        r ->
          r
      end)

    %{
      proj
      | runs: runs,
        checkpoints: upsert_by_id(proj.checkpoints, checkpoint),
        updated_at: now
    }
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"checkpoint.rollback-requested",
        payload: %{request_id: request_id},
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()

    thread = %{
      proj.thread
      | rollback_request_id: request_id,
        rollback_failure: nil,
        updated_at: now
    }

    %{proj | thread: thread, updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"context-handoff.updated",
        payload: %ContextHandoff{} = handoff,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | context_handoffs: upsert_by_id(proj.context_handoffs, handoff), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"context-transfer.created",
        payload: %ContextTransfer{} = transfer,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | context_transfers: upsert_by_id(proj.context_transfers, transfer), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{
        type: :"context-transfer.updated",
        payload: %ContextTransfer{} = transfer,
        occurred_at: at
      }) do
    now = at || DateTime.utc_now()
    %{proj | context_transfers: upsert_by_id(proj.context_transfers, transfer), updated_at: now}
  end

  def apply_event(%ThreadProjection{} = proj, %DomainEvent{occurred_at: at}) do
    %{proj | updated_at: at || proj.updated_at || DateTime.utc_now()}
  end

  defp upsert_by_id(list, %{id: id} = item) do
    case Enum.find_index(list, &(&1.id == id)) do
      nil -> list ++ [item]
      idx -> List.replace_at(list, idx, item)
    end
  end
end
