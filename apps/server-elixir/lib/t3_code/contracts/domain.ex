defmodule T3Code.Contracts.Domain.ProviderRef do
  @moduledoc "Scoped reference to a native provider ID (thread, turn, item, or request)."
  @enforce_keys [:native_id]
  defstruct [:native_id, strength: :stable]

  @type strength :: :stable | :ephemeral | :synthetic
  @type t :: %__MODULE__{native_id: String.t(), strength: strength()}
end

defmodule T3Code.Contracts.Domain.AppThread do
  alias T3Code.Contracts.RuntimePolicy
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  @moduledoc "Mirrors `OrchestrationV2AppThread`."
  @enforce_keys [:id, :project_id, :title, :provider_instance_id, :model_selection]
  defstruct [
    :id,
    :project_id,
    :title,
    :provider_instance_id,
    :model_selection,
    runtime_mode: :full_access,
    interaction_mode: :default,
    branch: nil,
    worktree_path: nil,
    active_provider_thread_id: nil,
    history_origin: :native,
    lineage: %{parent_thread_id: nil, relationship_to_parent: nil},
    forked_from: nil,
    delegated_from: nil,
    tags: [],
    group: nil,
    tool_overrides: nil,
    settled_override: nil,
    settled_at: nil,
    archived_at: nil,
    deleted_at: nil,
    rollback_request_id: nil,
    rollback_failure: nil,
    created_by: :user,
    creation_source: :user,
    created_at: nil,
    updated_at: nil
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          project_id: String.t(),
          title: String.t(),
          provider_instance_id: String.t(),
          model_selection: ModelSelection.t(),
          runtime_mode: RuntimePolicy.runtime_mode(),
          interaction_mode: RuntimePolicy.interaction_mode(),
          branch: String.t() | nil,
          worktree_path: String.t() | nil,
          active_provider_thread_id: String.t() | nil,
          history_origin: atom(),
          lineage: map(),
          forked_from: map() | nil,
          delegated_from: map() | nil,
          tags: [String.t()],
          group: map() | nil,
          tool_overrides: map() | nil,
          settled_override: :settled | :active | nil,
          settled_at: DateTime.t() | nil,
          archived_at: DateTime.t() | nil,
          deleted_at: DateTime.t() | nil,
          rollback_request_id: String.t() | nil,
          rollback_failure: map() | nil,
          created_by: atom(),
          creation_source: atom(),
          created_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.Run do
  alias T3Code.Contracts.Failure.ProviderFailure
  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  @moduledoc "Mirrors `OrchestrationV2Run`."
  @enforce_keys [
    :id,
    :thread_id,
    :ordinal,
    :provider_instance_id,
    :model_selection,
    :user_message_id
  ]
  defstruct [
    :id,
    :thread_id,
    :ordinal,
    :provider_instance_id,
    :model_selection,
    :user_message_id,
    provider_thread_id: nil,
    root_node_id: nil,
    active_attempt_id: nil,
    status: :starting,
    queue_position: nil,
    queue_held: false,
    explicit_queue: false,
    steer_when_ready_run_id: nil,
    requested_at: nil,
    started_at: nil,
    work_started_at: nil,
    completed_at: nil,
    checkpoint_id: nil,
    checkpoint_pending: false,
    context_handoff_id: nil,
    restart_continuation_of_run_id: nil,
    usage_limit_continuation_of_run_id: nil,
    delegated_task_id: nil,
    workspace_preparation: nil,
    fresh_context: false,
    output_schema: nil,
    output: nil,
    failure: nil,
    stop_reason: nil
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          ordinal: pos_integer(),
          provider_instance_id: String.t(),
          model_selection: ModelSelection.t(),
          user_message_id: String.t(),
          provider_thread_id: String.t() | nil,
          root_node_id: String.t() | nil,
          active_attempt_id: String.t() | nil,
          status: T3Code.Contracts.Domain.run_status(),
          queue_position: pos_integer() | nil,
          queue_held: boolean(),
          explicit_queue: boolean(),
          steer_when_ready_run_id: String.t() | nil,
          requested_at: DateTime.t() | nil,
          started_at: DateTime.t() | nil,
          work_started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          checkpoint_id: String.t() | nil,
          checkpoint_pending: boolean(),
          context_handoff_id: String.t() | nil,
          restart_continuation_of_run_id: String.t() | nil,
          usage_limit_continuation_of_run_id: String.t() | nil,
          delegated_task_id: String.t() | nil,
          workspace_preparation: map() | nil,
          fresh_context: boolean(),
          output_schema: map() | nil,
          output: map() | nil,
          failure: ProviderFailure.t() | nil,
          stop_reason: String.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.RunAttempt do
  @moduledoc "Mirrors `OrchestrationV2RunAttempt`."
  @enforce_keys [:id, :run_id, :attempt_ordinal, :root_node_id, :provider_instance_id]
  defstruct [
    :id,
    :run_id,
    :attempt_ordinal,
    :root_node_id,
    :provider_instance_id,
    provider_thread_id: nil,
    provider_turn_id: nil,
    native_thread_id: nil,
    reason: :initial,
    status: :pending,
    started_at: nil,
    completed_at: nil,
    started_modes: nil
  ]

  @type reason :: :initial | :steering_restart | :retry | :provider_recovery
  @type status ::
          :pending | :running | :completed | :interrupted | :failed | :cancelled | :superseded

  @type t :: %__MODULE__{
          id: String.t(),
          run_id: String.t(),
          attempt_ordinal: pos_integer(),
          root_node_id: String.t(),
          provider_instance_id: String.t(),
          provider_thread_id: String.t() | nil,
          provider_turn_id: String.t() | nil,
          native_thread_id: String.t() | nil,
          reason: reason(),
          status: status(),
          started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          started_modes: map() | nil
        }
end

defmodule T3Code.Contracts.Domain.ExecutionNode do
  @moduledoc "Mirrors `OrchestrationV2ExecutionNode`."
  @enforce_keys [:id, :thread_id, :root_node_id, :kind]
  defstruct [
    :id,
    :thread_id,
    :root_node_id,
    :kind,
    run_id: nil,
    parent_node_id: nil,
    status: :pending,
    title: nil,
    started_at: nil,
    completed_at: nil,
    updated_at: nil
  ]

  @type kind ::
          :root_turn
          | :assistant_message
          | :reasoning
          | :plan
          | :todo_list
          | :tool_call
          | :approval_request
          | :user_input_request
          | :subagent
          | :system
          | :error

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          root_node_id: String.t(),
          kind: kind(),
          run_id: String.t() | nil,
          parent_node_id: String.t() | nil,
          status: atom(),
          title: String.t() | nil,
          started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.Subagent do
  @moduledoc "Mirrors `OrchestrationV2Subagent`."
  @enforce_keys [:id, :thread_id, :title]
  defstruct [
    :id,
    :thread_id,
    :title,
    run_id: nil,
    parent_node_id: nil,
    native_task_id: nil,
    child_thread_id: nil,
    status: :running,
    summary: nil,
    started_at: nil,
    completed_at: nil,
    updated_at: nil
  ]

  @type status ::
          :pending | :running | :waiting | :completed | :interrupted | :failed | :cancelled

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          title: String.t(),
          run_id: String.t() | nil,
          parent_node_id: String.t() | nil,
          native_task_id: String.t() | nil,
          child_thread_id: String.t() | nil,
          status: status(),
          summary: String.t() | nil,
          started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.ProviderSession do
  alias T3Code.Contracts.Capabilities
  @moduledoc "Mirrors `OrchestrationV2ProviderSession`."
  @enforce_keys [:id, :driver, :provider_instance_id]
  defstruct [
    :id,
    :driver,
    :provider_instance_id,
    status: :starting,
    capabilities: %Capabilities{},
    startup_phase: nil,
    startup_phase_thread_id: nil,
    started_at: nil,
    updated_at: nil,
    detached_at: nil,
    detach_reason: nil,
    last_error: nil
  ]

  @type status :: :starting | :ready | :running | :waiting | :idle | :closed | :error

  @type t :: %__MODULE__{
          id: String.t(),
          driver: atom() | String.t(),
          provider_instance_id: String.t(),
          status: status(),
          capabilities: Capabilities.t(),
          startup_phase: atom() | String.t() | nil,
          startup_phase_thread_id: String.t() | nil,
          started_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil,
          detached_at: DateTime.t() | nil,
          detach_reason: String.t() | nil,
          last_error: String.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.ProviderThread do
  alias T3Code.Contracts.Domain.ProviderRef
  @moduledoc "Mirrors `OrchestrationV2ProviderThread`."
  @enforce_keys [:id, :provider_instance_id, :driver]
  defstruct [
    :id,
    :provider_instance_id,
    :driver,
    app_thread_id: nil,
    provider_session_id: nil,
    native_thread_ref: nil,
    status: :active,
    first_run_ordinal: nil,
    last_run_ordinal: nil,
    handoff_ids: [],
    forked_from: nil,
    pending_background_tasks: [],
    token_usage: nil,
    native_metadata: nil,
    created_at: nil,
    updated_at: nil
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          provider_instance_id: String.t(),
          driver: atom() | String.t(),
          app_thread_id: String.t() | nil,
          provider_session_id: String.t() | nil,
          native_thread_ref: ProviderRef.t() | nil,
          status: :active | :broken | :retired | :archived,
          first_run_ordinal: pos_integer() | nil,
          last_run_ordinal: pos_integer() | nil,
          handoff_ids: [String.t()],
          forked_from: map() | nil,
          pending_background_tasks: [map()],
          token_usage: map() | nil,
          native_metadata: map() | nil,
          created_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.ProviderTurn do
  alias T3Code.Contracts.Domain.ProviderRef
  @moduledoc "Mirrors `OrchestrationV2ProviderTurn`."
  @enforce_keys [:id, :provider_thread_id, :node_id, :ordinal]
  defstruct [
    :id,
    :provider_thread_id,
    :node_id,
    :ordinal,
    run_attempt_id: nil,
    native_turn_ref: nil,
    native_thread_ref: nil,
    status: :pending,
    started_at: nil,
    completed_at: nil,
    token_usage: nil,
    model: nil,
    prompt_dropped: false
  ]

  @type status :: :pending | :running | :completed | :interrupted | :failed | :cancelled

  @type t :: %__MODULE__{
          id: String.t(),
          provider_thread_id: String.t(),
          node_id: String.t(),
          ordinal: pos_integer(),
          run_attempt_id: String.t() | nil,
          native_turn_ref: ProviderRef.t() | nil,
          native_thread_ref: ProviderRef.t() | nil,
          status: status(),
          started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          token_usage: map() | nil,
          model: String.t() | nil,
          prompt_dropped: boolean()
        }
end

defmodule T3Code.Contracts.Domain.RuntimeRequest do
  alias T3Code.Contracts.RuntimePolicy
  alias T3Code.Contracts.Domain.ProviderRef
  @moduledoc "Mirrors `OrchestrationV2RuntimeRequest`."
  @enforce_keys [:id, :node_id, :kind, :response_capability]
  defstruct [
    :id,
    :node_id,
    :kind,
    :response_capability,
    provider_turn_id: nil,
    native_request_ref: nil,
    status: :pending,
    prompt: nil,
    options: [],
    questions: [],
    decision: nil,
    feedback: nil,
    answers: nil,
    created_at: nil,
    resolved_at: nil
  ]

  @type status :: :pending | :resolved | :expired | :cancelled
  @type response_capability ::
          {:live, String.t(), keyword()}
          | :message
          | {:not_resumable, String.t()}

  @type t :: %__MODULE__{
          id: String.t(),
          node_id: String.t(),
          kind: RuntimePolicy.request_kind(),
          response_capability: response_capability(),
          provider_turn_id: String.t() | nil,
          native_request_ref: ProviderRef.t() | nil,
          status: status(),
          prompt: String.t() | nil,
          options: [map()],
          questions: [map()],
          decision: RuntimePolicy.approval_decision() | nil,
          feedback: String.t() | nil,
          answers: map() | nil,
          created_at: DateTime.t() | nil,
          resolved_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.ConversationMessage do
  @moduledoc "Mirrors `OrchestrationV2ConversationMessage`."
  @enforce_keys [:id, :thread_id, :role, :text]
  defstruct [
    :id,
    :thread_id,
    :role,
    :text,
    run_id: nil,
    node_id: nil,
    attachments: [],
    streaming: false,
    follows_thread_selection: false,
    created_by: :user,
    creation_source: :user,
    sender_thread_id: nil,
    scheduled_task_id: nil,
    created_at: nil,
    updated_at: nil
  ]

  @type role :: :user | :assistant | :system

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          role: role(),
          text: String.t(),
          run_id: String.t() | nil,
          node_id: String.t() | nil,
          attachments: [map()],
          streaming: boolean(),
          follows_thread_selection: boolean(),
          created_by: atom(),
          creation_source: atom(),
          sender_thread_id: String.t() | nil,
          scheduled_task_id: String.t() | nil,
          created_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.TurnItem do
  alias T3Code.Contracts.Domain.ProviderRef
  @moduledoc "Mirrors `OrchestrationV2TurnItem`."
  @enforce_keys [:id, :thread_id, :type, :ordinal]
  defstruct [
    :id,
    :thread_id,
    :type,
    :ordinal,
    run_id: nil,
    node_id: nil,
    provider_thread_id: nil,
    provider_turn_id: nil,
    native_item_ref: nil,
    parent_item_id: nil,
    status: :running,
    title: nil,
    payload: %{},
    started_at: nil,
    completed_at: nil,
    updated_at: nil
  ]

  @type item_type ::
          :user_message
          | :assistant_message
          | :reasoning
          | :proposed_plan
          | :todo_list
          | :user_input_request
          | :file_change
          | :command_execution
          | :file_search
          | :web_search
          | :approval_request
          | :checkpoint
          | :run_interrupt_request
          | :run_interrupt_result
          | :system_notice
          | :error
          | :compaction
          | :handoff
          | :fork
          | :subagent
          | :dynamic_tool
          | :notification

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          type: item_type(),
          ordinal: non_neg_integer(),
          run_id: String.t() | nil,
          node_id: String.t() | nil,
          provider_thread_id: String.t() | nil,
          provider_turn_id: String.t() | nil,
          native_item_ref: ProviderRef.t() | nil,
          parent_item_id: String.t() | nil,
          status: atom(),
          title: String.t() | nil,
          payload: map(),
          started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.PlanArtifact do
  @moduledoc "Mirrors `OrchestrationV2PlanArtifact` (todo_list or proposed_plan)."
  @enforce_keys [:id, :thread_id, :kind]
  defstruct [
    :id,
    :thread_id,
    :kind,
    run_id: nil,
    node_id: nil,
    title: nil,
    markdown: nil,
    steps: [],
    status: :draft,
    updated_at: nil
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          kind: :todo_list | :proposed_plan,
          run_id: String.t() | nil,
          node_id: String.t() | nil,
          title: String.t() | nil,
          markdown: String.t() | nil,
          steps: [map()],
          status: atom(),
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.CheckpointScope do
  @moduledoc "Mirrors `OrchestrationV2CheckpointScope`."
  @enforce_keys [:id, :thread_id, :workspace_root]
  defstruct [:id, :thread_id, :workspace_root, created_at: nil]

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          workspace_root: String.t(),
          created_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.Checkpoint do
  @moduledoc "Mirrors `OrchestrationV2Checkpoint`."
  @enforce_keys [:id, :thread_id, :scope_id, :run_id]
  defstruct [
    :id,
    :thread_id,
    :scope_id,
    :run_id,
    git_ref: nil,
    tree_sha: nil,
    files_changed: [],
    captured_at: nil
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          scope_id: String.t(),
          run_id: String.t(),
          git_ref: String.t() | nil,
          tree_sha: String.t() | nil,
          files_changed: [map()],
          captured_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.ContextHandoff do
  @moduledoc "Mirrors `OrchestrationV2ContextHandoff` for portable cross-provider switching & forks."
  @enforce_keys [:id, :thread_id, :source_provider_instance_id, :target_provider_instance_id]
  defstruct [
    :id,
    :thread_id,
    :source_provider_instance_id,
    :target_provider_instance_id,
    source_provider_thread_id: nil,
    summary: nil,
    messages: [],
    status: :ready,
    created_at: nil,
    updated_at: nil
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          thread_id: String.t(),
          source_provider_instance_id: String.t(),
          target_provider_instance_id: String.t(),
          source_provider_thread_id: String.t() | nil,
          summary: String.t() | nil,
          messages: [map()],
          status: :pending | :ready | :applied | :superseded | :failed,
          created_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }

  @doc "Formats the conversation supplied to adapters that accept a text handoff."
  def summarize_messages(messages) do
    Enum.map_join(messages, "\n", fn %{role: role, text: text} -> "[#{role}] #{text}" end)
  end
end

defmodule T3Code.Contracts.Domain.ContextTransfer do
  @moduledoc "Mirrors `OrchestrationV2ContextTransfer` (fork or merge_back)."
  @enforce_keys [:id, :type, :source_thread_id, :target_thread_id]
  defstruct [
    :id,
    :type,
    :source_thread_id,
    :target_thread_id,
    source_point: nil,
    resolution: :handoff,
    status: :pending,
    handoff_id: nil,
    error: nil,
    created_at: nil,
    updated_at: nil
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          type: :fork | :merge_back,
          source_thread_id: String.t(),
          target_thread_id: String.t(),
          source_point: map() | nil,
          resolution: :native_fork | :handoff,
          status: :pending | :completed | :superseded | :failed,
          handoff_id: String.t() | nil,
          error: String.t() | nil,
          created_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.ThreadProjection do
  alias T3Code.Contracts.Domain.{
    AppThread,
    Checkpoint,
    CheckpointScope,
    ContextHandoff,
    ContextTransfer,
    ConversationMessage,
    ExecutionNode,
    PlanArtifact,
    ProviderSession,
    ProviderThread,
    ProviderTurn,
    Run,
    RunAttempt,
    RuntimeRequest,
    Subagent,
    TurnItem
  }

  @moduledoc """
  Complete read-model projection for one thread, mirroring
  `OrchestrationV2ThreadProjection` in T3 Code v0.1.17.
  """
  @enforce_keys [:thread]
  defstruct [
    :thread,
    runs: [],
    attempts: [],
    nodes: [],
    subagents: [],
    provider_sessions: [],
    provider_threads: [],
    provider_turns: [],
    runtime_requests: [],
    messages: [],
    plans: [],
    turn_items: [],
    checkpoint_scopes: [],
    checkpoints: [],
    context_handoffs: [],
    context_transfers: [],
    updated_at: nil
  ]

  @type t :: %__MODULE__{
          thread: AppThread.t(),
          runs: [Run.t()],
          attempts: [RunAttempt.t()],
          nodes: [ExecutionNode.t()],
          subagents: [Subagent.t()],
          provider_sessions: [ProviderSession.t()],
          provider_threads: [ProviderThread.t()],
          provider_turns: [ProviderTurn.t()],
          runtime_requests: [RuntimeRequest.t()],
          messages: [ConversationMessage.t()],
          plans: [PlanArtifact.t()],
          turn_items: [TurnItem.t()],
          checkpoint_scopes: [CheckpointScope.t()],
          checkpoints: [Checkpoint.t()],
          context_handoffs: [ContextHandoff.t()],
          context_transfers: [ContextTransfer.t()],
          updated_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.DomainEvent do
  @moduledoc "Unsequenced domain event emitted by the Orchestrator or ProviderEventIngestor."
  @enforce_keys [:type, :thread_id, :payload]
  defstruct [
    :id,
    :type,
    :thread_id,
    :payload,
    run_id: nil,
    provider_instance_id: nil,
    command_id: nil,
    occurred_at: nil
  ]

  @type t :: %__MODULE__{
          id: String.t() | nil,
          type: atom(),
          thread_id: String.t(),
          payload: map() | struct(),
          run_id: String.t() | nil,
          provider_instance_id: String.t() | nil,
          command_id: String.t() | nil,
          occurred_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.StoredEvent do
  alias T3Code.Contracts.Domain.DomainEvent
  @moduledoc "Persisted, monotonically sequenced domain event."
  @enforce_keys [:sequence, :event]
  defstruct [:sequence, :event]

  @type t :: %__MODULE__{
          sequence: pos_integer(),
          event: DomainEvent.t()
        }
end

defmodule T3Code.Contracts.Domain.OutboxEffect do
  @moduledoc "Mirrors `OrchestrationEffectV2` in `EffectOutbox.ts`."
  @enforce_keys [:id, :command_id, :thread_id, :request]
  defstruct [
    :id,
    :command_id,
    :thread_id,
    :request,
    rowid: 0,
    lane: :turns,
    status: :pending,
    attempt_count: 0,
    available_at: nil,
    lease_owner: nil,
    created_at: nil,
    updated_at: nil,
    completed_at: nil,
    last_error: nil
  ]

  @type lane :: :control | :turns | :titles | :housekeeping
  @type status :: :pending | :running | :completed | :failed | :cancelled

  @type t :: %__MODULE__{
          id: String.t(),
          command_id: String.t(),
          thread_id: String.t(),
          request: map(),
          rowid: non_neg_integer(),
          lane: lane(),
          status: status(),
          attempt_count: non_neg_integer(),
          available_at: DateTime.t() | nil,
          lease_owner: String.t() | nil,
          created_at: DateTime.t() | nil,
          updated_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil,
          last_error: String.t() | nil
        }
end

defmodule T3Code.Contracts.Domain.CommandReceipt do
  @moduledoc "Durable idempotency receipt keyed by `command_id`."
  @enforce_keys [:command_id, :thread_id, :command_type, :status]
  defstruct [
    :command_id,
    :thread_id,
    :command_type,
    :status,
    result: nil,
    event_sequences: [],
    effect_ids: [],
    created_at: nil
  ]

  @type t :: %__MODULE__{
          command_id: String.t(),
          thread_id: String.t(),
          command_type: atom(),
          status: :accepted | :rejected,
          result: map() | nil,
          event_sequences: [pos_integer()],
          effect_ids: [String.t()],
          created_at: DateTime.t() | nil
        }
end

defmodule T3Code.Contracts.Domain do
  @moduledoc """
  Core Orchestration V2 domain entities, events, projections, outbox effects,
  and provider adapter events mirroring `packages/contracts/src/orchestrationV2.ts`,
  `EffectOutbox.ts`, and `ProviderAdapter.ts` in T3 Code v0.1.17.
  """

  @type run_status ::
          :preparing
          | :queued
          | :starting
          | :running
          | :waiting
          | :completed
          | :interrupted
          | :failed
          | :cancelled
          | :rolled_back

  @active_run_statuses [:preparing, :starting, :running, :waiting]
  @handoff_blocking_run_statuses [:preparing, :queued, :starting, :running, :waiting]
  @terminal_run_statuses [:completed, :interrupted, :failed, :cancelled, :rolled_back]

  @spec active_run_statuses() :: [run_status()]
  def active_run_statuses, do: @active_run_statuses

  @spec handoff_blocking_run_statuses() :: [run_status()]
  def handoff_blocking_run_statuses, do: @handoff_blocking_run_statuses

  @spec terminal_run_statuses() :: [run_status()]
  def terminal_run_statuses, do: @terminal_run_statuses

  @spec run_active?(run_status()) :: boolean()
  def run_active?(status), do: status in @active_run_statuses

  @spec run_terminal?(run_status()) :: boolean()
  def run_terminal?(status), do: status in @terminal_run_statuses

  alias T3Code.Contracts.Domain.{
    ProviderSession,
    ProviderTurn,
    Run,
    RuntimeRequest,
    ThreadProjection,
    TurnItem
  }

  alias T3Code.Contracts.Failure.ProviderFailure

  @doc """
  Live questions a running provider turn waits on. A message steered into that turn never reaches them.
  Direct port of `liveQuestionRequestIds` in `packages/contracts/src/orchestrationV2.ts`.
  """
  @spec live_question_request_ids(ThreadProjection.t()) :: [String.t()]
  def live_question_request_ids(%ThreadProjection{
        runtime_requests: requests,
        provider_turns: turns
      }) do
    running_turn_ids =
      turns
      |> Enum.filter(&(&1.status == :running))
      |> MapSet.new(& &1.id)

    for %RuntimeRequest{
          id: id,
          status: :pending,
          kind: :user_input,
          response_capability: {:live, _session_id, _opts},
          provider_turn_id: turn_id
        } <- requests,
        is_binary(turn_id),
        MapSet.member?(running_turn_ids, turn_id) do
      id
    end
  end

  @doc """
  Returns true if a thread has active foreground work (preparing/starting/running/waiting)
  or a pending post-turn checkpoint capture.
  """
  @spec work_active?(ThreadProjection.t()) :: boolean()
  def work_active?(%ThreadProjection{runs: runs}) do
    Enum.any?(runs, fn %Run{status: status, checkpoint_pending: cp_pending} ->
      run_active?(status) or cp_pending == true
    end)
  end

  @doc """
  Derives the thread's shell status (`:idle` or the latest active/most-recent run status).
  Note: While a completed run still has `checkpoint_pending: true`, command decisions
  treat it as `:waiting` so steers/queued turns/rollbacks line up behind checkpoint capture,
  whereas clients observe the run itself as `:completed` (`01_architecture.md`).
  """
  @spec decision_run_status(Run.t()) :: run_status()
  def decision_run_status(%Run{status: :completed, checkpoint_pending: true}), do: :waiting
  def decision_run_status(%Run{status: status}), do: status

  @spec shell_thread_status(ThreadProjection.t()) :: :idle | run_status()
  def shell_thread_status(%ThreadProjection{runs: []}), do: :idle

  def shell_thread_status(%ThreadProjection{runs: runs}) do
    case Enum.find(Enum.reverse(runs), &run_active?(&1.status)) do
      %Run{status: status} ->
        status

      nil ->
        case Enum.find(Enum.reverse(runs), &(&1.status == :queued)) do
          %Run{status: :queued} -> :queued
          nil -> :idle
        end
    end
  end

  @doc """
  Returns true when a run was cancelled before it ever started (excluding
  restart continuations). Mirrors `cancelledBeforeStart` / `neverStarted` in
  `apps/server/src/orchestration-v2/RestartBackgroundNote.ts` (T3 Code v0.1.17).
  """
  @spec cancelled_before_start?(Run.t()) :: boolean()
  def cancelled_before_start?(%Run{
        status: :cancelled,
        started_at: nil,
        restart_continuation_of_run_id: nil
      }),
      do: true

  def cancelled_before_start?(%Run{}), do: false

  @doc """
  Returns the highest-ordinal run that is neither `:queued` nor cancelled before
  starting. Mirrors `latestStartedRun` in `Orchestrator.ts` (T3 Code v0.1.17).
  """
  @spec latest_started_run([Run.t()]) :: Run.t() | nil
  def latest_started_run(runs) when is_list(runs) do
    runs
    |> Enum.filter(fn %Run{} = run ->
      run.status != :queued and not cancelled_before_start?(run)
    end)
    |> Enum.max_by(& &1.ordinal, fn -> nil end)
  end

  @doc """
  Compares execution order of two runs; unfinished runs (`completed_at: nil`)
  count as latest, with ties broken by `ordinal`. Mirrors `runRanAfter` in
  `packages/shared/src/orchestrationV2ThreadError.ts` (T3 Code v0.1.17).
  """
  @spec run_ran_after?(Run.t(), Run.t()) :: boolean()
  def run_ran_after?(%Run{} = run, %Run{} = other) do
    case {run.completed_at, other.completed_at} do
      {nil, nil} ->
        run.ordinal > other.ordinal

      {nil, %DateTime{}} ->
        true

      {%DateTime{}, nil} ->
        false

      {%DateTime{} = a, %DateTime{} = b} ->
        case DateTime.compare(a, b) do
          :gt -> true
          :lt -> false
          :eq -> run.ordinal > other.ordinal
        end
    end
  end

  @doc """
  Returns the latest run that actually executed (excluding `:queued` runs and
  runs cancelled before starting). Mirrors `latestExecutedRun` in
  `packages/shared/src/orchestrationV2ThreadError.ts` (T3 Code v0.1.17).
  """
  @spec latest_executed_run([Run.t()]) :: Run.t() | nil
  def latest_executed_run(runs) when is_list(runs) do
    Enum.reduce(runs, nil, fn %Run{} = run, latest ->
      cond do
        run.status == :queued ->
          latest

        run.status == :cancelled and is_nil(run.started_at) ->
          latest

        is_nil(latest) or run_ran_after?(run, latest) ->
          run

        true ->
          latest
      end
    end)
  end

  @doc """
  Returns the latest root `ProviderFailure` for a failed run, consulting failed
  root `:error` turn items first and falling back to `run.failure`.
  Mirrors `latestRootProviderFailure` in `orchestrationV2ThreadError.ts`.
  """
  @spec latest_root_provider_failure(Run.t() | nil, [TurnItem.t()]) :: ProviderFailure.t() | nil
  def latest_root_provider_failure(nil, _turn_items), do: nil

  def latest_root_provider_failure(%Run{status: status}, _turn_items) when status != :failed,
    do: nil

  def latest_root_provider_failure(%Run{} = run, turn_items) when is_list(turn_items) do
    item_failure =
      turn_items
      |> Enum.filter(fn %TurnItem{} = item ->
        item.type == :error and item.status == :failed and item.run_id == run.id and
          item.node_id == run.root_node_id and
          match?(%ProviderFailure{}, item.payload[:failure])
      end)
      |> Enum.sort_by(
        fn %TurnItem{} = item ->
          ts = if(item.updated_at, do: DateTime.to_unix(item.updated_at, :microsecond), else: 0)
          {ts, item.ordinal || 0, item.id}
        end,
        :desc
      )
      |> List.first()
      |> then(fn
        %TurnItem{payload: %{failure: %ProviderFailure{} = f}} -> f
        _ -> nil
      end)

    item_failure || run.failure
  end

  @doc """
  Returns true when a usage-limit failure on `provider_instance_id` holds the
  thread's queue. Mirrors `usageLimitHoldsQueue` in `Orchestrator.ts:1283`
  (T3 Code v0.1.17):
  - Without `now` (manual `queue.resume` / `queued-run.start`), only a usage
    limit on `latest_executed_run(runs)` holds the queue.
  - With `now` (automatic queue promotion), a usage limit with a future
    `reset_at` still holds even if another provider ran since.
  """
  @spec usage_limit_holds_queue?(ThreadProjection.t(), String.t(), DateTime.t() | nil) ::
          boolean()
  def usage_limit_holds_queue?(%ThreadProjection{} = proj, provider_instance_id, now \\ nil) do
    provider_runs = Enum.filter(proj.runs, &(&1.provider_instance_id == provider_instance_id))
    latest_for_provider = latest_executed_run(provider_runs)
    failure = latest_root_provider_failure(latest_for_provider, proj.turn_items)

    session_error =
      proj.provider_sessions
      |> Enum.filter(&(&1.provider_instance_id == provider_instance_id))
      |> Enum.max_by(
        fn %ProviderSession{updated_at: u} ->
          if(u, do: DateTime.to_unix(u, :microsecond), else: 0)
        end,
        fn -> nil end
      )
      |> then(fn
        %ProviderSession{last_error: err} -> err
        _ -> nil
      end)

    current_failure =
      if is_binary(session_error) and not is_nil(failure) and session_error != failure.message do
        nil
      else
        failure
      end

    case current_failure do
      %ProviderFailure{class: :usage_limit} = f ->
        latest_overall = latest_executed_run(proj.runs)

        cond do
          latest_overall && latest_overall.id == latest_for_provider.id ->
            true

          is_nil(now) ->
            false

          match?(%DateTime{}, f.reset_at) ->
            DateTime.compare(f.reset_at, now) == :gt

          is_binary(f.reset_at) ->
            case DateTime.from_iso8601(f.reset_at) do
              {:ok, dt, _} -> DateTime.compare(dt, now) == :gt
              _ -> false
            end

          true ->
            false
        end

      _ ->
        false
    end
  end
end
