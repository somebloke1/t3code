defmodule T3Code.Contracts.Capabilities.Sessions do
  @moduledoc false
  defstruct supports_multiple_provider_threads_per_session: false,
            supports_model_switch_in_session: false,
            supports_provider_switching_via_handoff: true,
            supports_runtime_mode_switch_in_session: false,
            pending_requests_survive_restart: false

  @type t :: %__MODULE__{
          supports_multiple_provider_threads_per_session: boolean(),
          supports_model_switch_in_session: boolean(),
          supports_provider_switching_via_handoff: boolean(),
          supports_runtime_mode_switch_in_session: boolean(),
          pending_requests_survive_restart: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Threads do
  @moduledoc false
  defstruct can_create_empty_thread: false,
            can_read_thread_snapshot: false,
            can_rollback_thread: false,
            can_fork_thread: false,
            can_fork_from_turn: false,
            can_fork_while_source_running: false,
            can_fork_from_subagent_thread: false,
            exposes_native_thread_id: true

  @type t :: %__MODULE__{
          can_create_empty_thread: boolean(),
          can_read_thread_snapshot: boolean(),
          can_rollback_thread: boolean(),
          can_fork_thread: boolean(),
          can_fork_from_turn: boolean(),
          can_fork_while_source_running: boolean(),
          can_fork_from_subagent_thread: boolean(),
          exposes_native_thread_id: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Turns do
  @moduledoc false
  @type terminal_status_quality :: :strong | :weak | :none

  defstruct supports_native_goals: false,
            exposes_native_turn_id: true,
            emits_turn_started: true,
            emits_turn_completed: true,
            supports_interrupt: true,
            supports_native_resume: false,
            supports_active_steering: false,
            active_steering_interrupts_tools: false,
            active_steering_accepts_attachments: false,
            active_steering_during_compaction: false,
            supports_steering_by_interrupt_restart: true,
            supports_queued_messages: true,
            terminal_status_quality: :strong

  @type t :: %__MODULE__{
          supports_native_goals: boolean(),
          exposes_native_turn_id: boolean(),
          emits_turn_started: boolean(),
          emits_turn_completed: boolean(),
          supports_interrupt: boolean(),
          supports_native_resume: boolean(),
          supports_active_steering: boolean(),
          active_steering_interrupts_tools: boolean(),
          active_steering_accepts_attachments: boolean(),
          active_steering_during_compaction: boolean(),
          supports_steering_by_interrupt_restart: boolean(),
          supports_queued_messages: boolean(),
          terminal_status_quality: terminal_status_quality()
        }
end

defmodule T3Code.Contracts.Capabilities.Streaming do
  @moduledoc false
  defstruct streams_assistant_text: true,
            streams_reasoning: false,
            streams_tool_output: false,
            streams_plan_text: false,
            emits_message_completed: true

  @type t :: %__MODULE__{
          streams_assistant_text: boolean(),
          streams_reasoning: boolean(),
          streams_tool_output: boolean(),
          streams_plan_text: boolean(),
          emits_message_completed: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Tools do
  @moduledoc false
  defstruct exposes_tool_item_ids: true,
            emits_tool_started: true,
            emits_tool_completed: true,
            emits_tool_output: true,
            supports_mcp_tools: false,
            supports_dynamic_tool_callbacks: false,
            supports_background_wait: false

  @type t :: %__MODULE__{
          exposes_tool_item_ids: boolean(),
          emits_tool_started: boolean(),
          emits_tool_completed: boolean(),
          emits_tool_output: boolean(),
          supports_mcp_tools: boolean(),
          supports_dynamic_tool_callbacks: boolean(),
          supports_background_wait: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Approvals do
  @moduledoc false
  defstruct supports_command_approval: false,
            supports_file_read_approval: false,
            supports_file_change_approval: false,
            supports_apply_patch_approval: false,
            approvals_have_native_request_ids: true,
            approval_callbacks_are_live_only: true,
            approvals_can_originate_from_subagents: false

  @type t :: %__MODULE__{
          supports_command_approval: boolean(),
          supports_file_read_approval: boolean(),
          supports_file_change_approval: boolean(),
          supports_apply_patch_approval: boolean(),
          approvals_have_native_request_ids: boolean(),
          approval_callbacks_are_live_only: boolean(),
          approvals_can_originate_from_subagents: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Planning do
  @moduledoc false
  defstruct emits_plan_updated: false,
            emits_todo_list: false,
            emits_proposed_plan: false,
            supports_structured_questions: false,
            plan_deltas_have_item_ids: false

  @type t :: %__MODULE__{
          emits_plan_updated: boolean(),
          emits_todo_list: boolean(),
          emits_proposed_plan: boolean(),
          supports_structured_questions: boolean(),
          plan_deltas_have_item_ids: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Subagents do
  @moduledoc false
  defstruct supports_subagents: false,
            exposes_subagent_thread_ids: false,
            emits_subagent_lifecycle: false,
            can_wait_for_subagents: false,
            can_close_subagents: false,
            can_fork_subagent_thread: false

  @type t :: %__MODULE__{
          supports_subagents: boolean(),
          exposes_subagent_thread_ids: boolean(),
          emits_subagent_lifecycle: boolean(),
          can_wait_for_subagents: boolean(),
          can_close_subagents: boolean(),
          can_fork_subagent_thread: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Context do
  @moduledoc false
  defstruct accepts_system_context: false,
            accepts_developer_context: false,
            accepts_synthetic_user_context: true,
            can_generate_summaries: false,
            can_consume_handoff_summaries: true,
            supports_delta_handoff: false,
            supports_full_thread_handoff: true,
            max_recommended_handoff_chars: nil

  @type t :: %__MODULE__{
          accepts_system_context: boolean(),
          accepts_developer_context: boolean(),
          accepts_synthetic_user_context: boolean(),
          can_generate_summaries: boolean(),
          can_consume_handoff_summaries: boolean(),
          supports_delta_handoff: boolean(),
          supports_full_thread_handoff: boolean(),
          max_recommended_handoff_chars: pos_integer() | nil
        }
end

defmodule T3Code.Contracts.Capabilities.Checkpointing do
  @moduledoc false
  defstruct app_can_checkpoint_filesystem: true,
            supports_nested_checkpoint_scopes: false,
            provider_can_rollback_conversation: false,
            provider_rollback_returns_snapshot: false,
            provider_can_read_conversation_snapshot: false

  @type t :: %__MODULE__{
          app_can_checkpoint_filesystem: boolean(),
          supports_nested_checkpoint_scopes: boolean(),
          provider_can_rollback_conversation: boolean(),
          provider_rollback_returns_snapshot: boolean(),
          provider_can_read_conversation_snapshot: boolean()
        }
end

defmodule T3Code.Contracts.Capabilities.Identity do
  @moduledoc false
  @type strength :: :stable | :ephemeral | :synthetic

  defstruct native_thread_ids: :stable,
            native_turn_ids: :stable,
            native_item_ids: :stable,
            native_request_ids: :ephemeral

  @type t :: %__MODULE__{
          native_thread_ids: strength(),
          native_turn_ids: strength(),
          native_item_ids: strength(),
          native_request_ids: strength()
        }
end

defmodule T3Code.Contracts.Capabilities.RuntimePolicy do
  @moduledoc false
  @type enforcement :: :native | :client_boundary

  # Replay defaults old events to the weaker client-boundary guarantee.
  defstruct enforcement: :client_boundary

  @type t :: %__MODULE__{
          enforcement: enforcement()
        }
end

defmodule T3Code.Contracts.Capabilities do
  @moduledoc """
  Exact 12-group provider capability model mirroring
  `OrchestrationV2ProviderCapabilities` in T3 Code v0.1.17.

  Orchestration and clients inspect declared capabilities and never branch on
  provider driver names. Defaults are intentionally conservative so an adapter
  never over-promises capabilities it cannot enforce natively.
  """

  alias T3Code.Contracts.Capabilities.Sessions
  alias T3Code.Contracts.Capabilities.Threads
  alias T3Code.Contracts.Capabilities.Turns
  alias T3Code.Contracts.Capabilities.Streaming
  alias T3Code.Contracts.Capabilities.Tools
  alias T3Code.Contracts.Capabilities.Approvals
  alias T3Code.Contracts.Capabilities.Planning
  alias T3Code.Contracts.Capabilities.Subagents
  alias T3Code.Contracts.Capabilities.Context
  alias T3Code.Contracts.Capabilities.Checkpointing
  alias T3Code.Contracts.Capabilities.Identity
  alias T3Code.Contracts.Capabilities.RuntimePolicy

  defstruct sessions: %Sessions{},
            threads: %Threads{},
            turns: %Turns{},
            streaming: %Streaming{},
            tools: %Tools{},
            approvals: %Approvals{},
            planning: %Planning{},
            subagents: %Subagents{},
            context: %Context{},
            checkpointing: %Checkpointing{},
            identity: %Identity{},
            runtime_policy: %RuntimePolicy{}

  @type t :: %__MODULE__{
          sessions: Sessions.t(),
          threads: Threads.t(),
          turns: Turns.t(),
          streaming: Streaming.t(),
          tools: Tools.t(),
          approvals: Approvals.t(),
          planning: Planning.t(),
          subagents: Subagents.t(),
          context: Context.t(),
          checkpointing: Checkpointing.t(),
          identity: Identity.t(),
          runtime_policy: RuntimePolicy.t()
        }

  @spec new(keyword() | map()) :: t()
  def new(attrs \\ []) do
    map = Map.new(attrs)

    %__MODULE__{
      sessions: build_group(Sessions, Map.get(map, :sessions)),
      threads: build_group(Threads, Map.get(map, :threads)),
      turns: build_group(Turns, Map.get(map, :turns)),
      streaming: build_group(Streaming, Map.get(map, :streaming)),
      tools: build_group(Tools, Map.get(map, :tools)),
      approvals: build_group(Approvals, Map.get(map, :approvals)),
      planning: build_group(Planning, Map.get(map, :planning)),
      subagents: build_group(Subagents, Map.get(map, :subagents)),
      context: build_group(Context, Map.get(map, :context)),
      checkpointing: build_group(Checkpointing, Map.get(map, :checkpointing)),
      identity: build_group(Identity, Map.get(map, :identity)),
      runtime_policy: build_group(RuntimePolicy, Map.get(map, :runtime_policy))
    }
  end

  @doc """
  Returns true if the provider supports plan mode meaningfully (i.e., produces proposed-plan cards).
  Mirrors `03_providers.md`: "Hide plan mode unless it produces proposed-plan cards."
  """
  @spec supports_plan_mode?(t()) :: boolean()
  def supports_plan_mode?(%__MODULE__{planning: %Planning{emits_proposed_plan: emits}}) do
    emits == true
  end

  defp build_group(mod, nil), do: struct(mod)
  defp build_group(mod, %mod{} = value), do: value
  defp build_group(mod, attrs) when is_map(attrs) or is_list(attrs), do: struct(mod, attrs)
end
