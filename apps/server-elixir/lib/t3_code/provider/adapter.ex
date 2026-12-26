defmodule T3Code.Provider.Adapter do
  @moduledoc """
  Cross-provider adapter behaviour mirroring `ProviderAdapter` and
  `ProviderAdapterSessionRuntime` in `packages/provider-core/src/server/ProviderAdapter.ts`
  (T3 Code v0.1.17).

  All provider-specific protocol details, auth, process management, and quirks
  live behind this behaviour. Orchestration inspects `get_capabilities/1` and
  never branches on driver names.

  When `open_session/2` succeeds, it returns `{:ok, session_pid, provider_session}`
  where `session_pid` is a process (typically supervised under `SessionManager`'s
  `DynamicSupervisor`) that delivers `{:provider_event, provider_session_id, event}`
  messages to the `event_sink_pid` passed in `open_session/2` input.
  """

  alias T3Code.Contracts.Capabilities
  alias T3Code.Contracts.Domain.{ProviderSession, ProviderThread}
  alias T3Code.Provider.SelectionTransition

  @type adapter_config :: map()
  @type session_ref :: pid()

  @type open_session_input :: %{
          provider_session_id: String.t(),
          instance_id: String.t(),
          event_sink_pid: pid(),
          runtime_policy: T3Code.Contracts.RuntimePolicy.t(),
          cwd: String.t() | nil,
          supervisor: DynamicSupervisor.supervisor() | nil
        }

  @type ensure_thread_input :: %{
          app_thread_id: String.t(),
          provider_thread_id: String.t(),
          provider_session_id: String.t(),
          model_selection: T3Code.Contracts.RuntimePolicy.ModelSelection.t(),
          runtime_policy: T3Code.Contracts.RuntimePolicy.t(),
          handoff_context: map() | nil
        }

  @type start_turn_input :: %{
          # Adapters that execute local tools can recheck the committed turn before invoking one.
          optional(:turn_active?) => (-> boolean()),
          thread_id: String.t(),
          run_id: String.t(),
          run_ordinal: pos_integer(),
          attempt_id: String.t(),
          root_node_id: String.t(),
          provider_thread: ProviderThread.t(),
          provider_turn_id: String.t(),
          message: map(),
          model_selection: T3Code.Contracts.RuntimePolicy.ModelSelection.t(),
          runtime_policy: T3Code.Contracts.RuntimePolicy.t(),
          handoff_context: map() | nil
        }

  @type history_message :: %{
          optional(:message_id) => String.t(),
          role: :user | :assistant,
          text: String.t()
        }

  @type resume_thread_input :: %{
          optional(:conversation_history) => [
            %{
              run_ordinal: pos_integer(),
              messages: [history_message()]
            }
          ],
          provider_thread: ProviderThread.t(),
          thread_id: String.t(),
          model_selection: T3Code.Contracts.RuntimePolicy.ModelSelection.t(),
          runtime_policy: T3Code.Contracts.RuntimePolicy.t()
        }

  @type steer_turn_input :: %{
          thread_id: String.t(),
          run_id: String.t(),
          provider_thread: ProviderThread.t(),
          provider_turn_id: String.t(),
          message: map(),
          model_selection: T3Code.Contracts.RuntimePolicy.ModelSelection.t() | nil
        }

  @type interrupt_turn_input :: %{
          thread_id: String.t(),
          provider_thread: ProviderThread.t(),
          provider_turn_id: String.t(),
          subagent: map() | nil
        }

  @type runtime_request_response_input :: %{
          thread_id: String.t(),
          request_id: String.t(),
          native_request_ref: map() | nil,
          decision: atom() | nil,
          feedback: String.t() | nil,
          answers: map() | nil
        }

  @type rollback_thread_input :: %{
          thread_id: String.t(),
          provider_thread: ProviderThread.t(),
          target_turn_ordinal: non_neg_integer(),
          checkpoint_id: String.t()
        }

  @type fork_thread_input :: %{
          required(:source_provider_thread) => ProviderThread.t(),
          required(:target_app_thread_id) => String.t(),
          required(:target_provider_thread_id) => String.t(),
          required(:from_provider_turn_id) => String.t() | nil,
          optional(:from_run_ordinal) => non_neg_integer() | nil,
          optional(:conversation_history) => [map()]
        }

  # --- Adapter-level callbacks ---

  @callback driver(adapter_config()) :: atom() | String.t()
  @callback instance_id(adapter_config()) :: String.t()
  @callback get_capabilities(adapter_config()) :: {:ok, Capabilities.t()} | {:error, term()}
  @callback plan_selection_transition(adapter_config(), SelectionTransition.input()) ::
              {:ok, SelectionTransition.plan()} | {:error, term()}
  @callback open_session(adapter_config(), open_session_input()) ::
              {:ok, session_ref(), ProviderSession.t()} | {:error, term()}

  # --- Session-level callbacks ---

  @callback ensure_thread(session_ref(), ensure_thread_input()) ::
              {:ok, ProviderThread.t()} | {:error, term()}
  # Returns :native_thread_unavailable when the adapter knows it cannot reload the old thread.
  @callback resume_thread(session_ref(), resume_thread_input()) ::
              {:ok, ProviderThread.t()} | {:error, term()}
  @callback start_turn(session_ref(), start_turn_input()) :: :ok | {:error, term()}
  @callback steer_turn(session_ref(), steer_turn_input()) :: :ok | {:error, term()}
  @callback interrupt_turn(session_ref(), interrupt_turn_input()) :: :ok | {:error, term()}
  @callback respond_to_runtime_request(session_ref(), runtime_request_response_input()) ::
              :ok | {:error, term()}
  @callback rollback_thread(session_ref(), rollback_thread_input()) ::
              {:ok, map()} | {:error, term()}
  @callback fork_thread(session_ref(), fork_thread_input()) ::
              {:ok, ProviderThread.t()} | {:error, term()}
  # Releases an app thread's resources and emits terminal events for its stopped turns before returning.
  @callback detach_thread(session_ref(), String.t()) :: :ok | {:error, term()}
  @callback close_session(session_ref()) :: :ok

  @optional_callbacks [
    steer_turn: 2,
    rollback_thread: 2,
    fork_thread: 2,
    detach_thread: 2
  ]
end
