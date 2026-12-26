defmodule T3Code do
  @moduledoc """
  Elixir/OTP port of the **T3 Code** (`pingdotgg/t3code`, pinned at release `v0.1.17`)
  cross-provider agentic loop harness.

  ## Architecture

  - `T3Code.Contracts.*` — Exact Orchestration V2 domain structs, 12-group provider
    `Capabilities`, `RuntimePolicy` with mode ceiling enforcement and redacted
    workspace env vars, and `Failure` classification.
  - `T3Code.Orchestration.*` — Pure command decider (`Orchestrator`), deterministic
    `Projector`, atomic `Store` & post-commit `EventSink`, 4-lane `EffectOutbox` &
    `EffectWorker`, `ProviderEventIngestor` (with full terminal settlement), and
    isolated OTP supervision tree (`Runtime`).
  - `T3Code.Provider.*` — Cross-provider `Adapter` behaviour, `SelectionTransition`,
    instance-scoped `AdapterRegistry`, and supervised `SessionManager`.
  - `T3Code.ProviderTesting.*` — Deterministic `ScriptedAdapter` and reusable
    `AdapterContract` conformance suite for verifying any provider adapter through
    the real orchestrator and projections.
  """

  alias T3Code.Orchestration.Runtime

  @spec start_runtime(keyword()) :: {:ok, Runtime.t()} | {:error, term()}
  defdelegate start_runtime(opts \\ []), to: Runtime, as: :start_link

  @spec stop_runtime(Runtime.t()) :: :ok
  defdelegate stop_runtime(runtime), to: Runtime, as: :stop

  @spec dispatch(Runtime.t(), map()) :: {:ok, map()} | {:error, term()}
  defdelegate dispatch(runtime, command), to: Runtime

  @spec get_projection(Runtime.t(), String.t()) ::
          T3Code.Contracts.Domain.ThreadProjection.t() | nil
  defdelegate get_projection(runtime, thread_id), to: Runtime

  @spec subscribe(Runtime.t(), :all | String.t()) :: {:ok, pid()} | {:error, term()}
  defdelegate subscribe(runtime, topic \\ :all), to: Runtime
end
