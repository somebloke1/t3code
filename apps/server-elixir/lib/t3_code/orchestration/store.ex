defmodule T3Code.Orchestration.Store do
  @moduledoc """
  Transactional OTP store owning T3 Code Orchestration V2's four co-committed
  tables in one atomic serialization boundary:

  1. Event log (`StoredEvent` with monotonic sequence + bounded replay window)
  2. Thread projections (`ThreadProjection` read models)
  3. Command receipts (`CommandReceipt` keyed by `command_id` for idempotency)
  4. Effect outbox (`OutboxEffect` with 4-lane scheduling, leases, retry, cancel, prune)

  Delegates persistence to a `T3Code.Orchestration.StoreBackend` implementation
  (defaulting to `T3Code.Orchestration.StoreBackend.Memory`).
  """

  use GenServer

  alias T3Code.Contracts.Domain.{
    CommandReceipt,
    OutboxEffect,
    StoredEvent,
    ThreadProjection
  }

  alias T3Code.Orchestration.StoreBackend

  defstruct [:backend_mod, :backend_state]

  @type t :: %__MODULE__{
          backend_mod: module(),
          backend_state: StoreBackend.state()
        }

  # --- Client API ---

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @doc """
  Atomically commits events, projection updates, optional command receipt, and
  optional outbox effects.

  If `command_id` already has a stored receipt, returns `{:duplicate, receipt}`
  without applying events or enqueueing effects (exact idempotency guarantee).
  """
  @spec commit(GenServer.server(), map()) ::
          {:ok,
           %{
             stored_events: [StoredEvent.t()],
             effects: [OutboxEffect.t()],
             projection: ThreadProjection.t() | nil,
             receipt: CommandReceipt.t() | nil
           }}
          | {:duplicate, CommandReceipt.t()}
          | {:error, term()}
  def commit(store, input) when is_map(input) do
    GenServer.call(store, {:commit, input})
  end

  @spec get_projection(GenServer.server(), String.t()) :: ThreadProjection.t() | nil
  def get_projection(store, thread_id) do
    GenServer.call(store, {:get_projection, thread_id})
  end

  @spec list_projections(GenServer.server()) :: [ThreadProjection.t()]
  def list_projections(store) do
    GenServer.call(store, :list_projections)
  end

  @spec get_receipt(GenServer.server(), String.t()) :: CommandReceipt.t() | nil
  def get_receipt(store, command_id) do
    GenServer.call(store, {:get_receipt, command_id})
  end

  @spec list_events(GenServer.server(), keyword()) :: [StoredEvent.t()]
  def list_events(store, opts \\ []) do
    GenServer.call(store, {:list_events, opts})
  end

  @spec claim_next_effect(GenServer.server(), String.t(), keyword()) :: OutboxEffect.t() | nil
  def claim_next_effect(store, worker_id, opts \\ []) do
    GenServer.call(store, {:claim_next_effect, worker_id, opts})
  end

  @spec succeed_effect(GenServer.server(), String.t(), String.t()) :: boolean()
  def succeed_effect(store, effect_id, worker_id) do
    GenServer.call(store, {:succeed_effect, effect_id, worker_id})
  end

  @spec retry_effect(GenServer.server(), String.t(), String.t(), String.t(), non_neg_integer()) ::
          boolean()
  def retry_effect(store, effect_id, worker_id, error, delay_ms) do
    GenServer.call(store, {:retry_effect, effect_id, worker_id, error, delay_ms})
  end

  @spec fail_effect(GenServer.server(), String.t(), String.t(), String.t()) :: boolean()
  def fail_effect(store, effect_id, worker_id, error) do
    GenServer.call(store, {:fail_effect, effect_id, worker_id, error})
  end

  @spec get_effect(GenServer.server(), String.t()) :: OutboxEffect.t() | nil
  def get_effect(store, effect_id) do
    GenServer.call(store, {:get_effect, effect_id})
  end

  @spec list_effects(GenServer.server(), keyword()) :: [OutboxEffect.t()]
  def list_effects(store, opts \\ []) do
    GenServer.call(store, {:list_effects, opts})
  end

  @spec cancel_unsettled_effects(GenServer.server(), String.t(), keyword()) :: [String.t()]
  def cancel_unsettled_effects(store, thread_id, opts \\ []) do
    GenServer.call(store, {:cancel_unsettled_effects, thread_id, opts})
  end

  @spec prune_settled_effects(GenServer.server()) :: non_neg_integer()
  def prune_settled_effects(store) do
    GenServer.call(store, :prune_settled_effects)
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    {backend_mod, opts} = Keyword.pop(opts, :backend, StoreBackend.Memory)
    {backend_opts, remaining_opts} = Keyword.pop(opts, :backend_opts, [])
    effective_opts = Keyword.merge(remaining_opts, backend_opts)

    case backend_mod.init(effective_opts) do
      {:ok, backend_state} ->
        {:ok, %__MODULE__{backend_mod: backend_mod, backend_state: backend_state}}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def terminate(_reason, %__MODULE__{backend_mod: mod, backend_state: bstate}) do
    if Code.ensure_loaded?(mod) and function_exported?(mod, :close, 1) do
      mod.close(bstate)
    end

    :ok
  end

  @impl true
  def handle_call({:commit, input}, _from, state) do
    {reply, next_bstate} = state.backend_mod.commit(state.backend_state, input)
    {:reply, reply, %{state | backend_state: next_bstate}}
  end

  def handle_call({:get_projection, thread_id}, _from, state) do
    {:reply, state.backend_mod.get_projection(state.backend_state, thread_id), state}
  end

  def handle_call(:list_projections, _from, state) do
    {:reply, state.backend_mod.list_projections(state.backend_state), state}
  end

  def handle_call({:get_receipt, command_id}, _from, state) do
    {:reply, state.backend_mod.get_receipt(state.backend_state, command_id), state}
  end

  def handle_call({:list_events, opts}, _from, state) do
    {:reply, state.backend_mod.list_events(state.backend_state, opts), state}
  end

  def handle_call({:claim_next_effect, worker_id, opts}, _from, state) do
    {effect, next_bstate} =
      state.backend_mod.claim_next_effect(state.backend_state, worker_id, opts)

    {:reply, effect, %{state | backend_state: next_bstate}}
  end

  def handle_call({:succeed_effect, effect_id, worker_id}, _from, state) do
    {ok?, next_bstate} =
      state.backend_mod.succeed_effect(state.backend_state, effect_id, worker_id)

    {:reply, ok?, %{state | backend_state: next_bstate}}
  end

  def handle_call({:retry_effect, effect_id, worker_id, error, delay_ms}, _from, state) do
    {ok?, next_bstate} =
      state.backend_mod.retry_effect(state.backend_state, effect_id, worker_id, error, delay_ms)

    {:reply, ok?, %{state | backend_state: next_bstate}}
  end

  def handle_call({:fail_effect, effect_id, worker_id, error}, _from, state) do
    {ok?, next_bstate} =
      state.backend_mod.fail_effect(state.backend_state, effect_id, worker_id, error)

    {:reply, ok?, %{state | backend_state: next_bstate}}
  end

  def handle_call({:get_effect, effect_id}, _from, state) do
    {:reply, state.backend_mod.get_effect(state.backend_state, effect_id), state}
  end

  def handle_call({:list_effects, opts}, _from, state) do
    {:reply, state.backend_mod.list_effects(state.backend_state, opts), state}
  end

  def handle_call({:cancel_unsettled_effects, thread_id, opts}, _from, state) do
    {ids, next_bstate} =
      state.backend_mod.cancel_unsettled_effects(state.backend_state, thread_id, opts)

    {:reply, ids, %{state | backend_state: next_bstate}}
  end

  def handle_call(:prune_settled_effects, _from, state) do
    {count, next_bstate} = state.backend_mod.prune_settled_effects(state.backend_state)
    {:reply, count, %{state | backend_state: next_bstate}}
  end
end
