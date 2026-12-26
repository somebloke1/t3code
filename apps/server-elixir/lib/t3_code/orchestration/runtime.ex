defmodule T3Code.Orchestration.Runtime do
  @moduledoc """
  Self-contained OTP supervision tree assembling a complete T3 Code Orchestration V2
  runtime instance (mirroring `apps/server/src/orchestration-v2/runtimeLayer.ts`).

  Supervised children (started in strict dependency order with `:rest_for_one`):
  1. `PubSub` (`Registry`, `keys: :duplicate`) for post-commit event fan-out
  2. `Store` (atomic EventStore + ProjectionStore + CommandReceiptStore + EffectOutbox)
  3. `AdapterRegistry` (instance-scoped provider adapter lookup)
  4. `SessionSupervisor` (`DynamicSupervisor` supervising live provider session processes)
  5. `SessionManager` (session lifecycle, reuse, isolation, crash settlement)
  6. `Orchestrator` (pure decider + serialized command dispatch)
  7. Four independent `EffectWorker` lanes (`:control`, `:turns`, `:titles`, `:housekeeping`)

  Because every runtime instance uses unique Registry-based names keyed by a
  `runtime_id`, multiple isolated runtimes can run concurrently in the same VM
  (ideal for multi-environment tests and `ExUnit` `async: true`).
  """

  use Supervisor

  alias T3Code.Contracts.Ids

  alias T3Code.Orchestration.{
    CohortManager,
    CompactionScheduler,
    EffectExecutor,
    EffectOutbox,
    EffectWorker,
    EventSink,
    Orchestrator,
    ProviderEventIngestor,
    ProviderRuntimeRecoveryService,
    Store,
    StoreBackend
  }

  alias T3Code.Provider.{AdapterRegistry, SessionManager}

  defstruct [
    :id,
    :supervisor,
    :pubsub,
    :store,
    :adapter_registry,
    :session_supervisor,
    :session_manager,
    :orchestrator,
    :cohort_manager,
    :compaction_scheduler,
    :event_sink,
    :workers
  ]

  @type t :: %__MODULE__{
          id: String.t(),
          supervisor: pid(),
          pubsub: atom(),
          store: GenServer.server(),
          adapter_registry: GenServer.server(),
          session_supervisor: DynamicSupervisor.supervisor(),
          session_manager: GenServer.server(),
          orchestrator: GenServer.server(),
          cohort_manager: GenServer.server(),
          compaction_scheduler: GenServer.server(),
          event_sink: EventSink.t(),
          workers: %{required(T3Code.Contracts.Domain.OutboxEffect.lane()) => GenServer.server()}
        }

  @doc """
  Starts an isolated `T3Code.Orchestration.Runtime` supervision tree and returns
  `{:ok, %T3Code.Orchestration.Runtime{}}`.

  Options:
  - `:id` - runtime identifier (defaults to a random ID)
  - `:adapters` - initial list of `{module, config}` or `{module, config, opts}` tuples
  - `:max_runtime_mode` - optional administrator runtime mode ceiling
  - `:auto_run_workers` - whether lane workers automatically poll/wake (default: `true`)
  - `:capture_checkpoints` - whether completed turns enqueue `checkpoint.capture` (default: `true`)
  - `:checkpoint_handler` - optional `fn proj, run, scope_id -> {:ok, meta} | {:error, reason}`
  - `:max_effect_attempts` - max retries per outbox effect (default: `5`)
  - `:retry_base_ms` - base retry backoff in ms (default: `25`)
  - `:replay_window` - bounded event log size (default: `10_000`)
  - `:store_backend` - `StoreBackend` module (default: `T3Code.Orchestration.StoreBackend.Memory`)
  - `:store_backend_opts` - keyword options passed to `store_backend.init/1` (default: `[]`)
  """
  @spec start_link(keyword()) :: {:ok, t()} | {:error, term()}
  def start_link(opts \\ []) do
    id = Keyword.get(opts, :id) || Ids.new("rt")
    pubsub = String.to_atom("t3_code_pubsub_#{id}")

    names = %{
      store: via(id, :store),
      adapter_registry: via(id, :adapter_registry),
      session_supervisor: via(id, :session_supervisor),
      session_manager: via(id, :session_manager),
      orchestrator: via(id, :orchestrator),
      cohort_manager: via(id, :cohort_manager),
      compaction_scheduler: via(id, :compaction_scheduler),
      workers: Map.new(EffectOutbox.lanes(), fn lane -> {lane, via(id, {:worker, lane})} end)
    }

    effect_notifier = fn lanes ->
      Enum.each(lanes, fn lane ->
        worker = Map.fetch!(names.workers, lane)

        if GenServer.whereis(worker) do
          EffectWorker.wake(worker)
        end
      end)
    end

    event_sink =
      EventSink.new(
        store: names.store,
        pubsub: pubsub,
        effect_notifier: effect_notifier
      )

    init_arg = %{
      id: id,
      pubsub: pubsub,
      names: names,
      event_sink: event_sink,
      opts: opts
    }

    case Supervisor.start_link(__MODULE__, init_arg) do
      {:ok, sup_pid} ->
        runtime = %__MODULE__{
          id: id,
          supervisor: sup_pid,
          pubsub: pubsub,
          store: names.store,
          adapter_registry: names.adapter_registry,
          session_supervisor: names.session_supervisor,
          session_manager: names.session_manager,
          orchestrator: names.orchestrator,
          cohort_manager: names.cohort_manager,
          compaction_scheduler: names.compaction_scheduler,
          event_sink: event_sink,
          workers: names.workers
        }

        {:ok, runtime}

      {:error, _} = err ->
        err
    end
  end

  @spec stop(t()) :: :ok
  def stop(%__MODULE__{supervisor: pid}) do
    if Process.alive?(pid) do
      try do
        Supervisor.stop(pid, :normal)
      catch
        :exit, _ -> :ok
      end
    end

    :ok
  end

  # --- High-level Facade API ---

  @spec dispatch(t(), map()) :: {:ok, map()} | {:error, term()}
  def dispatch(%__MODULE__{orchestrator: orch}, command) do
    Orchestrator.dispatch(orch, command)
  end

  @spec get_projection(t(), String.t()) :: T3Code.Contracts.Domain.ThreadProjection.t() | nil
  def get_projection(%__MODULE__{store: store}, thread_id) do
    Store.get_projection(store, thread_id)
  end

  @spec list_events(t(), keyword()) :: [T3Code.Contracts.Domain.StoredEvent.t()]
  def list_events(%__MODULE__{store: store}, opts \\ []) do
    Store.list_events(store, opts)
  end

  @spec list_effects(t(), keyword()) :: [T3Code.Contracts.Domain.OutboxEffect.t()]
  def list_effects(%__MODULE__{store: store}, opts \\ []) do
    Store.list_effects(store, opts)
  end

  @spec subscribe(t(), :all | String.t()) :: {:ok, pid()} | {:error, term()}
  def subscribe(%__MODULE__{event_sink: sink}, topic \\ :all) do
    EventSink.subscribe(sink, topic)
  end

  @spec register_adapter(t(), module(), map(), keyword()) :: :ok | {:error, term()}
  def register_adapter(%__MODULE__{adapter_registry: reg}, mod, cfg, opts \\ []) do
    AdapterRegistry.register(reg, mod, cfg, opts)
  end

  @spec dispatch_cohort(t(), map(), keyword() | map()) :: {:ok, map()} | {:error, term()}
  def dispatch_cohort(%__MODULE__{cohort_manager: cm}, command, ctx \\ %{}) do
    CohortManager.dispatch(cm, command, ctx)
  end

  @spec get_cohort(t(), String.t()) ::
          T3Code.Orchestration.DelegatedTaskCohorts.cohort_state() | nil
  def get_cohort(%__MODULE__{cohort_manager: cm}, cohort_id) do
    CohortManager.get_cohort(cm, cohort_id)
  end

  @spec list_cohorts(t(), keyword()) :: [T3Code.Orchestration.DelegatedTaskCohorts.cohort_state()]
  def list_cohorts(%__MODULE__{cohort_manager: cm}, opts \\ []) do
    CohortManager.list_cohorts(cm, opts)
  end

  @spec run_compaction_sweep(t(), integer() | DateTime.t(), keyword()) :: {:ok, [map()]}
  def run_compaction_sweep(
        %__MODULE__{compaction_scheduler: cs},
        now_ms \\ DateTime.utc_now(),
        opts \\ []
      ) do
    CompactionScheduler.run_sweep(cs, now_ms, opts)
  end

  @spec get_prepared_compaction(t(), String.t()) :: map() | nil
  def get_prepared_compaction(%__MODULE__{compaction_scheduler: cs}, thread_id) do
    CompactionScheduler.get_prepared(cs, thread_id)
  end

  @spec compaction_status(t()) :: map()
  def compaction_status(%__MODULE__{compaction_scheduler: cs}) do
    CompactionScheduler.status(cs)
  end

  @doc """
  Recovers persisted runtime state after restart by retiring stale effect
  leases, marking orphaned active runs/turns/sessions interrupted, and
  enqueueing `:"provider-runtime.continue"` for recoverable queued runs.
  """
  @spec recover(t(), keyword()) :: {:ok, map()} | {:error, term()}
  def recover(%__MODULE__{} = runtime, opts \\ []) do
    ProviderRuntimeRecoveryService.recover(runtime, opts)
  end

  @doc """
  Synchronously drains all claimable effects across all 4 lanes until quiescent.
  Useful for deterministic integration tests.
  """
  @spec drain_effects(t(), pos_integer()) :: non_neg_integer()
  def drain_effects(%__MODULE__{workers: workers}, max_rounds \\ 20) do
    do_drain_rounds(workers, max_rounds, 0)
  end

  defp do_drain_rounds(_workers, 0, total), do: total

  defp do_drain_rounds(workers, rounds_left, total) do
    count =
      EffectOutbox.lanes()
      |> Enum.reduce(0, fn lane, acc ->
        acc + EffectWorker.drain(Map.fetch!(workers, lane), 50)
      end)

    if count == 0 do
      total
    else
      do_drain_rounds(workers, rounds_left - 1, total + count)
    end
  end

  # --- Supervisor Callback ---

  @impl true
  def init(%{pubsub: pubsub, names: names, event_sink: event_sink, opts: opts}) do
    adapters = Keyword.get(opts, :adapters, [])
    max_runtime_mode = Keyword.get(opts, :max_runtime_mode)
    auto_run_workers = Keyword.get(opts, :auto_run_workers, true)
    capture_checkpoints = Keyword.get(opts, :capture_checkpoints, true)
    checkpoint_handler = Keyword.get(opts, :checkpoint_handler)
    max_attempts = Keyword.get(opts, :max_effect_attempts, 5)
    retry_base_ms = Keyword.get(opts, :retry_base_ms, 25)
    poll_ms = Keyword.get(opts, :poll_ms, 50)
    replay_window = Keyword.get(opts, :replay_window, 10_000)
    store_backend = Keyword.get(opts, :store_backend) || StoreBackend.Memory
    store_backend_opts = Keyword.get(opts, :store_backend_opts) || []

    ingest_opts = [
      capture_checkpoints: capture_checkpoints,
      orchestrator: names.orchestrator
    ]

    on_provider_event = fn session_id, event ->
      ProviderEventIngestor.ingest(event_sink, session_id, event, ingest_opts)
    end

    on_session_crashed = fn live_session, reason ->
      ProviderEventIngestor.settle_session_crash(event_sink, live_session, reason, ingest_opts)
    end

    executor =
      EffectExecutor.new(
        store: names.store,
        event_sink: event_sink,
        session_manager: names.session_manager,
        checkpoint_handler: checkpoint_handler,
        max_runtime_mode: max_runtime_mode,
        orchestrator: names.orchestrator
      )

    worker_children =
      Enum.map(EffectOutbox.lanes(), fn lane ->
        {EffectWorker,
         name: Map.fetch!(names.workers, lane),
         lane: lane,
         store: names.store,
         executor: executor,
         auto_run: auto_run_workers,
         max_attempts: max_attempts,
         retry_base_ms: retry_base_ms,
         poll_ms: poll_ms}
      end)

    children =
      [
        {Registry, keys: :duplicate, name: pubsub},
        {Store,
         name: names.store,
         backend: store_backend,
         backend_opts: store_backend_opts,
         replay_window: replay_window},
        {AdapterRegistry, name: names.adapter_registry, adapters: adapters},
        {Orchestrator,
         name: names.orchestrator,
         store: names.store,
         event_sink: event_sink,
         adapter_registry: names.adapter_registry,
         max_runtime_mode: max_runtime_mode},
        {CohortManager, name: names.cohort_manager, pubsub: pubsub, store: names.store},
        {CompactionScheduler,
         name: names.compaction_scheduler,
         pubsub: pubsub,
         store: names.store,
         sweep_interval_ms: Keyword.get(opts, :compaction_sweep_interval_ms, 60_000),
         compaction_opts: Keyword.get(opts, :compaction_opts, [])},
        {DynamicSupervisor, name: names.session_supervisor, strategy: :one_for_one},
        {SessionManager,
         name: names.session_manager,
         registry: names.adapter_registry,
         session_supervisor: names.session_supervisor,
         on_provider_event: on_provider_event,
         on_session_crashed: on_session_crashed}
      ] ++ worker_children

    Supervisor.init(children, strategy: :rest_for_one)
  end

  defp via(runtime_id, role), do: {:via, Registry, {T3Code.RuntimeRegistry, {runtime_id, role}}}
end
