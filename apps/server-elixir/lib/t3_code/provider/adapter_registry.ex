defmodule T3Code.Provider.AdapterRegistry do
  @moduledoc """
  Instance-scoped provider adapter registry mirroring
  `apps/server/src/orchestration-v2/ProviderAdapterRegistry.ts` in T3 Code v0.1.17.

  Crucial T3 Code invariant (`03_providers.md`):
  - Route strictly by `provider_instance_id`, NEVER by driver kind.
  - Multiple instances of the same driver (e.g., two accounts) maintain separate
    `continuation_key`, settings, credentials, and session lifetimes.
  """

  use GenServer

  alias T3Code.Contracts.Capabilities

  defmodule Entry do
    @moduledoc false
    @enforce_keys [:instance_id, :driver, :module, :config]
    defstruct [
      :instance_id,
      :driver,
      :module,
      :config,
      continuation_key: nil,
      enabled: true
    ]

    @type t :: %__MODULE__{
            instance_id: String.t(),
            driver: atom() | String.t(),
            module: module(),
            config: map(),
            continuation_key: String.t() | nil,
            enabled: boolean()
          }
  end

  defstruct entries: %{}

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @spec register(GenServer.server(), module(), map(), keyword()) :: :ok | {:error, term()}
  def register(registry, module, config, opts \\ []) do
    GenServer.call(registry, {:register, module, config, opts})
  end

  @spec unregister(GenServer.server(), String.t()) :: :ok
  def unregister(registry, instance_id) do
    GenServer.call(registry, {:unregister, instance_id})
  end

  @spec set_enabled(GenServer.server(), String.t(), boolean()) :: :ok | {:error, :not_found}
  def set_enabled(registry, instance_id, enabled) when is_boolean(enabled) do
    GenServer.call(registry, {:set_enabled, instance_id, enabled})
  end

  @spec get(GenServer.server(), String.t()) ::
          {:ok, Entry.t()} | {:error, {:unknown_provider_instance, String.t()}}
  def get(registry, instance_id) do
    GenServer.call(registry, {:get, instance_id})
  end

  @spec list(GenServer.server()) :: [String.t()]
  def list(registry) do
    GenServer.call(registry, :list)
  end

  @spec get_metadata(GenServer.server(), String.t()) ::
          {:ok,
           %{
             instance_id: String.t(),
             driver: atom() | String.t(),
             continuation_key: String.t(),
             enabled: boolean(),
             capabilities: Capabilities.t()
           }}
          | {:error, term()}
  def get_metadata(registry, instance_id) do
    with {:ok, %Entry{} = entry} <- get(registry, instance_id),
         {:ok, %Capabilities{} = caps} <- entry.module.get_capabilities(entry.config) do
      {:ok,
       %{
         instance_id: entry.instance_id,
         driver: entry.driver,
         continuation_key: entry.continuation_key || "#{entry.driver}:#{entry.instance_id}",
         enabled: entry.enabled,
         capabilities: caps
       }}
    end
  end

  # --- Callbacks ---

  @impl true
  def init(opts) do
    initial_adapters = Keyword.get(opts, :adapters, [])

    entries =
      Enum.reduce(initial_adapters, %{}, fn adapter_spec, acc ->
        {mod, cfg, extra_opts} =
          case adapter_spec do
            {m, c, o} -> {m, c, o}
            {m, c} -> {m, c, []}
          end

        entry = build_entry(mod, cfg, extra_opts)
        Map.put(acc, entry.instance_id, entry)
      end)

    {:ok, %__MODULE__{entries: entries}}
  end

  @impl true
  def handle_call({:register, mod, cfg, opts}, _from, state) do
    entry = build_entry(mod, cfg, opts)
    {:reply, :ok, %{state | entries: Map.put(state.entries, entry.instance_id, entry)}}
  end

  def handle_call({:unregister, instance_id}, _from, state) do
    {:reply, :ok, %{state | entries: Map.delete(state.entries, instance_id)}}
  end

  def handle_call({:set_enabled, instance_id, enabled}, _from, state) do
    case Map.get(state.entries, instance_id) do
      nil ->
        {:reply, {:error, :not_found}, state}

      entry ->
        updated = %{entry | enabled: enabled}
        {:reply, :ok, %{state | entries: Map.put(state.entries, instance_id, updated)}}
    end
  end

  def handle_call({:get, instance_id}, _from, state) do
    case Map.get(state.entries, instance_id) do
      nil -> {:reply, {:error, {:unknown_provider_instance, instance_id}}, state}
      entry -> {:reply, {:ok, entry}, state}
    end
  end

  def handle_call(:list, _from, state) do
    {:reply, Map.keys(state.entries) |> Enum.sort(), state}
  end

  defp build_entry(mod, cfg, opts) do
    instance_id = mod.instance_id(cfg)
    driver = mod.driver(cfg)

    %Entry{
      instance_id: instance_id,
      driver: driver,
      module: mod,
      config: cfg,
      continuation_key: Keyword.get(opts, :continuation_key, "#{driver}:#{instance_id}"),
      enabled: Keyword.get(opts, :enabled, true)
    }
  end
end
