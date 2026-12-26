defmodule T3CodeServer do
  @moduledoc """
  Runnable Elixir/OTP server host assembling:
  1. `T3Code.Orchestration.Runtime` backed by WAL `T3Code.SqliteStoreBackend`
  2. Automatic synchronous `T3Code.Orchestration.Runtime.recover/2` on boot
     (before the HTTP/WebSocket listener binds)
  3. `T3CodeWeb.ProjectRegistry` and `T3CodeWeb.Server` (serving both Option W1
     JSON-RPC 2.0 and upstream T3 Code `v0.1.17` HTTP + Effect RPC JSON)
  """

  use GenServer

  alias T3Code.Orchestration.{CheckpointCaptureService, Runtime}
  alias T3Code.Provider.AdapterRegistry
  alias T3Code.SqliteStoreBackend
  alias T3CodeServer.Config
  alias T3CodeWeb.{ProjectRegistry, Server}

  defstruct [
    :config,
    :runtime,
    :recovery,
    :project_registry,
    :web_server
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, init_opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, init_opts, if(name, do: [name: name], else: []))
  end

  @spec stop(GenServer.server(), timeout()) :: :ok
  def stop(server, timeout \\ 5_000) do
    GenServer.stop(server, :normal, timeout)
  catch
    :exit, _ -> :ok
  end

  @doc """
  Returns runtime endpoints, database path, registered provider IDs, and boot
  recovery receipt (never exposing `auth_token` unless requested explicitly via
  `include_token?: true`).
  """
  @spec info(GenServer.server(), keyword()) :: map()
  def info(server, opts \\ []) do
    GenServer.call(server, {:info, Keyword.get(opts, :include_token?, false)})
  end

  @spec runtime(GenServer.server()) :: Runtime.t()
  def runtime(server), do: GenServer.call(server, :runtime)

  @spec port(GenServer.server()) :: :inet.port_number()
  def port(server), do: GenServer.call(server, :port)

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    with {:ok, cfg} <- Config.resolve(opts),
         :ok <- ensure_db_dir(cfg.db_path),
         {:ok, rt} <- start_runtime(cfg),
         {:ok, recovery} <- Runtime.recover(rt),
         {:ok, registry} <- start_project_registry(),
         {:ok, web} <- start_web_server(cfg, rt, registry) do
      Process.link(rt.supervisor)

      {:ok,
       %__MODULE__{
         config: cfg,
         runtime: rt,
         recovery: recovery,
         project_registry: registry,
         web_server: web
       }}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  @impl true
  def handle_call({:info, include_token?}, _from, state) do
    base = %{
      base_url: Server.base_url(state.web_server),
      ws_url: Server.ws_url(state.web_server),
      port: Server.port(state.web_server),
      db_path: state.config.db_path,
      cwd: state.config.cwd,
      environment_id: state.config.environment_id,
      label: state.config.label,
      ephemeral_token?: state.config.ephemeral_token?,
      providers: AdapterRegistry.list(state.runtime.adapter_registry) |> Enum.sort(),
      recovery: state.recovery
    }

    payload =
      if include_token? do
        Map.put(base, :auth_token, state.config.auth_token)
      else
        base
      end

    {:reply, payload, state}
  end

  def handle_call(:runtime, _from, state), do: {:reply, state.runtime, state}
  def handle_call(:port, _from, state), do: {:reply, Server.port(state.web_server), state}

  @impl true
  def handle_info({:EXIT, pid, reason}, %{runtime: %Runtime{supervisor: pid}} = state) do
    {:stop, reason, state}
  end

  def handle_info({:EXIT, pid, reason}, %{web_server: pid} = state) do
    {:stop, reason, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    if is_pid(state.web_server) and Process.alive?(state.web_server) do
      Server.stop(state.web_server)
    end

    if is_pid(state.project_registry) and Process.alive?(state.project_registry) do
      try do
        GenServer.stop(state.project_registry, :normal, 2_000)
      catch
        :exit, _ -> :ok
      end
    end

    if match?(%Runtime{}, state.runtime) do
      Runtime.stop(state.runtime)
    end

    :ok
  end

  defp ensure_db_dir(":memory:"), do: :ok

  defp ensure_db_dir(db_path) do
    db_path |> Path.dirname() |> File.mkdir_p()
  end

  defp start_runtime(cfg) do
    checkpoint_handler =
      if cfg.capture_checkpoints, do: CheckpointCaptureService.handler(), else: nil

    Runtime.start_link(
      adapters: cfg.adapters,
      store_backend: SqliteStoreBackend,
      store_backend_opts: [path: cfg.db_path],
      capture_checkpoints: cfg.capture_checkpoints,
      checkpoint_handler: checkpoint_handler,
      auto_run_workers: true
    )
  end

  defp start_project_registry do
    ProjectRegistry.start_link([])
  end

  defp start_web_server(cfg, rt, registry) do
    Server.start_link(
      runtime: rt,
      auth_token: cfg.auth_token,
      ip: cfg.ip,
      port: cfg.port,
      project_registry: registry,
      environment_id: cfg.environment_id,
      label: cfg.label,
      cwd: cfg.cwd
    )
  end
end
