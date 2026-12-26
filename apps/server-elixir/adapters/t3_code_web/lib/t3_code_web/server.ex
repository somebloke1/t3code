defmodule T3CodeWeb.Server do
  @moduledoc """
  OTP server lifecycle manager hosting `Bandit`, `T3CodeWeb.Router`, and an
  optional `T3CodeWeb.CommandOutputHub` for Option W1.
  """

  use GenServer

  alias T3Code.Orchestration.Runtime
  alias T3CodeWeb.{CommandOutputHub, ProjectRegistry, Router}

  @default_ip {127, 0, 0, 1}
  @default_port 0
  @default_coalesce_ms 25

  defstruct [
    :runtime,
    :auth_token,
    :bandit,
    :command_output_hub,
    :owns_hub?,
    :project_registry,
    :owns_registry?,
    :server_meta,
    :ip,
    :port
  ]

  @doc """
  Starts the authenticated Option W1 HTTP/WebSocket server.

  Required options:
  - `:runtime` - `%T3Code.Orchestration.Runtime{}`
  - `:auth_token` - non-empty binary token

  Optional options:
  - `:name` - GenServer name
  - `:ip` - bind address (default `{127, 0, 0, 1}`)
  - `:port` - TCP port (default `0` for ephemeral OS-assigned port)
  - `:coalesce_ms` - live event coalescing window in ms (default `25`)
  - `:command_output_hub` - existing `CommandOutputHub` server (starts one if omitted)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, init_opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, init_opts, if(name, do: [name: name], else: []))
  end

  @spec port(GenServer.server()) :: :inet.port_number()
  def port(server), do: GenServer.call(server, :port)

  @spec base_url(GenServer.server()) :: String.t()
  def base_url(server) do
    {ip, port} = GenServer.call(server, :listener_info)
    "http://#{format_ip(ip)}:#{port}"
  end

  @spec ws_url(GenServer.server()) :: String.t()
  def ws_url(server) do
    {ip, port} = GenServer.call(server, :listener_info)
    "ws://#{format_ip(ip)}:#{port}/ws"
  end

  @spec command_output_hub(GenServer.server()) :: GenServer.server()
  def command_output_hub(server), do: GenServer.call(server, :command_output_hub)

  @spec project_registry(GenServer.server()) :: GenServer.server()
  def project_registry(server), do: GenServer.call(server, :project_registry)

  @spec stop(GenServer.server(), timeout()) :: :ok
  def stop(server, timeout \\ 5_000) do
    GenServer.stop(server, :normal, timeout)
  catch
    :exit, _ -> :ok
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    runtime = Keyword.fetch!(opts, :runtime)
    auth_token = Keyword.fetch!(opts, :auth_token)

    unless match?(%Runtime{}, runtime) do
      raise ArgumentError, ":runtime must be a %T3Code.Orchestration.Runtime{}"
    end

    unless is_binary(auth_token) and byte_size(auth_token) > 0 do
      raise ArgumentError, ":auth_token must be a non-empty binary"
    end

    ip = Keyword.get(opts, :ip, @default_ip)
    port = Keyword.get(opts, :port, @default_port)
    coalesce_ms = Keyword.get(opts, :coalesce_ms, @default_coalesce_ms)

    {hub, owns_hub?} =
      case Keyword.get(opts, :command_output_hub) do
        nil ->
          {:ok, pid} = CommandOutputHub.start_link(pubsub: runtime.pubsub)
          {pid, true}

        existing ->
          {existing, false}
      end

    {registry, owns_registry?} =
      case Keyword.get(opts, :project_registry) do
        nil ->
          {:ok, pid} = ProjectRegistry.start_link([])
          {pid, true}

        existing ->
          {existing, false}
      end

    server_meta = %{
      environment_id: Keyword.get(opts, :environment_id, "env_elixir_local"),
      label: Keyword.get(opts, :label, "Elixir Harness"),
      cwd: Keyword.get(opts, :cwd, File.cwd!())
    }

    router_opts = %{
      runtime: runtime,
      auth_token: auth_token,
      command_output_hub: hub,
      project_registry: registry,
      server_meta: server_meta,
      coalesce_ms: coalesce_ms
    }

    case Bandit.start_link(
           plug: {Router, router_opts},
           ip: ip,
           port: port,
           startup_log: false
         ) do
      {:ok, bandit_pid} ->
        case ThousandIsland.listener_info(bandit_pid) do
          {:ok, {bound_ip, bound_port}} ->
            {:ok,
             %__MODULE__{
               runtime: runtime,
               auth_token: auth_token,
               bandit: bandit_pid,
               command_output_hub: hub,
               owns_hub?: owns_hub?,
               project_registry: registry,
               owns_registry?: owns_registry?,
               server_meta: server_meta,
               ip: bound_ip,
               port: bound_port
             }}

          :error ->
            stop_children(bandit_pid, hub, owns_hub?, registry, owns_registry?)
            {:stop, :listener_info_unavailable}
        end

      {:error, reason} ->
        stop_children(nil, hub, owns_hub?, registry, owns_registry?)
        {:stop, reason}
    end
  end

  @impl true
  def handle_call(:port, _from, state) do
    case ThousandIsland.listener_info(state.bandit) do
      {:ok, {_ip, bound_port}} -> {:reply, bound_port, state}
      :error -> {:reply, state.port, state}
    end
  end

  def handle_call(:listener_info, _from, state) do
    info =
      case ThousandIsland.listener_info(state.bandit) do
        {:ok, {bound_ip, bound_port}} -> {bound_ip, bound_port}
        :error -> {state.ip, state.port}
      end

    {:reply, info, state}
  end

  def handle_call(:command_output_hub, _from, state) do
    {:reply, state.command_output_hub, state}
  end

  def handle_call(:project_registry, _from, state) do
    {:reply, state.project_registry, state}
  end

  @impl true
  def terminate(_reason, state) do
    stop_children(
      state.bandit,
      state.command_output_hub,
      state.owns_hub?,
      state.project_registry,
      state.owns_registry?
    )

    :ok
  end

  defp stop_children(bandit_pid, hub, owns_hub?, registry, owns_registry?) do
    if is_pid(bandit_pid) and Process.alive?(bandit_pid) do
      try do
        ThousandIsland.stop(bandit_pid, 2_000)
      catch
        :exit, _ -> :ok
      end
    end

    if owns_hub? and is_pid(hub) and Process.alive?(hub) do
      try do
        GenServer.stop(hub, :normal, 2_000)
      catch
        :exit, _ -> :ok
      end
    end

    if owns_registry? and is_pid(registry) and Process.alive?(registry) do
      try do
        GenServer.stop(registry, :normal, 2_000)
      catch
        :exit, _ -> :ok
      end
    end
  end

  defp format_ip({0, 0, 0, 0}), do: "127.0.0.1"
  defp format_ip({_, _, _, _} = ipv4), do: :inet.ntoa(ipv4) |> List.to_string()
  defp format_ip({_, _, _, _, _, _, _, _} = ipv6), do: "[#{:inet.ntoa(ipv6)}]"
  defp format_ip(other) when is_binary(other), do: other
end
