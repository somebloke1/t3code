defmodule T3Code.Provider.OpenCodeAdapter do
  @moduledoc """
  Native OpenCode adapter delegating to `T3Code.Provider.AcpAdapter` with
  OpenCode defaults (`OPENCODE_BIN`, `PATH` lookup, or `~/.opencode/bin/opencode`,
  `args: ["acp", "--pure"]`) and OpenCode's exact ACP capabilities
  (`loadSession`, `resume`, `fork`, `close`).
  """

  @behaviour T3Code.Provider.Adapter

  alias T3Code.Contracts.Capabilities
  alias T3Code.Provider.AcpAdapter

  @spec default_command() :: String.t()
  def default_command do
    home_candidate = Path.expand("~/.opencode/bin/opencode")

    cond do
      is_binary(System.get_env("OPENCODE_BIN")) and System.get_env("OPENCODE_BIN") != "" ->
        System.get_env("OPENCODE_BIN")

      exe = System.find_executable("opencode") ->
        exe

      File.exists?(home_candidate) ->
        home_candidate

      true ->
        "opencode"
    end
  end

  @spec default_args() :: [String.t()]
  def default_args, do: ["acp", "--pure"]

  @spec capabilities() :: Capabilities.t()
  def capabilities do
    base = AcpAdapter.capabilities()

    %{
      base
      | threads: %{base.threads | can_fork_thread: true},
        turns: %{base.turns | supports_native_resume: true}
    }
  end

  # --- Provider.Adapter Callbacks ---

  @impl true
  def driver(config), do: Map.get(config, :driver, :opencode)

  @impl true
  def instance_id(config), do: AcpAdapter.instance_id(config)

  @impl true
  def get_capabilities(config) do
    {:ok, Map.get(config, :capabilities, capabilities())}
  end

  @impl true
  def plan_selection_transition(config, input) do
    AcpAdapter.plan_selection_transition(normalize_config(config), input)
  end

  @impl true
  def open_session(config, input) do
    AcpAdapter.open_session(normalize_config(config), input)
  end

  @impl true
  def ensure_thread(session_pid, input),
    do: AcpAdapter.ensure_thread(session_pid, input)

  @impl true
  def resume_thread(session_pid, input),
    do: AcpAdapter.resume_thread(session_pid, input)

  @impl true
  def fork_thread(session_pid, input),
    do: AcpAdapter.fork_thread(session_pid, input)

  @impl true
  def start_turn(session_pid, input),
    do: AcpAdapter.start_turn(session_pid, input)

  @impl true
  def interrupt_turn(session_pid, input),
    do: AcpAdapter.interrupt_turn(session_pid, input)

  @impl true
  def respond_to_runtime_request(session_pid, input),
    do: AcpAdapter.respond_to_runtime_request(session_pid, input)

  @impl true
  def close_session(session_pid),
    do: AcpAdapter.close_session(session_pid)

  # --- OpenCode / ACP Session Control Delegates ---

  @spec session_info(pid()) :: {:ok, map()} | {:error, term()}
  defdelegate session_info(session_pid), to: AcpAdapter

  @spec close_thread(pid(), String.t()) :: :ok | {:error, term()}
  defdelegate close_thread(session_pid, acp_session_id), to: AcpAdapter

  @spec set_config_option(pid(), String.t() | nil, String.t(), term()) ::
          {:ok, map()} | {:error, term()}
  defdelegate set_config_option(session_pid, acp_session_id \\ nil, option_id, value),
    to: AcpAdapter

  @spec set_mode(pid(), String.t() | nil, String.t()) :: {:ok, map()} | {:error, term()}
  defdelegate set_mode(session_pid, acp_session_id \\ nil, mode_id), to: AcpAdapter

  @spec session_option_descriptors(pid(), String.t() | nil) :: [map()]
  defdelegate session_option_descriptors(session_pid, acp_session_id \\ nil), to: AcpAdapter

  defp normalize_config(config) do
    config
    |> Map.put(:driver, driver(config))
    |> Map.put(:command, Map.get(config, :command) || default_command())
    |> Map.put(:args, Map.get(config, :args, default_args()))
    |> Map.put(:capabilities, Map.get(config, :capabilities) || capabilities())
  end
end
