defmodule T3Code.Provider.StdioJsonLineSession do
  @moduledoc """
  Reusable zero-dependency external-process stdio JSON-lines `GenServer`.

  Manages an OTP `Port` (`:spawn_executable`, `:binary`, `:exit_status`,
  `{:line, 1_048_576}`), buffers `{:noeol, chunk}` fragments until `{:eol, chunk}`,
  decodes inbound JSON lines via `JSON.decode/1`, encodes outbound JSON lines
  via `send_json/2`, tracks request/response IDs and child `os_pid`, redacts
  environment secrets from process state, and cleanly closes the port without
  leaving orphan OS processes.
  """

  use GenServer

  alias T3Code.Contracts.RuntimePolicy

  @line_buffer_bytes 1_048_576
  @eof_grace_ms 100
  @term_grace_ms 100

  defstruct [
    :handler,
    :handler_state,
    :port,
    :os_pid,
    :executable,
    :cwd,
    args: [],
    env_keys: [],
    line_buffer: "",
    next_request_id: 1,
    pending_requests: %{}
  ]

  @type t :: %__MODULE__{
          handler: module(),
          handler_state: term(),
          port: port() | nil,
          os_pid: pos_integer() | nil,
          executable: String.t(),
          cwd: String.t() | nil,
          args: [String.t()],
          env_keys: [String.t()],
          line_buffer: String.t(),
          next_request_id: pos_integer(),
          pending_requests: %{optional(term()) => term()}
        }

  @callback init_session(opts :: keyword()) :: {:ok, term()} | {:stop, term()}
  @callback handle_json(frame :: term(), state :: t()) ::
              {:noreply, t()} | {:stop, term(), t()}
  @callback handle_exit(status :: non_neg_integer(), state :: t()) ::
              {:noreply, t()} | {:stop, term(), t()}
  @callback handle_call(request :: term(), from :: GenServer.from(), state :: t()) ::
              {:reply, term(), t()}
              | {:noreply, t()}
              | {:stop, term(), term(), t()}
              | {:stop, term(), t()}
  @callback handle_close(state :: t()) :: term()

  @optional_callbacks [handle_close: 1]

  defimpl Inspect do
    def inspect(session, _opts) do
      "#T3Code.Provider.StdioJsonLineSession<handler=#{inspect(session.handler)} os_pid=#{inspect(session.os_pid)} pending=#{map_size(session.pending_requests)} env_keys=#{inspect(session.env_keys)}>"
    end
  end

  # --- Public API ---

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @spec open(DynamicSupervisor.supervisor() | nil, keyword()) :: GenServer.on_start()
  def open(nil, opts), do: start_link(opts)

  def open(supervisor, opts) do
    child_spec = %{
      id: Keyword.get(opts, :child_id, make_ref()),
      start: {__MODULE__, :start_link, [opts]},
      restart: :temporary
    }

    DynamicSupervisor.start_child(supervisor, child_spec)
  end

  @spec close(pid()) :: :ok
  def close(pid) when is_pid(pid) do
    if Process.alive?(pid) do
      try do
        GenServer.stop(pid, :normal, 5_000)
      catch
        :exit, _ -> :ok
      end
    end

    :ok
  end

  @spec os_pid(t() | pid()) :: pos_integer() | nil
  def os_pid(%__MODULE__{os_pid: os_pid}), do: os_pid

  def os_pid(pid) when is_pid(pid) do
    GenServer.call(pid, :__stdio_os_pid__, 5_000)
  end

  @spec send_json(t() | pid(), term()) :: :ok | {:error, term()}
  def send_json(%__MODULE__{port: port}, payload) do
    if is_port(port) and Port.info(port) != nil do
      encoded = JSON.encode!(payload) <> "\n"

      try do
        true = Port.command(port, encoded)
        :ok
      rescue
        ArgumentError -> {:error, :port_closed}
      end
    else
      {:error, :port_closed}
    end
  end

  def send_json(pid, payload) when is_pid(pid) do
    GenServer.call(pid, {:__stdio_send_json__, payload}, 10_000)
  end

  @spec allocate_request_id(t()) :: {pos_integer(), t()}
  def allocate_request_id(%__MODULE__{next_request_id: id} = state) do
    {id, %{state | next_request_id: id + 1}}
  end

  @spec put_pending_request(t(), term(), term()) :: t()
  def put_pending_request(%__MODULE__{pending_requests: pending} = state, id, tag) do
    %{state | pending_requests: Map.put(pending, id, tag)}
  end

  @spec pop_pending_request(t(), term()) :: {term(), t()}
  def pop_pending_request(%__MODULE__{pending_requests: pending} = state, id) do
    {tag, rest} = Map.pop(pending, id)
    {tag, %{state | pending_requests: rest}}
  end

  @spec fail_pending_requests(t(), (term(), term() -> term())) :: t()
  def fail_pending_requests(%__MODULE__{pending_requests: pending} = state, callback)
      when is_function(callback, 2) do
    Enum.each(pending, fn {id, tag} -> callback.(id, tag) end)
    %{state | pending_requests: %{}}
  end

  @spec resolve_executable(String.t()) :: String.t() | nil
  def resolve_executable(cmd) when is_binary(cmd) and cmd != "" do
    if File.regular?(cmd) do
      cmd
    else
      System.find_executable(cmd)
    end
  end

  def resolve_executable(_), do: nil

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    handler = Keyword.fetch!(opts, :handler)
    command = Keyword.fetch!(opts, :command)
    args = opts |> Keyword.get(:args, []) |> Enum.map(&to_string/1)
    cwd = Keyword.get(opts, :cwd)
    runtime_policy = Keyword.get(opts, :runtime_policy)
    extra_env = Keyword.get(opts, :env, %{})

    case resolve_executable(command) do
      nil ->
        {:stop, {:executable_not_found, command}}

      exe_path ->
        {env_pairs, env_keys} = build_port_env(extra_env, runtime_policy)

        port_opts =
          [
            :binary,
            :exit_status,
            :use_stdio,
            {:line, @line_buffer_bytes},
            {:args, args}
          ] ++
            if(env_pairs != [], do: [{:env, env_pairs}], else: []) ++
            if(is_binary(cwd) and cwd != "", do: [{:cd, cwd}], else: [])

        case handler.init_session(opts) do
          {:ok, handler_state} ->
            port = Port.open({:spawn_executable, exe_path}, port_opts)

            os_pid =
              case Port.info(port, :os_pid) do
                {:os_pid, pid} -> pid
                _ -> nil
              end

            {:ok,
             %__MODULE__{
               handler: handler,
               handler_state: handler_state,
               port: port,
               os_pid: os_pid,
               executable: exe_path,
               cwd: cwd,
               args: args,
               env_keys: env_keys
             }}

          {:stop, reason} ->
            {:stop, reason}
        end
    end
  end

  @impl true
  def handle_call(:__stdio_os_pid__, _from, state) do
    {:reply, state.os_pid, state}
  end

  def handle_call({:__stdio_send_json__, payload}, _from, state) do
    {:reply, send_json(state, payload), state}
  end

  def handle_call(request, from, state) do
    state.handler.handle_call(request, from, state)
  end

  @impl true
  def handle_info({port, {:data, {:noeol, chunk}}}, %{port: port} = state) do
    {:noreply, %{state | line_buffer: state.line_buffer <> chunk}}
  end

  def handle_info({port, {:data, {:eol, chunk}}}, %{port: port} = state) do
    line = state.line_buffer <> chunk
    state = %{state | line_buffer: ""}
    trimmed = String.trim(line)

    if trimmed == "" do
      {:noreply, state}
    else
      case JSON.decode(trimmed) do
        {:ok, frame} ->
          state.handler.handle_json(frame, state)

        {:error, _reason} ->
          {:noreply, state}
      end
    end
  end

  def handle_info({port, {:exit_status, status}}, %{port: port} = state) do
    state.handler.handle_exit(status, state)
  end

  def handle_info(_msg, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %__MODULE__{} = state) do
    if Code.ensure_loaded?(state.handler) and function_exported?(state.handler, :handle_close, 1) do
      try do
        state.handler.handle_close(state)
      rescue
        _ -> :ok
      catch
        _, _ -> :ok
      end
    end

    close_port_and_reap(state.port, state.os_pid)
    :ok
  end

  # --- Helpers ---

  defp build_port_env(extra_env, runtime_policy) do
    policy_env =
      case runtime_policy do
        %RuntimePolicy{} = policy -> RuntimePolicy.plain_environment(policy)
        _ -> %{}
      end

    merged =
      extra_env
      |> Map.new(fn
        {k, %RuntimePolicy.Redacted{} = r} -> {to_string(k), RuntimePolicy.Redacted.reveal(r)}
        {k, v} -> {to_string(k), to_string(v)}
      end)
      |> Map.merge(policy_env)

    pairs =
      Enum.map(merged, fn {k, v} ->
        {String.to_charlist(k), String.to_charlist(v)}
      end)

    keys = merged |> Map.keys() |> Enum.sort()
    {pairs, keys}
  end

  defp close_port_and_reap(port, os_pid) when is_port(port) do
    port_was_open? = Port.info(port) != nil

    if port_was_open? do
      try do
        Port.close(port)
      catch
        :error, _ -> :ok
      end

      if is_integer(os_pid) do
        reap_os_process(os_pid)
      end
    end

    :ok
  end

  defp close_port_and_reap(_port, _os_pid), do: :ok

  defp reap_os_process(os_pid) do
    unless wait_until_dead(os_pid, @eof_grace_ms) do
      _ = System.cmd("kill", ["-TERM", Integer.to_string(os_pid)], stderr_to_stdout: true)

      unless wait_until_dead(os_pid, @term_grace_ms) do
        _ = System.cmd("kill", ["-KILL", Integer.to_string(os_pid)], stderr_to_stdout: true)
      end
    end

    :ok
  end

  defp wait_until_dead(os_pid, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until_dead(os_pid, deadline)
  end

  defp do_wait_until_dead(os_pid, deadline) do
    if not os_pid_alive?(os_pid) do
      true
    else
      if System.monotonic_time(:millisecond) >= deadline do
        false
      else
        Process.sleep(10)
        do_wait_until_dead(os_pid, deadline)
      end
    end
  end

  defp os_pid_alive?(os_pid) do
    case System.cmd("kill", ["-0", Integer.to_string(os_pid)], stderr_to_stdout: true) do
      {_, 0} -> true
      _ -> false
    end
  end
end
