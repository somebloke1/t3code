defmodule T3Code.Provider.AcpLiveRecovery do
  @moduledoc """
  Live and fixture ACP lifecycle recovery, isolation, and capability probing
  reusing `T3Code.Provider.AcpAdapter` and Erlang `Port` OS PID inspection.

  All probes operate strictly at the ACP session/thread control plane
  (`initialize`, `session/new`, `session/load`/`session/resume`, `session/close`,
  `session/set_mode`, and forced OS-process termination) without invoking LLM
  prompt turns. Receipts explicitly record `evidence_kind: :live_native_agent | :fixture`.
  """

  alias T3Code.Contracts.{Ids, RuntimePolicy}
  alias T3Code.Contracts.Domain.ProviderRef
  alias T3Code.Provider.AcpAdapter

  @type evidence_kind :: :live_native_agent | :fixture

  @type probe_receipt :: %{
          evidence_kind: evidence_kind(),
          agent_info: map() | nil,
          protocol_version: term(),
          agent_capabilities: map() | nil,
          session_resume_method: String.t() | nil,
          os_pid: pos_integer() | nil,
          closed_cleanly?: boolean()
        }

  @type recovery_receipt :: %{
          evidence_kind: evidence_kind(),
          agent_info: map() | nil,
          protocol_version: term(),
          os_pid_1: pos_integer(),
          os_pid_2: pos_integer(),
          native_session_id: String.t(),
          recovery_method: atom() | String.t() | {:error, term()},
          recovered: boolean(),
          unavailable_fallback_verified: boolean(),
          crash_settled: boolean(),
          closed_cleanly?: boolean()
        }

  @type isolation_receipt :: %{
          evidence_kind: evidence_kind(),
          agent_info: map() | nil,
          os_pid: pos_integer(),
          native_id_1: String.t(),
          native_id_2: String.t(),
          distinct?: boolean(),
          isolated_after_close?: boolean(),
          closed_cleanly?: boolean()
        }

  @default_exit_wait_ms 2_000
  @default_crash_wait_ms 5_000

  @doc """
  Spawns the configured ACP command, runs `initialize`, captures `agent_info`,
  `protocol_version`, `agent_capabilities`, and child `os_pid`, then closes cleanly.
  """
  @spec probe_agent(keyword() | map()) :: {:ok, probe_receipt()} | {:error, term()}
  def probe_agent(opts) do
    with {:ok, cfg} <- normalize_config(opts) do
      evidence_kind = evidence_kind_of(opts)
      {:ok, sup} = DynamicSupervisor.start_link(strategy: :one_for_one)

      try do
        with {:ok, pid, _ps} <- open_supervised_session(sup, cfg, "probe"),
             {:ok, info} <- AcpAdapter.session_info(pid) do
          try do
            closed_cleanly? = close_and_verify_exit(pid, info.os_pid)

            {:ok,
             %{
               evidence_kind: evidence_kind,
               agent_info: info.agent_info,
               protocol_version: info.protocol_version,
               agent_capabilities: info.agent_capabilities,
               session_resume_method: info.session_resume_method,
               os_pid: info.os_pid,
               closed_cleanly?: closed_cleanly?
             }}
          after
            cleanup_session(pid, info.os_pid)
          end
        end
      after
        stop_supervisor(sup)
      end
    end
  end

  @doc """
  Verifies crash recovery across separate ACP OS processes:
  1. Opens session 1, captures `os_pid_1`, and creates `native_session_id`.
  2. Force-kills OS process 1 (`kill -9`) and verifies session 1 settles cleanly.
  3. Opens session 2 (`os_pid_2 != os_pid_1`) and invokes `AcpAdapter.resume_thread/2`
     for `native_session_id`, falling back to `ensure_thread/2` if unavailable.
  4. Tests `"ses_nonexistent_recovery_probe"` and verifies `:native_thread_unavailable`
     (plus fresh replacement thread fallback when unavailable).
  5. Closes session 2 cleanly and verifies no OS process leaks.
  """
  @spec verify_session_recovery(keyword() | map()) :: {:ok, recovery_receipt()} | {:error, term()}
  def verify_session_recovery(opts) do
    with {:ok, cfg} <- normalize_config(opts) do
      evidence_kind = evidence_kind_of(opts)
      policy = RuntimePolicy.new(cwd: cfg.cwd)
      {:ok, sup} = DynamicSupervisor.start_link(strategy: :one_for_one)

      try do
        with {:ok, pid1, _ps1} <- open_supervised_session(sup, cfg, "rec1"),
             {:ok, info1} <- AcpAdapter.session_info(pid1),
             true <- is_integer(info1.os_pid) and os_pid_alive?(info1.os_pid),
             {:ok, pt1} <-
               AcpAdapter.ensure_thread(pid1, %{
                 app_thread_id: Ids.thread_id(),
                 provider_thread_id: Ids.new("pth"),
                 runtime_policy: policy
               }) do
          native_session_id = pt1.native_thread_ref.native_id
          os_pid_1 = info1.os_pid
          crash_settled = force_kill_and_settle(pid1, os_pid_1)

          with {:ok, pid2, _ps2} <- open_supervised_session(sup, cfg, "rec2"),
               {:ok, info2} <- AcpAdapter.session_info(pid2) do
            try do
              os_pid_2 = info2.os_pid

              {recovered, recovery_method} =
                attempt_recovery(pid2, pt1, info2.session_resume_method, policy)

              unavailable_fallback_verified =
                verify_unavailable_fallback(pid2, pt1, policy)

              closed_cleanly? = close_and_verify_exit(pid2, os_pid_2)

              {:ok,
               %{
                 evidence_kind: evidence_kind,
                 agent_info: info2.agent_info || info1.agent_info,
                 protocol_version: info2.protocol_version || info1.protocol_version,
                 os_pid_1: os_pid_1,
                 os_pid_2: os_pid_2,
                 native_session_id: native_session_id,
                 recovery_method: recovery_method,
                 recovered: recovered,
                 unavailable_fallback_verified: unavailable_fallback_verified,
                 crash_settled: crash_settled,
                 closed_cleanly?: closed_cleanly?
               }}
            after
              cleanup_session(pid2, info2.os_pid)
            end
          end
        else
          false -> {:error, :missing_or_dead_os_pid}
          {:error, _} = err -> err
        end
      after
        stop_supervisor(sup)
      end
    end
  end

  @doc """
  Starts a single ACP agent session with two independent threads (`native_id_1 != native_id_2`),
  closes thread 1, and verifies thread 2 remains alive and distinct on the agent wire.
  """
  @spec verify_session_isolation(keyword() | map()) ::
          {:ok, isolation_receipt()} | {:error, term()}
  def verify_session_isolation(opts) do
    with {:ok, cfg} <- normalize_config(opts) do
      evidence_kind = evidence_kind_of(opts)
      policy = RuntimePolicy.new(cwd: cfg.cwd)
      {:ok, sup} = DynamicSupervisor.start_link(strategy: :one_for_one)

      try do
        with {:ok, pid, _ps} <- open_supervised_session(sup, cfg, "iso"),
             {:ok, info} <- AcpAdapter.session_info(pid) do
          try do
            with {:ok, pt1} <-
                   AcpAdapter.ensure_thread(pid, %{
                     app_thread_id: Ids.thread_id(),
                     provider_thread_id: Ids.new("pth"),
                     runtime_policy: policy
                   }),
                 {:ok, pt2} <-
                   AcpAdapter.ensure_thread(pid, %{
                     app_thread_id: Ids.thread_id(),
                     provider_thread_id: Ids.new("pth"),
                     runtime_policy: policy
                   }) do
              native_id_1 = pt1.native_thread_ref.native_id
              native_id_2 = pt2.native_thread_ref.native_id

              distinct? =
                is_binary(native_id_1) and is_binary(native_id_2) and native_id_1 != native_id_2

              mode_1 = current_mode_value(pid, native_id_1)
              mode_2 = current_mode_value(pid, native_id_2)

              close_res = AcpAdapter.close_thread(pid, native_id_1)

              isolated_after_close? =
                close_res == :ok and
                  verify_thread_isolated(pid, info, native_id_1, native_id_2, mode_1, mode_2)

              closed_cleanly? = close_and_verify_exit(pid, info.os_pid)

              {:ok,
               %{
                 evidence_kind: evidence_kind,
                 agent_info: info.agent_info,
                 os_pid: info.os_pid,
                 native_id_1: native_id_1,
                 native_id_2: native_id_2,
                 distinct?: distinct?,
                 isolated_after_close?: isolated_after_close?,
                 closed_cleanly?: closed_cleanly?
               }}
            end
          after
            cleanup_session(pid, info.os_pid)
          end
        end
      after
        stop_supervisor(sup)
      end
    end
  end

  # --- Internal Helpers ---

  defp normalize_config(opts) when is_list(opts) or is_map(opts) do
    opts_map = Map.new(opts)

    case Map.get(opts_map, :command) do
      cmd when is_binary(cmd) and cmd != "" ->
        cwd = Map.get(opts_map, :cwd) || File.cwd!()

        {:ok,
         %{
           instance_id: Map.get(opts_map, :instance_id, "acp-live-recovery"),
           driver: :acp,
           command: cmd,
           args: Map.get(opts_map, :args, []),
           cwd: cwd,
           env: Map.get(opts_map, :env, %{})
         }}

      _ ->
        {:error, :missing_command}
    end
  end

  defp evidence_kind_of(opts) do
    opts_map = Map.new(opts)

    case Map.get(opts_map, :evidence_kind, :live_native_agent) do
      kind when kind in [:live_native_agent, :fixture] -> kind
      _ -> :live_native_agent
    end
  end

  defp open_supervised_session(sup, cfg, tag) do
    ps_id = Ids.new("ps_#{tag}")

    AcpAdapter.open_session(cfg, %{
      provider_session_id: ps_id,
      instance_id: cfg.instance_id,
      event_sink_pid: self(),
      runtime_policy: RuntimePolicy.new(cwd: cfg.cwd),
      cwd: cfg.cwd,
      supervisor: sup
    })
  end

  defp attempt_recovery(pid, pt, resume_method, policy) do
    case AcpAdapter.resume_thread(pid, %{
           provider_thread: pt,
           thread_id: pt.app_thread_id,
           runtime_policy: policy
         }) do
      {:ok, _resumed_pt} ->
        method =
          case resume_method do
            "session/load" -> :native_load
            "session/resume" -> :native_resume
            other -> other || :native_load
          end

        {true, method}

      {:error, :native_thread_unavailable} ->
        case AcpAdapter.ensure_thread(pid, %{
               app_thread_id: pt.app_thread_id,
               provider_thread_id: Ids.new("pth"),
               runtime_policy: policy
             }) do
          {:ok, _replacement} -> {true, :fallback_ensure_thread}
          {:error, reason} -> {false, {:fallback_failed, reason}}
        end

      {:error, reason} ->
        {false, {:error, reason}}
    end
  end

  defp verify_unavailable_fallback(pid, pt_template, policy) do
    missing_id = "ses_nonexistent_recovery_probe"

    missing_pt = %{
      pt_template
      | native_thread_ref: %ProviderRef{native_id: missing_id, strength: :stable}
    }

    case AcpAdapter.resume_thread(pid, %{
           provider_thread: missing_pt,
           thread_id: Ids.thread_id(),
           runtime_policy: policy
         }) do
      {:error, :native_thread_unavailable} ->
        case AcpAdapter.ensure_thread(pid, %{
               app_thread_id: Ids.thread_id(),
               provider_thread_id: Ids.new("pth"),
               runtime_policy: policy
             }) do
          {:ok, replacement} ->
            is_binary(replacement.native_thread_ref.native_id) and
              replacement.native_thread_ref.native_id != missing_id

          _ ->
            false
        end

      _ ->
        false
    end
  end

  defp current_mode_value(pid, native_id) do
    descriptors = AcpAdapter.session_option_descriptors(pid, native_id)

    case Enum.find(descriptors, &(&1.id in ["mode", "_t3/session-mode"] or &1[:role] == :mode)) do
      %{current_value: val} when is_binary(val) -> val
      _ -> nil
    end
  end

  defp verify_thread_isolated(pid, init_info, native_id_1, native_id_2, mode_1, mode_2) do
    {:ok, info_after} = AcpAdapter.session_info(pid)

    tracking_isolated? =
      native_id_1 not in info_after.thread_ids and native_id_2 in info_after.thread_ids

    thread_2_alive? =
      if is_binary(mode_2) do
        match?({:ok, _}, AcpAdapter.set_mode(pid, native_id_2, mode_2))
      else
        true
      end

    supports_native_close? =
      is_map(init_info.agent_capabilities) and
        is_map(get_in(init_info.agent_capabilities, ["sessionCapabilities", "close"]))

    thread_1_closed_on_agent? =
      if supports_native_close? and is_binary(mode_1) do
        match?({:error, _}, AcpAdapter.set_mode(pid, native_id_1, mode_1))
      else
        true
      end

    tracking_isolated? and thread_2_alive? and thread_1_closed_on_agent?
  end

  defp force_kill_and_settle(session_pid, os_pid) do
    mon = Process.monitor(session_pid)

    if os_pid_alive?(os_pid) do
      System.cmd("kill", ["-9", Integer.to_string(os_pid)], stderr_to_stdout: true)
    end

    settled? =
      receive do
        {:DOWN, ^mon, :process, ^session_pid, _reason} -> true
      after
        @default_crash_wait_ms ->
          Process.demonitor(mon, [:flush])
          AcpAdapter.close_session(session_pid)
          false
      end

    settled? and wait_until_dead(os_pid, @default_exit_wait_ms)
  end

  defp close_and_verify_exit(session_pid, os_pid) do
    mon = Process.monitor(session_pid)
    AcpAdapter.close_session(session_pid)

    pid_down? =
      receive do
        {:DOWN, ^mon, :process, ^session_pid, _reason} -> true
      after
        @default_exit_wait_ms ->
          Process.demonitor(mon, [:flush])
          not Process.alive?(session_pid)
      end

    os_dead? =
      if is_integer(os_pid) do
        wait_until_dead(os_pid, @default_exit_wait_ms)
      else
        true
      end

    pid_down? and os_dead?
  end

  defp cleanup_session(session_pid, os_pid) do
    if is_pid(session_pid) and Process.alive?(session_pid) do
      AcpAdapter.close_session(session_pid)
    end

    if is_integer(os_pid) and os_pid_alive?(os_pid) do
      System.cmd("kill", ["-9", Integer.to_string(os_pid)], stderr_to_stdout: true)
    end

    :ok
  end

  defp os_pid_alive?(os_pid) when is_integer(os_pid) do
    case System.cmd("kill", ["-0", Integer.to_string(os_pid)], stderr_to_stdout: true) do
      {_, 0} -> true
      _ -> false
    end
  end

  defp os_pid_alive?(_), do: false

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
        Process.sleep(25)
        do_wait_until_dead(os_pid, deadline)
      end
    end
  end

  defp stop_supervisor(sup) do
    if Process.alive?(sup) do
      try do
        Supervisor.stop(sup, :normal)
      catch
        :exit, _ -> :ok
      end
    end

    :ok
  end
end
