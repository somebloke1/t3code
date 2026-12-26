defmodule T3Code.Provider.AcpLiveRecoveryTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias T3Code.Provider.AcpLiveRecovery

  @fake_acp_script Path.expand("../../support/fake_acp_agent.mjs", __DIR__)

  defp opencode_bin do
    System.get_env("OPENCODE_BIN") ||
      System.find_executable("opencode") ||
      Path.expand("~/.opencode/bin/opencode")
  end

  defp fixture_opts(extra_args \\ []) do
    [
      command: System.find_executable("node"),
      args: [@fake_acp_script | extra_args],
      cwd: File.cwd!(),
      evidence_kind: :fixture
    ]
  end

  defp live_opencode_opts(tmp_dir) do
    [
      command: opencode_bin(),
      args: ["acp", "--pure", "--cwd", tmp_dir],
      cwd: tmp_dir,
      evidence_kind: :live_native_agent
    ]
  end

  describe "fixture ACP live recovery probes" do
    @tag :fixture
    test "probe_agent/1 captures initialize metadata and os_pid and closes cleanly" do
      {:ok, receipt} = AcpLiveRecovery.probe_agent(fixture_opts())

      assert receipt.evidence_kind == :fixture
      assert receipt.protocol_version == 1
      assert receipt.agent_info["name"] == "fake-acp-agent"
      assert receipt.agent_info["version"] == "1.0.0"
      assert receipt.agent_capabilities["loadSession"] == true
      assert receipt.session_resume_method == "session/load"
      assert is_integer(receipt.os_pid) and receipt.os_pid > 0
      assert receipt.closed_cleanly? == true
    end

    @tag :fixture
    test "verify_session_recovery/1 settles forced OS-process kill and recovers via native load" do
      capture_log(fn ->
        {:ok, receipt} = AcpLiveRecovery.verify_session_recovery(fixture_opts())

        assert receipt.evidence_kind == :fixture
        assert receipt.agent_info["name"] == "fake-acp-agent"
        assert is_integer(receipt.os_pid_1) and is_integer(receipt.os_pid_2)
        assert receipt.os_pid_1 != receipt.os_pid_2
        assert is_binary(receipt.native_session_id) and receipt.native_session_id != ""
        assert receipt.crash_settled == true
        assert receipt.recovered == true
        assert receipt.recovery_method == :native_load
        assert receipt.closed_cleanly? == true
      end)
    end

    @tag :fixture
    test "verify_session_recovery/1 verifies unavailable-session fallback when agent rejects lost/nonexistent sessions" do
      capture_log(fn ->
        {:ok, receipt} = AcpLiveRecovery.verify_session_recovery(fixture_opts(["--lost-session"]))

        assert receipt.evidence_kind == :fixture
        assert receipt.os_pid_1 != receipt.os_pid_2
        assert receipt.crash_settled == true
        assert receipt.recovered == true
        assert receipt.recovery_method == :fallback_ensure_thread
        assert receipt.unavailable_fallback_verified == true
        assert receipt.closed_cleanly? == true
      end)
    end

    @tag :fixture
    test "verify_session_isolation/1 closes thread 1 while leaving thread 2 alive and distinct" do
      {:ok, receipt} = AcpLiveRecovery.verify_session_isolation(fixture_opts())

      assert receipt.evidence_kind == :fixture
      assert receipt.agent_info["name"] == "fake-acp-agent"
      assert is_integer(receipt.os_pid) and receipt.os_pid > 0
      assert is_binary(receipt.native_id_1) and is_binary(receipt.native_id_2)
      assert receipt.distinct? == true
      assert receipt.isolated_after_close? == true
      assert receipt.closed_cleanly? == true
    end
  end

  describe "live native OpenCode ACP probes" do
    @describetag :live_acp
    @describetag skip: System.get_env("RUN_LIVE_ACP") != "1"

    setup do
      bin = opencode_bin()
      assert File.exists?(bin), "Expected OpenCode binary at #{bin}"

      tmp_dir =
        Path.join(System.tmp_dir!(), "t3_live_acp_#{System.unique_integer([:positive])}")

      File.mkdir_p!(tmp_dir)
      on_exit(fn -> File.rm_rf!(tmp_dir) end)
      {:ok, tmp_dir: tmp_dir}
    end

    test "probe_agent/1 negotiates initialize with live opencode acp --pure", %{tmp_dir: tmp_dir} do
      {:ok, receipt} = AcpLiveRecovery.probe_agent(live_opencode_opts(tmp_dir))

      assert receipt.evidence_kind == :live_native_agent
      assert receipt.protocol_version == 1
      assert receipt.agent_info["name"] == "OpenCode"
      assert is_binary(receipt.agent_info["version"])
      assert receipt.agent_capabilities["loadSession"] == true
      assert is_map(get_in(receipt.agent_capabilities, ["sessionCapabilities", "close"]))
      assert is_integer(receipt.os_pid) and receipt.os_pid > 0
      assert receipt.closed_cleanly? == true

      IO.puts(
        "\n[live_acp probe_agent] agent=#{receipt.agent_info["name"]}@#{receipt.agent_info["version"]} os_pid=#{receipt.os_pid} resume=#{receipt.session_resume_method}"
      )
    end

    test "verify_session_recovery/1 recovers native session across SIGKILL and verifies nonexistent-session fallback",
         %{tmp_dir: tmp_dir} do
      capture_log(fn ->
        {:ok, receipt} = AcpLiveRecovery.verify_session_recovery(live_opencode_opts(tmp_dir))

        assert receipt.evidence_kind == :live_native_agent
        assert receipt.agent_info["name"] == "OpenCode"
        assert is_integer(receipt.os_pid_1) and is_integer(receipt.os_pid_2)
        assert receipt.os_pid_1 != receipt.os_pid_2
        assert is_binary(receipt.native_session_id) and receipt.native_session_id != ""
        assert receipt.crash_settled == true
        assert receipt.recovered == true
        assert receipt.recovery_method == :native_load
        assert receipt.unavailable_fallback_verified == true
        assert receipt.closed_cleanly? == true

        IO.puts(
          "\n[live_acp verify_session_recovery] agent=#{receipt.agent_info["name"]}@#{receipt.agent_info["version"]} os_pid_1=#{receipt.os_pid_1} os_pid_2=#{receipt.os_pid_2} native_session_id=#{receipt.native_session_id} recovery_method=#{receipt.recovery_method} crash_settled=#{receipt.crash_settled} unavailable_fallback_verified=#{receipt.unavailable_fallback_verified}"
        )
      end)
    end

    test "verify_session_isolation/1 closes thread 1 via session/close while keeping thread 2 alive",
         %{tmp_dir: tmp_dir} do
      {:ok, receipt} = AcpLiveRecovery.verify_session_isolation(live_opencode_opts(tmp_dir))

      assert receipt.evidence_kind == :live_native_agent
      assert receipt.agent_info["name"] == "OpenCode"
      assert is_integer(receipt.os_pid) and receipt.os_pid > 0
      assert receipt.distinct? == true
      assert receipt.isolated_after_close? == true
      assert receipt.closed_cleanly? == true

      IO.puts(
        "\n[live_acp verify_session_isolation] agent=#{receipt.agent_info["name"]}@#{receipt.agent_info["version"]} os_pid=#{receipt.os_pid} native_id_1=#{receipt.native_id_1} native_id_2=#{receipt.native_id_2} distinct?=#{receipt.distinct?} isolated_after_close?=#{receipt.isolated_after_close?}"
      )
    end
  end
end
