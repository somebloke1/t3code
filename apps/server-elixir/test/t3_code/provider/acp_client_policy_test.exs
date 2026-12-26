defmodule T3Code.Provider.AcpClientPolicyTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.RuntimePolicy
  alias T3Code.Contracts.RuntimePolicy.Workspace
  alias T3Code.Provider.{AcpAdapter, AcpClientPolicy}
  alias T3Code.Provider.AcpClientPolicy.Grants

  describe "changed_paths_of_tool_call/1 and merge_changed_paths/2" do
    test "extracts paths from locations, content diffs (including move/copy), and rawInput keys" do
      tool_call = %{
        "locations" => [%{"path" => "lib/a.ex"}],
        "content" => [
          %{"type" => "content", "text" => "ignored"},
          %{"type" => "terminal", "terminalId" => "t1"},
          %{
            "type" => "diff",
            "changes" => [
              %{"operation" => "modify", "path" => "lib/b.ex"},
              %{"operation" => "move", "oldPath" => "lib/old.ex", "path" => "lib/new.ex"},
              %{"operation" => "copy", "oldPath" => "/etc/passwd", "path" => "lib/copied.ex"}
            ]
          }
        ],
        "rawInput" => %{"file_path" => "lib/c.ex", "filePath" => "lib/d.ex"}
      }

      paths = AcpClientPolicy.changed_paths_of_tool_call(tool_call)
      assert is_list(paths)

      assert MapSet.new(paths) ==
               MapSet.new([
                 "lib/a.ex",
                 "lib/b.ex",
                 "lib/old.ex",
                 "lib/new.ex",
                 "lib/copied.ex",
                 "lib/c.ex",
                 "lib/d.ex"
               ])
    end

    test "returns :unknown on unreadable paths, unknown diff operations, tilde, URL scheme, backslash, NUL, or >256 paths" do
      assert AcpClientPolicy.changed_paths_of_tool_call(%{
               "locations" => [%{"path" => "~/secret.txt"}]
             }) == :unknown

      assert AcpClientPolicy.changed_paths_of_tool_call(%{
               "locations" => [%{"path" => "file:///etc/passwd"}]
             }) == :unknown

      assert AcpClientPolicy.changed_paths_of_tool_call(%{
               "locations" => [%{"path" => "foo\\bar.ex"}]
             }) == :unknown

      assert AcpClientPolicy.changed_paths_of_tool_call(%{
               "locations" => [%{"path" => "bad\0path.ex"}]
             }) == :unknown

      assert AcpClientPolicy.changed_paths_of_tool_call(%{
               "content" => [
                 %{"type" => "diff", "changes" => [%{"operation" => "chmod", "path" => "a.ex"}]}
               ]
             }) == :unknown

      many = Enum.map(1..257, &%{"path" => "file_#{&1}.ex"})
      assert AcpClientPolicy.changed_paths_of_tool_call(%{"locations" => many}) == :unknown
      assert AcpClientPolicy.merge_changed_paths(:unknown, ["a.ex"]) == :unknown
      assert AcpClientPolicy.merge_changed_paths(["a.ex"], :unknown) == :unknown
    end
  end

  describe "permission_disposition/2 and symlink-safe workspace containment" do
    setup do
      base = Path.join(System.tmp_dir!(), "t3_policy_#{System.unique_integer([:positive])}")
      workspace = Path.join(base, "ws")
      extra = Path.join(base, "extra")
      outside = Path.join(base, "outside")
      File.mkdir_p!(Path.join(workspace, "sub"))
      File.mkdir_p!(extra)
      File.mkdir_p!(outside)
      File.ln_s!(outside, Path.join(workspace, "escape_link"))
      File.ln_s!(Path.join(outside, "nonexistent_target"), Path.join(workspace, "broken_link"))

      on_exit(fn -> File.rm_rf!(base) end)
      {:ok, %{workspace: workspace, extra: extra, outside: outside}}
    end

    test "enforces symlink containment, extra roots, and fail-closed broken symlinks", %{
      workspace: ws,
      extra: extra
    } do
      policy =
        RuntimePolicy.new(
          runtime_mode: :auto_accept_edits,
          cwd: ws,
          workspace: %Workspace{extra_roots: [extra]}
        )

      # Existing/new file inside workspace -> :allow
      assert AcpClientPolicy.permission_disposition(policy, %{
               "toolCall" => %{"kind" => "edit", "locations" => [%{"path" => "sub/new_file.ex"}]}
             }) == :allow

      # Extra workspace root -> :allow
      assert AcpClientPolicy.permission_disposition(policy, %{
               "toolCall" => %{
                 "kind" => "edit",
                 "locations" => [%{"path" => Path.join(extra, "ok.ex")}]
               }
             }) == :allow

      # Symlink escaping outside workspace -> :ask (NOT auto-approved!)
      assert AcpClientPolicy.permission_disposition(policy, %{
               "toolCall" => %{
                 "kind" => "edit",
                 "locations" => [%{"path" => "escape_link/pwned.txt"}]
               }
             }) == :ask

      # Broken symlink -> fail closed (:ask in auto_accept_edits, :deny in workspaceWrite)
      assert AcpClientPolicy.permission_disposition(policy, %{
               "toolCall" => %{
                 "kind" => "edit",
                 "locations" => [%{"path" => "broken_link"}]
               }
             }) == :ask

      ws_sandbox =
        RuntimePolicy.new(
          runtime_mode: :auto,
          cwd: ws,
          approval_policy: :never,
          sandbox_policy: %{type: "workspaceWrite"}
        )

      assert AcpClientPolicy.permission_disposition(ws_sandbox, %{
               "toolCall" => %{
                 "kind" => "edit",
                 "locations" => [%{"path" => "escape_link/pwned.txt"}]
               }
             }) == :deny

      assert AcpClientPolicy.permission_disposition(ws_sandbox, %{
               "toolCall" => %{"kind" => "edit", "locations" => [%{"path" => "broken_link"}]}
             }) == :deny

      assert AcpClientPolicy.permission_disposition(ws_sandbox, %{
               "toolCall" => %{"kind" => "execute"}
             }) == :deny

      assert AcpClientPolicy.permission_disposition(ws_sandbox, %{
               "toolCall" => %{"kind" => "edit", "locations" => [%{"path" => "sub/inside.ex"}]}
             }) == :allow
    end

    test "readOnly sandbox allows reads and denies mutations/execute when approval_policy is never",
         %{workspace: ws} do
      ro_policy =
        RuntimePolicy.new(
          runtime_mode: :full_access,
          cwd: ws,
          approval_policy: :never,
          sandbox_policy: %{type: "readOnly"}
        )

      assert AcpClientPolicy.permission_disposition(ro_policy, %{
               "toolCall" => %{"kind" => "read"}
             }) ==
               :allow

      assert AcpClientPolicy.permission_disposition(ro_policy, %{
               "toolCall" => %{"kind" => "search"}
             }) ==
               :allow

      assert AcpClientPolicy.permission_disposition(ro_policy, %{
               "toolCall" => %{"kind" => "edit", "locations" => [%{"path" => "sub/a.ex"}]}
             }) == :deny

      assert AcpClientPolicy.client_execute_disposition(ro_policy) == :deny
    end

    test "subject.type == command overrides toolCall kind to execute", %{workspace: ws} do
      policy = RuntimePolicy.new(runtime_mode: :auto_accept_edits, cwd: ws)

      assert AcpClientPolicy.permission_disposition(policy, %{
               "subject" => %{"type" => "command"},
               "toolCall" => %{"kind" => "edit", "locations" => [%{"path" => "sub/a.ex"}]}
             }) == :ask
    end
  end

  describe "mcp_tool_approval_elicitation_disposition/3" do
    test "distinguishes MCP tool approvals and honors approval policy" do
      req = %{"mode" => "form", "_meta" => %{"codex_approval_kind" => "mcp_tool_call"}}

      assert AcpClientPolicy.mcp_tool_approval_elicitation_disposition(
               RuntimePolicy.new(runtime_mode: :approval_required),
               req
             ) == :ask

      assert AcpClientPolicy.mcp_tool_approval_elicitation_disposition(
               RuntimePolicy.new(runtime_mode: :full_access),
               req
             ) == :allow

      assert AcpClientPolicy.mcp_tool_approval_elicitation_disposition(
               RuntimePolicy.new(runtime_mode: :full_access),
               %{"mode" => "form"},
               "mcp_tool_call_approval_123"
             ) == :allow

      assert AcpClientPolicy.mcp_tool_approval_elicitation_disposition(
               RuntimePolicy.new(runtime_mode: :full_access),
               %{"mode" => "form"},
               "other_request"
             ) == nil
    end
  end

  describe "Grants and select_auto_approved_permission_option_id/1" do
    test "only execute approvals grant execution, scoped by turn or session" do
      grants = Grants.new()
      refute Grants.allows_execute?(grants, "turn_1")

      # Non-execute approval never grants execute
      grants =
        Grants.record_approval(grants, %{tool_kind: "edit", scope: :session, turn_key: "turn_1"})

      refute Grants.allows_execute?(grants, "turn_1")

      # Turn-scoped execute grant only matches that turn
      grants =
        Grants.record_approval(grants, %{tool_kind: "execute", scope: :turn, turn_key: "turn_1"})

      assert Grants.allows_execute?(grants, "turn_1")
      refute Grants.allows_execute?(grants, "turn_2")
      refute Grants.allows_execute?(grants, nil)

      # Session-scoped execute grant matches every turn
      grants =
        Grants.record_approval(grants, %{
          tool_kind: "execute",
          scope: :session,
          turn_key: "turn_2"
        })

      assert Grants.allows_execute?(grants, "turn_1")
      assert Grants.allows_execute?(grants, "turn_2")
      assert Grants.allows_execute?(grants, nil)
    end

    test "select_auto_approved_permission_option_id prefers allow_once then falls back to allow_always" do
      both = [
        %{option_id: "opt_always", kind: "allow_always"},
        %{option_id: "opt_once", kind: "allow_once"},
        %{option_id: "opt_reject", kind: "reject_once"}
      ]

      only_always = [
        %{option_id: "opt_always", kind: "allow_always"},
        %{option_id: "opt_reject", kind: "reject_once"}
      ]

      only_reject = [%{option_id: "opt_reject", kind: "reject_once"}]

      assert AcpAdapter.select_auto_approved_permission_option_id(both) == "opt_once"
      assert AcpAdapter.select_auto_approved_permission_option_id(only_always) == "opt_always"
      assert AcpAdapter.select_auto_approved_permission_option_id(only_reject) == nil
    end
  end
end
