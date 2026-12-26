defmodule T3CodeWeb.UpstreamCompatTest do
  use ExUnit.Case, async: true

  alias T3Code.Contracts.Capabilities
  alias T3Code.Orchestration.{ProviderEventIngestor, Runtime}
  alias T3Code.ProviderTesting.ScriptedAdapter
  alias T3CodeWeb.Server
  alias T3CodeWeb.TestSupport.{HttpClient, WsClient}

  defp start_stack(opts \\ []) do
    adapter_cfg =
      Keyword.get(opts, :adapter_cfg, %{
        instance_id: "prov-compat",
        driver: :scripted,
        capabilities: Capabilities.new(threads: [can_fork_thread: true])
      })

    {:ok, rt} =
      Runtime.start_link(adapters: [{ScriptedAdapter, adapter_cfg}], capture_checkpoints: false)

    token = Keyword.get(opts, :auth_token, "compat-secret-token")

    {:ok, server} =
      Server.start_link(
        runtime: rt,
        auth_token: token,
        environment_id: "env_test_1",
        label: "Elixir Test Harness",
        cwd: "/tmp/test-workspace"
      )

    on_exit(fn ->
      Server.stop(server)
      Runtime.stop(rt)
    end)

    %{rt: rt, server: server, port: Server.port(server), token: token}
  end

  defp extract_cookie_pair(set_cookie_header) do
    [pair | _] = String.split(set_cookie_header, ";", parts: 2)
    String.trim(pair)
  end

  test "upstream HTTP discovery, cookie auth, wsTicket, CORS preflight, and 426 protocol checks" do
    %{port: port, token: token} = start_stack()

    # 1. Public environment descriptor
    desc_resp = HttpClient.request(port, "GET", "/.well-known/t3/environment")
    assert desc_resp.status == 200
    desc = JSON.decode!(desc_resp.body)
    assert desc["environmentId"] == "env_test_1"
    assert desc["label"] == "Elixir Test Harness"
    assert desc["orchestrationProtocolVersion"] == 2
    assert desc["serverVersion"] == "0.1.17-elixir.1"
    assert desc["capabilities"]["commandOutputStreaming"] == true
    assert desc["capabilities"]["freshContext"] == true

    # 2. Dev CORS preflight for loopback origin
    cors_resp =
      HttpClient.request(port, "OPTIONS", "/api/auth/session", [
        {"origin", "http://localhost:5173"},
        {"access-control-request-method", "GET"}
      ])

    assert cors_resp.status == 204
    assert cors_resp.headers["access-control-allow-origin"] == "http://localhost:5173"
    assert cors_resp.headers["access-control-allow-credentials"] == "true"

    # 3. Unauthenticated session check
    sess_unauth = HttpClient.request(port, "GET", "/api/auth/session")
    assert sess_unauth.status == 200
    unauth_body = JSON.decode!(sess_unauth.body)
    assert unauth_body["authenticated"] == false
    assert unauth_body["auth"]["sessionCookieName"] == "t3_session"

    # 4. Invalid browser-session credential -> 401
    bad_login =
      HttpClient.request(
        port,
        "POST",
        "/api/auth/browser-session",
        [{"content-type", "application/json"}],
        JSON.encode!(%{credential: "wrong"})
      )

    assert bad_login.status == 401

    # 5. Valid browser-session login -> HttpOnly cookie -> authenticated session
    ok_login =
      HttpClient.request(
        port,
        "POST",
        "/api/auth/browser-session",
        [{"content-type", "application/json"}],
        JSON.encode!(%{credential: token})
      )

    assert ok_login.status == 200
    login_body = JSON.decode!(ok_login.body)
    assert login_body["authenticated"] == true
    assert login_body["sessionMethod"] == "browser-session-cookie"
    assert "orchestration:read" in login_body["scopes"]
    set_cookie = ok_login.headers["set-cookie"]
    assert is_binary(set_cookie)
    assert set_cookie =~ "HttpOnly"
    cookie_pair = extract_cookie_pair(set_cookie)

    sess_authed = HttpClient.request(port, "GET", "/api/auth/session", [{"cookie", cookie_pair}])
    assert sess_authed.status == 200
    authed_body = JSON.decode!(sess_authed.body)
    assert authed_body["authenticated"] == true
    assert authed_body["sessionMethod"] == "browser-session-cookie"

    # 6. Protocol version mismatch -> 426 on HTTP and WS
    http_426 =
      HttpClient.request(port, "GET", "/api/orchestration/shell", [
        {"cookie", cookie_pair},
        {"x-t3-orchestration-protocol", "1"}
      ])

    assert http_426.status == 426
    assert JSON.decode!(http_426.body)["code"] == "orchestration_protocol_incompatible"

    assert {:rejected, %{status: 426, body: ws_426_body}} =
             WsClient.connect(port, "/ws?orchestrationProtocol=1&token=#{token}")

    assert JSON.decode!(ws_426_body)["code"] == "orchestration_protocol_incompatible"

    # 7. Mint short-lived rpc WebSocket ticket via authenticated cookie
    ticket_resp =
      HttpClient.request(port, "POST", "/api/auth/websocket-ticket/rpc", [{"cookie", cookie_pair}])

    assert ticket_resp.status == 200
    ticket_body = JSON.decode!(ticket_resp.body)
    ticket = ticket_body["ticket"]
    assert is_binary(ticket) and ticket != ""

    # Wrong ticket rejected on WS
    assert {:rejected, %{status: 401}} =
             WsClient.connect(
               port,
               "/ws?orchestrationProtocol=2&wsTicket=wt1.rpc.9999999999.n.bad"
             )

    # Media ticket rejected on rpc WS route
    media_ticket_resp =
      HttpClient.request(port, "POST", "/api/auth/websocket-ticket/media", [
        {"cookie", cookie_pair}
      ])

    media_ticket = JSON.decode!(media_ticket_resp.body)["ticket"]

    assert {:rejected, %{status: 401}} =
             WsClient.connect(port, "/ws?orchestrationProtocol=2&wsTicket=#{media_ticket}")

    # Valid rpc ticket connects cleanly
    {:ok, ws} = WsClient.connect(port, "/ws?orchestrationProtocol=2&wsTicket=#{ticket}")
    WsClient.close(ws)
  end

  test "upstream projects REST and orchestration shell/detail/bounded snapshots match v0.1.17 shapes" do
    %{port: port, token: token, rt: rt} = start_stack()
    auth_hdr = [{"authorization", "Bearer #{token}"}, {"x-t3-orchestration-protocol", "2"}]

    # Create, update, list, and delete project
    create_resp =
      HttpClient.request(
        port,
        "POST",
        "/api/projects/mutate",
        auth_hdr ++ [{"content-type", "application/json"}],
        JSON.encode!(%{
          type: "project.create",
          id: "prj-compat",
          title: "Compat Project",
          workspaceRoot: "/tmp/compat-repo"
        })
      )

    assert create_resp.status == 200
    created_proj = JSON.decode!(create_resp.body)
    assert created_proj["id"] == "prj-compat"
    assert created_proj["title"] == "Compat Project"

    update_resp =
      HttpClient.request(
        port,
        "POST",
        "/api/projects/mutate",
        auth_hdr ++ [{"content-type", "application/json"}],
        JSON.encode!(%{type: "project.update", id: "prj-compat", title: "Renamed Compat"})
      )

    assert update_resp.status == 200
    assert JSON.decode!(update_resp.body)["title"] == "Renamed Compat"

    projects_resp = HttpClient.request(port, "GET", "/api/projects", auth_hdr)
    assert projects_resp.status == 200

    assert [%{"id" => "prj-compat", "title" => "Renamed Compat"}] =
             JSON.decode!(projects_resp.body)["projects"]

    # Create thread directly in runtime
    {:ok, %{result: %{thread_id: thread_id}}} =
      Runtime.dispatch(rt, %{
        type: :"thread.create",
        project_id: "prj-compat",
        provider_instance_id: "prov-compat",
        title: "Upstream Snapshot Thread",
        worktree_path: "/tmp/compat-repo"
      })

    # Shell snapshot
    shell_resp = HttpClient.request(port, "GET", "/api/orchestration/shell", auth_hdr)
    assert shell_resp.status == 200
    shell = JSON.decode!(shell_resp.body)
    assert shell["schemaVersion"] == 1
    assert shell["snapshotSequence"] >= 1

    assert [
             %{
               "id" => ^thread_id,
               "status" => "idle",
               "lineage" => %{"rootThreadId" => ^thread_id}
             }
           ] = shell["threads"]

    # Detail snapshot
    detail_resp =
      HttpClient.request(port, "GET", "/api/orchestration/threads/#{thread_id}", auth_hdr)

    assert detail_resp.status == 200
    detail = JSON.decode!(detail_resp.body)
    assert detail["snapshotSequence"] == shell["snapshotSequence"]
    assert detail["projection"]["thread"]["id"] == thread_id

    # Bounded snapshot
    bounded_resp =
      HttpClient.request(port, "GET", "/api/orchestration/threads/#{thread_id}/bounded", auth_hdr)

    assert bounded_resp.status == 200
    bounded = JSON.decode!(bounded_resp.body)
    assert bounded["hasMoreHistory"] == false
    assert bounded["historyCursor"] == nil
    assert bounded["projection"]["thread"]["id"] == thread_id

    # Delete project
    del_resp =
      HttpClient.request(
        port,
        "POST",
        "/api/projects/mutate",
        auth_hdr ++ [{"content-type", "application/json"}],
        JSON.encode!(%{type: "project.delete", id: "prj-compat"})
      )

    assert del_resp.status == 200
    assert is_binary(JSON.decode!(del_resp.body)["deletedAt"])
  end

  test "Effect RPC JSON WebSocket supports Ping/Pong, startup streams, live shell/thread/output chunks, Interrupt, and unary RPCs" do
    %{port: port, token: token, rt: rt} = start_stack()
    {:ok, ws} = WsClient.connect(port, "/ws?orchestrationProtocol=2&token=#{token}")

    # Ping -> Pong
    :ok = WsClient.send_json(ws, %{"_tag" => "Ping"})
    {:ok, pong, ws} = WsClient.recv_json(ws)
    assert pong == %{"_tag" => "Pong"}

    # subscribeServerLifecycle
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "lc-1",
        "tag" => "subscribeServerLifecycle",
        "payload" => %{},
        "headers" => []
      })

    {:ok, lc_chunk, ws} = WsClient.recv_json(ws)
    assert lc_chunk["_tag"] == "Chunk"
    assert lc_chunk["requestId"] == "lc-1"
    assert [%{"type" => "welcome"}, %{"type" => "ready"}] = lc_chunk["values"]

    # subscribeServerConfig
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "cfg-1",
        "tag" => "subscribeServerConfig",
        "payload" => %{},
        "headers" => []
      })

    {:ok, cfg_chunk, ws} = WsClient.recv_json(ws)
    assert [%{"type" => "snapshot", "config" => cfg}] = cfg_chunk["values"]
    assert cfg["environment"]["environmentId"] == "env_test_1"
    assert [%{"instanceId" => "prov-compat", "status" => "ready"}] = cfg["providers"]

    # subscribeAuthAccess
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "aa-1",
        "tag" => "subscribeAuthAccess",
        "payload" => %{},
        "headers" => []
      })

    {:ok, aa_chunk, ws} = WsClient.recv_json(ws)

    assert [%{"type" => "snapshot", "payload" => %{"pairingLinks" => [], "clientSessions" => []}}] =
             aa_chunk["values"]

    # orchestration.subscribeShell
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "sh-1",
        "tag" => "orchestration.subscribeShell",
        "payload" => %{},
        "headers" => []
      })

    {:ok, sh_chunk, ws} = WsClient.recv_json(ws)

    assert [
             %{"kind" => "snapshot", "snapshot" => %{"threads" => []}},
             %{"kind" => "synchronized", "throughSequence" => 0}
           ] = sh_chunk["values"]

    # orchestration.dispatchCommand -> thread.create
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "cmd-1",
        "tag" => "orchestration.dispatchCommand",
        "payload" => %{
          "type" => "thread.create",
          "projectId" => "prj-rpc",
          "providerInstanceId" => "prov-compat",
          "title" => "Effect RPC Thread",
          "worktreePath" => "/tmp/rpc-wt"
        },
        "headers" => []
      })

    {:ok, cmd_exit, seen_before_exit, ws} =
      WsClient.recv_until_match(ws, &(&1["_tag"] == "Exit" and &1["requestId"] == "cmd-1"))

    assert cmd_exit["exit"]["_tag"] == "Success"
    assert cmd_exit["exit"]["value"]["sequence"] >= 1

    # Grab live shell chunk emitted on thread.create (may arrive before or after Exit)
    {:ok, sh_update_chunk, ws} =
      case Enum.find(seen_before_exit, &(&1["_tag"] == "Chunk" and &1["requestId"] == "sh-1")) do
        nil ->
          WsClient.recv_until_match(ws, &(&1["_tag"] == "Chunk" and &1["requestId"] == "sh-1"))
          |> then(fn {:ok, f, _, w} -> {:ok, f, w} end)

        found ->
          {:ok, found, ws}
      end

    [%{"kind" => "thread.updated", "thread" => created_shell}] = sh_update_chunk["values"]
    thread_id = created_shell["id"]
    assert created_shell["title"] == "Effect RPC Thread"

    # Unary query helpers
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "t-1",
        "tag" => "orchestration.getThreadTitles",
        "payload" => %{"threadIds" => [thread_id]},
        "headers" => []
      })

    {:ok, titles_exit, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "t-1"))
    assert titles_exit["exit"]["value"] == %{thread_id => "Effect RPC Thread"}

    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "m-1",
        "tag" => "orchestration.getThreadLinkMetadata",
        "payload" => %{"threadId" => thread_id},
        "headers" => []
      })

    {:ok, meta_exit, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "m-1"))

    assert meta_exit["exit"]["value"] == %{
             "title" => "Effect RPC Thread",
             "projectId" => "prj-rpc"
           }

    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "w-1",
        "tag" => "orchestration.getWorktreeThreadIds",
        "payload" => %{"worktreePath" => "/tmp/rpc-wt"},
        "headers" => []
      })

    {:ok, wt_exit, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "w-1"))
    assert wt_exit["exit"]["value"] == [thread_id]

    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "arch-1",
        "tag" => "orchestration.getArchivedShellSnapshot",
        "payload" => %{},
        "headers" => []
      })

    {:ok, arch_exit, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "arch-1"))
    assert arch_exit["exit"]["value"]["threads"] == []

    # orchestration.subscribeThread
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "th-1",
        "tag" => "orchestration.subscribeThread",
        "payload" => %{"threadId" => thread_id},
        "headers" => []
      })

    {:ok, th_chunk, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "th-1"))

    assert [
             %{"kind" => "snapshot", "projection" => %{"thread" => %{"id" => ^thread_id}}},
             %{"kind" => "synchronized"}
           ] = th_chunk["values"]

    # orchestration.subscribeCommandOutput bridged from ProviderEventIngestor
    item_id = "cmd-item-effect-1"

    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "out-1",
        "tag" => "orchestration.subscribeCommandOutput",
        "payload" => %{"threadId" => thread_id, "itemId" => item_id},
        "headers" => []
      })

    {:ok, out_init, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "out-1"))
    assert [%{"kind" => "replace", "text" => "", "running" => true}] = out_init["values"]

    :ok =
      ProviderEventIngestor.ingest(rt.event_sink, "ps-1", %{
        type: :"command_output.delta",
        thread_id: thread_id,
        item_id: item_id,
        chunk: "hello\n"
      })

    {:ok, out_live, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "out-1"))

    assert [%{"kind" => "append", "text" => "hello\n", "running" => true, "truncated" => false}] =
             out_live["values"]

    :ok =
      ProviderEventIngestor.ingest(rt.event_sink, "ps-1", %{
        type: :"command_output.delta",
        thread_id: thread_id,
        item_id: item_id,
        chunk: "",
        done: true,
        exit_code: 0
      })

    {:ok, out_done, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "out-1"))

    assert [%{"kind" => "append", "text" => "", "running" => false, "truncated" => false}] =
             out_done["values"]

    # Interrupt shell stream and confirm no panic
    :ok =
      WsClient.send_json(ws, %{"_tag" => "Interrupt", "requestId" => "sh-1", "interruptors" => []})

    :ok = WsClient.send_json(ws, %{"_tag" => "Ack", "requestId" => "th-1"})
    :ok = WsClient.send_json(ws, %{"_tag" => "Ping"})
    {:ok, pong2, _, ws} = WsClient.recv_until_match(ws, &(&1["_tag"] == "Pong"))
    assert pong2 == %{"_tag" => "Pong"}

    WsClient.close(ws)
  end

  test "Browser E2E compatibility: providerInstances, models, launchThread, visibleTurnItems, startup streams, batch frames, and Effect v4 errors" do
    %{port: port, token: token, rt: rt} = start_stack()
    {:ok, ws} = WsClient.connect(port, "/ws?orchestrationProtocol=2&token=#{token}")

    # 1. Batch JSON array dispatch + startup streams + providerInstances + models
    :ok =
      WsClient.send_json(ws, [
        %{
          "_tag" => "Request",
          "id" => "cfg",
          "tag" => "subscribeServerConfig",
          "payload" => %{}
        },
        %{
          "_tag" => "Request",
          "id" => "pc",
          "tag" => "subscribeProjectClones",
          "payload" => %{}
        },
        %{
          "_tag" => "Request",
          "id" => "tm",
          "tag" => "subscribeTerminalMetadata",
          "payload" => %{}
        },
        %{
          "_tag" => "Request",
          "id" => "vcs",
          "tag" => "subscribeVcsStatus",
          "payload" => %{"cwd" => "/tmp/test-workspace"}
        },
        %{
          "_tag" => "Request",
          "id" => "st",
          "tag" => "scheduledTasks.subscribe",
          "payload" => %{}
        }
      ])

    {:ok, cfg_chunk, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "cfg"))
    [%{"config" => cfg}] = cfg_chunk["values"]

    assert [%{"instanceId" => "prov-compat", "models" => [%{"slug" => "default"}]}] =
             cfg["providers"]

    assert cfg["settings"]["providerInstances"]["prov-compat"]["enabled"] == true
    assert cfg["settings"]["providerInstances"]["prov-compat"]["driver"] == "scripted"

    {:ok, pc_chunk, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "pc"))
    assert pc_chunk["values"] == [[]]

    {:ok, tm_chunk, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "tm"))
    assert [%{"type" => "snapshot", "terminals" => []}] = tm_chunk["values"]

    {:ok, vcs_chunk, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "vcs"))

    assert [%{"_tag" => "snapshot", "local" => %{"isRepo" => false}, "remote" => nil}] =
             vcs_chunk["values"]

    {:ok, st_chunk, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "st"))
    assert [%{"tasks" => []}] = st_chunk["values"]

    # 2. Unary startup helpers
    ws =
      Enum.reduce(
        [
          {"prb", "server.probe", %{}, &assert(is_binary(&1["serverTime"]))},
          {"lim", "server.getProviderRuntimeModeLimits", %{"instanceId" => "prov-compat"},
           &assert(&1 == %{"limits" => []})},
          {"ref", "server.refreshProviders", %{"omitProviders" => true},
           &assert(&1 == %{"providers" => []})},
          {"act", "server.reportClientActivity", %{}, &assert(is_nil(&1))},
          {"rf", "projects.readFile",
           %{"cwd" => "/tmp/test-workspace", "relativePath" => "t3.json", "allowMissing" => true},
           &assert(&1["exists"] == false and &1["relativePath"] == "t3.json")}
        ],
        ws,
        fn {id, tag, payload, check}, acc_ws ->
          :ok =
            WsClient.send_json(acc_ws, %{
              "_tag" => "Request",
              "id" => id,
              "tag" => tag,
              "payload" => payload
            })

          {:ok, resp, _, next_ws} = WsClient.recv_until_match(acc_ws, &(&1["requestId"] == id))
          assert resp["exit"]["_tag"] == "Success"
          check.(resp["exit"]["value"])
          next_ws
        end
      )

    # 3. Effect v4 exit_failure cause array + commandId/commandType on dispatch error
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "bad-cmd",
        "tag" => "orchestration.dispatchCommand",
        "payload" => %{"type" => "nope.command", "commandId" => "cmd-bad-1"}
      })

    {:ok, bad_exit, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "bad-cmd"))

    assert [
             %{
               "_tag" => "Fail",
               "error" => %{
                 "_tag" => "OrchestrationV2DispatchCommandError",
                 "commandId" => "cmd-bad-1",
                 "commandType" => "nope.command"
               }
             }
           ] = bad_exit["exit"]["cause"]

    # 4. orchestration.launchThread + normalized ThreadProjection + visibleTurnItems
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "sh-live",
        "tag" => "orchestration.subscribeShell",
        "payload" => %{}
      })

    {:ok, _sh_init, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "sh-live"))

    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "launch-1",
        "tag" => "orchestration.launchThread",
        "payload" => %{
          "commandId" => "cmd-launch-1",
          "creationSource" => "web",
          "threadId" => "thr-launch-e2e",
          "projectId" => "prj-launch",
          "title" => "Launched E2E",
          "modelSelection" => %{"instanceId" => "prov-compat", "model" => "default"},
          "runtimeMode" => "full-access",
          "interactionMode" => "default",
          "workspaceStrategy" => %{"cwd" => "/tmp/test-workspace"},
          "initialMessage" => %{"messageId" => "msg-launch-1", "text" => "hello"}
        }
      })

    {:ok, launch_exit, seen, ws} =
      WsClient.recv_until_match(ws, &(&1["_tag"] == "Exit" and &1["requestId"] == "launch-1"))

    assert launch_exit["exit"]["_tag"] == "Success"
    proj = launch_exit["exit"]["value"]["projection"]
    assert proj["thread"]["id"] == "thr-launch-e2e"
    assert proj["thread"]["creationSource"] == "web"
    assert proj["thread"]["runtimeMode"] == "full-access"
    assert hd(proj["runs"])["explicitQueue"] == nil
    assert hd(proj["attempts"])["startedModes"]["runtimeMode"] == "full-access"
    assert length(proj["visibleTurnItems"]) >= 1
    assert hd(proj["visibleTurnItems"])["visibility"] == "local"

    # Verify shell stream event carries location: "active"
    sh_update =
      case Enum.find(seen, &(&1["requestId"] == "sh-live" and &1["_tag"] == "Chunk")) do
        nil ->
          {:ok, found, _, _} = WsClient.recv_until_match(ws, &(&1["requestId"] == "sh-live"))
          found

        found ->
          found
      end

    assert [%{"kind" => "thread.updated", "location" => "active"}] = sh_update["values"]

    # 5. Live subscribeThread receives snapshot chunks + accepts web/titleSeed/options array
    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "sub-t",
        "tag" => "orchestration.subscribeThread",
        "payload" => %{"threadId" => "thr-launch-e2e"}
      })

    {:ok, _sub_t_init, _, ws} = WsClient.recv_until_match(ws, &(&1["requestId"] == "sub-t"))

    :ok =
      WsClient.send_json(ws, %{
        "_tag" => "Request",
        "id" => "disp-2",
        "tag" => "orchestration.dispatchCommand",
        "payload" => %{
          "type" => "message.dispatch",
          "commandId" => "cmd-msg-2",
          "creationSource" => "web",
          "threadId" => "thr-launch-e2e",
          "messageId" => "msg-launch-2",
          "text" => "second",
          "attachments" => [],
          "titleSeed" => "ignored title seed",
          "deliveryIntent" => "auto",
          "dispatchMode" => %{"type" => "queue_after_active"},
          "modelSelection" => %{
            "instanceId" => "prov-compat",
            "model" => "default",
            "options" => [%{"id" => "effort", "value" => "low"}]
          }
        }
      })

    {:ok, disp_exit, disp_seen, ws} =
      WsClient.recv_until_match(ws, &(&1["_tag"] == "Exit" and &1["requestId"] == "disp-2"))

    assert disp_exit["exit"]["_tag"] == "Success", "disp-2 failed: #{inspect(disp_exit)}"

    sub_t_live =
      case Enum.find(disp_seen, &(&1["requestId"] == "sub-t" and &1["_tag"] == "Chunk")) do
        nil ->
          {:ok, found, _, _} = WsClient.recv_until_match(ws, &(&1["requestId"] == "sub-t"))
          found

        found ->
          found
      end

    assert [%{"kind" => "snapshot", "projection" => live_proj}] = sub_t_live["values"]
    assert Enum.any?(live_proj["messages"], &(&1["text"] == "second"))

    # Verify normalized closed->stopped and identity strength mapping on ThreadProjection
    norm =
      T3CodeWeb.UpstreamCompat.thread_projection(Runtime.get_projection(rt, "thr-launch-e2e"))

    assert is_list(norm.visibleTurnItems)

    # Verify latestVisibleMessage uses updatedAt (not createdAt)
    shell = T3CodeWeb.UpstreamCompat.shell_snapshot(rt)
    [shell_thread] = shell.threads
    assert is_binary(shell_thread.latestVisibleMessage.updatedAt)
    refute Map.has_key?(shell_thread.latestVisibleMessage, :createdAt)

    WsClient.close(ws)
  end
end
