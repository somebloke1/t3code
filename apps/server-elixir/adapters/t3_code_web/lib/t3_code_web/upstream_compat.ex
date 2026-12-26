defmodule T3CodeWeb.UpstreamCompat do
  @moduledoc """
  Projects Elixir Orchestration V2 state into upstream T3 Code `v0.1.17`
  HTTP and Effect RPC JSON wire schemas (`ExecutionEnvironmentDescriptor`,
  `AuthSessionState`, `ServerConfig`, `OrchestrationV2ShellHttpSnapshot`,
  `OrchestrationV2ThreadShell`, `ServerLifecycleStreamEvent`, etc.).
  """

  alias T3Code.Contracts.Domain.{AppThread, Run, RuntimeRequest, StoredEvent, ThreadProjection}
  alias T3Code.Orchestration.{Runtime, Store}
  alias T3Code.Provider.AdapterRegistry
  alias T3CodeWeb.{Auth, ProjectRegistry, WireProjection}

  @server_version "0.1.17-elixir.1"
  @orchestration_protocol_version 2

  @standard_scopes [
    "orchestration:read",
    "orchestration:operate",
    "settings:write",
    "providers:manage",
    "environment:maintain",
    "preview:operate",
    "diagnostics:read",
    "terminal:read",
    "terminal:operate",
    "source-control:write",
    "filesystem:read",
    "filesystem:write",
    "relay:read",
    "access:read",
    "access:write",
    "relay:write"
  ]

  @spec orchestration_protocol_version() :: pos_integer()
  def orchestration_protocol_version, do: @orchestration_protocol_version

  @spec server_version() :: String.t()
  def server_version, do: @server_version

  @doc """
  Builds the upstream `ExecutionEnvironmentDescriptor` served at
  `GET /.well-known/t3/environment`.
  """
  @spec environment_descriptor(map() | keyword()) :: map()
  def environment_descriptor(meta \\ %{}) do
    meta = Map.new(meta)

    %{
      environmentId: Map.get(meta, :environment_id, "env_elixir_local"),
      label: Map.get(meta, :label, "Elixir Harness"),
      platform: %{
        os: detect_os(),
        arch: detect_arch()
      },
      serverVersion: @server_version,
      orchestrationProtocolVersion: @orchestration_protocol_version,
      capabilities: %{
        repositoryIdentity: false,
        freshContext: true,
        commandOutputStreaming: true,
        threadStop: true,
        wsAckWindow: 16
      }
    }
  end

  @doc """
  Builds the upstream `ServerAuthDescriptor`.
  """
  @spec auth_descriptor(map() | keyword()) :: map()
  def auth_descriptor(_meta \\ %{}) do
    %{
      policy: "loopback-browser",
      bootstrapMethods: ["one-time-token"],
      sessionMethods: ["browser-session-cookie", "bearer-access-token"],
      sessionCookieName: Auth.session_cookie_name(),
      serverUpdateScope: "environment:maintain"
    }
  end

  @doc """
  Builds the upstream `AuthSessionState` served at `GET /api/auth/session`.
  """
  @spec auth_session_state(:unauthenticated | {:authenticated, String.t()}, map() | keyword()) ::
          map()
  def auth_session_state(:unauthenticated, meta) do
    %{
      authenticated: false,
      auth: auth_descriptor(meta)
    }
  end

  def auth_session_state({:authenticated, method}, meta) do
    expires_at = DateTime.utc_now() |> DateTime.add(86_400, :second) |> DateTime.to_iso8601()

    %{
      authenticated: true,
      auth: auth_descriptor(meta),
      scopes: @standard_scopes,
      permissions: @standard_scopes,
      sessionMethod: method,
      sessionId: "sess_elixir_local",
      expiresAt: expires_at
    }
  end

  @doc """
  Returns the standard scope list granted to authenticated sessions.
  """
  @spec standard_scopes() :: [String.t()]
  def standard_scopes, do: @standard_scopes

  @doc """
  Maps registered `AdapterRegistry` instances into upstream `ServerProvider` records.
  """
  @spec providers_config(Runtime.t()) :: [map()]
  def providers_config(%Runtime{adapter_registry: registry}) do
    now = DateTime.utc_now() |> DateTime.to_iso8601()

    registry
    |> AdapterRegistry.list()
    |> Enum.sort()
    |> Enum.flat_map(fn instance_id ->
      case AdapterRegistry.get_metadata(registry, instance_id) do
        {:ok, meta} ->
          caps = meta.capabilities

          [
            %{
              instanceId: meta.instance_id,
              driver: to_string(meta.driver),
              displayName: meta.instance_id,
              enabled: meta.enabled,
              installed: true,
              version: @server_version,
              status: if(meta.enabled, do: "ready", else: "disabled"),
              auth: %{status: "authenticated"},
              checkedAt: now,
              models: [
                %{
                  slug: "default",
                  name: "Default",
                  isCustom: false,
                  isDefault: true,
                  capabilities: nil
                }
              ],
              slashCommands: [],
              skills: [],
              supportsConversationRollback: caps.checkpointing.provider_can_rollback_conversation,
              supportedRuntimeModes: [
                "approval-required",
                "auto-accept-edits",
                "auto",
                "full-access"
              ]
            }
          ]

        {:error, _} ->
          []
      end
    end)
  end

  @doc """
  Builds the upstream `ServerConfig` object.
  """
  @spec server_config(Runtime.t(), map() | keyword()) :: map()
  def server_config(%Runtime{} = runtime, meta \\ %{}) do
    meta = Map.new(meta)
    cwd = Map.get(meta, :cwd) || File.cwd!()
    providers = providers_config(runtime)

    provider_instances =
      Map.new(providers, fn p ->
        {p.instanceId, %{driver: p.driver, displayName: p.displayName, enabled: p.enabled}}
      end)

    %{
      environment: environment_descriptor(meta),
      auth: auth_descriptor(meta),
      cwd: cwd,
      keybindingsConfigPath: Path.join(cwd, "keybindings.json"),
      keybindings: [],
      issues: [],
      providers: providers,
      availableEditors: [],
      observability: %{
        logsDirectoryPath: Path.join(cwd, "logs"),
        localTracingEnabled: false,
        otlpTracesEnabled: false,
        otlpMetricsEnabled: false,
        otlpLogsEnabled: false
      },
      settings: %{
        providerInstances: provider_instances
      }
    }
  end

  @doc """
  Returns the latest durable event sequence committed in `runtime`.
  """
  @spec latest_sequence(Runtime.t()) :: non_neg_integer()
  def latest_sequence(%Runtime{store: store}) do
    case store |> Store.list_events() |> List.last() do
      %StoredEvent{sequence: seq} -> seq
      nil -> 0
    end
  end

  @doc """
  Builds an upstream `OrchestrationV2ThreadShell` from a `ThreadProjection`.
  """
  @spec thread_shell(ThreadProjection.t()) :: map()
  def thread_shell(%ThreadProjection{
        thread: %AppThread{} = thread,
        runs: runs,
        messages: messages,
        turn_items: turn_items,
        runtime_requests: runtime_requests
      }) do
    latest_run = Enum.max_by(runs || [], & &1.ordinal, fn -> nil end)

    active_run =
      (runs || [])
      |> Enum.filter(&(&1.status in [:queued, :preparing, :starting, :running, :waiting]))
      |> Enum.max_by(& &1.ordinal, fn -> nil end)

    pending_req =
      Enum.find(runtime_requests || [], fn
        %RuntimeRequest{status: :pending} -> true
        _ -> false
      end)

    latest_visible_msg =
      (messages || [])
      |> Enum.filter(&(&1.role in [:user, :assistant] and is_binary(&1.text)))
      |> List.last()

    latest_user_msg =
      (messages || [])
      |> Enum.filter(&(&1.role == :user))
      |> List.last()

    raw_lineage = thread.lineage || %{}

    lineage = %{
      parentThreadId: Map.get(raw_lineage, :parent_thread_id),
      relationshipToParent:
        raw_lineage
        |> Map.get(:relationship_to_parent)
        |> maybe_atom_string(),
      rootThreadId: Map.get(raw_lineage, :root_thread_id) || thread.id
    }

    status =
      case latest_run do
        %Run{status: s} -> Atom.to_string(s)
        nil -> "idle"
      end

    %{
      id: thread.id,
      projectId: thread.project_id,
      title: thread.title,
      providerInstanceId: thread.provider_instance_id,
      modelSelection: WireProjection.encode_value(thread.model_selection),
      runtimeMode: format_kebab(thread.runtime_mode),
      interactionMode: WireProjection.encode_value(thread.interaction_mode),
      branch: thread.branch,
      worktreePath: thread.worktree_path,
      lineage: lineage,
      forkedFrom: WireProjection.encode_value(thread.forked_from),
      activeProviderThreadId: thread.active_provider_thread_id,
      latestRunId: latest_run && latest_run.id,
      activeRunId: active_run && active_run.id,
      status: status,
      pendingRuntimeRequest:
        pending_req &&
          %{
            id: pending_req.id,
            kind: WireProjection.encode_value(pending_req.kind),
            createdAt: WireProjection.encode_value(pending_req.created_at)
          },
      latestVisibleMessage:
        latest_visible_msg &&
          %{
            id: latest_visible_msg.id,
            role: WireProjection.encode_value(latest_visible_msg.role),
            text: latest_visible_msg.text,
            updatedAt:
              WireProjection.encode_value(
                Map.get(latest_visible_msg, :updated_at) || latest_visible_msg.created_at
              )
          },
      latestUserMessageAt:
        latest_user_msg && WireProjection.encode_value(latest_user_msg.created_at),
      hasActionableProposedPlan: false,
      itemCount: length(turn_items || []),
      visibleItemCount: length(turn_items || []),
      createdAt: WireProjection.encode_value(thread.created_at),
      updatedAt: WireProjection.encode_value(thread.updated_at),
      archivedAt: WireProjection.encode_value(thread.archived_at),
      settledOverride: WireProjection.encode_value(thread.settled_override),
      settledAt: WireProjection.encode_value(thread.settled_at),
      deletedAt: WireProjection.encode_value(thread.deleted_at),
      createdBy: WireProjection.encode_value(thread.created_by || :user),
      creationSource: normalize_creation_source(thread.creation_source)
    }
  end

  @doc """
  Builds an upstream `OrchestrationV2ShellHttpSnapshot`.
  """
  @spec shell_snapshot(Runtime.t(), GenServer.server() | nil) :: map()
  def shell_snapshot(%Runtime{} = runtime, project_registry \\ nil) do
    projections =
      runtime.store
      |> Store.list_projections()
      |> Enum.reject(&(!is_nil(&1.thread.deleted_at)))
      |> Enum.sort_by(& &1.thread.id)

    {archived, active} =
      Enum.split_with(projections, fn %ThreadProjection{thread: %AppThread{archived_at: at}} ->
        not is_nil(at)
      end)

    %{
      schemaVersion: 1,
      snapshotSequence: latest_sequence(runtime),
      projects: ProjectRegistry.list(project_registry, runtime),
      threads: Enum.map(active, &thread_shell/1),
      archivedThreads: Enum.map(archived, &thread_shell/1)
    }
  end

  @doc """
  Builds an upstream `OrchestrationV2ArchivedShellSnapshot`.
  """
  @spec archived_shell_snapshot(Runtime.t(), GenServer.server() | nil) :: map()
  def archived_shell_snapshot(%Runtime{} = runtime, project_registry \\ nil) do
    snap = shell_snapshot(runtime, project_registry)

    %{
      schemaVersion: 1,
      snapshotSequence: snap.snapshotSequence,
      projects: snap.projects,
      threads: snap.archivedThreads
    }
  end

  @doc """
  Projects a `ThreadProjection` into upstream `v0.1.17`
  `OrchestrationV2ThreadProjection` wire format (`runtimeMode` kebab-case,
  `creationSource` normalized, `lineage.rootThreadId`, `visibleTurnItems`, and
  message/thread defaults).
  """
  @spec thread_projection(ThreadProjection.t()) :: map()
  def thread_projection(%ThreadProjection{thread: %AppThread{} = thread} = proj) do
    base = WireProjection.thread_projection(proj)
    raw_lineage = thread.lineage || %{}
    default_cwd = thread.worktree_path || File.cwd!()
    default_model = (thread.model_selection && thread.model_selection.model) || "default"
    default_driver = find_default_driver(proj)
    root_node_id = find_root_node_id(base.nodes)

    upstream_thread =
      base.thread
      |> Map.put("runtimeMode", format_kebab(thread.runtime_mode))
      |> Map.put("createdBy", WireProjection.encode_value(thread.created_by || :user))
      |> Map.put("creationSource", normalize_creation_source(thread.creation_source))
      |> Map.put("lineage", %{
        parentThreadId: Map.get(raw_lineage, :parent_thread_id),
        relationshipToParent:
          raw_lineage |> Map.get(:relationship_to_parent) |> maybe_atom_string(),
        rootThreadId: Map.get(raw_lineage, :root_thread_id) || thread.id
      })

    upstream_runs = Enum.map(base.runs, &normalize_run/1)
    upstream_attempts = Enum.map(base.attempts, &normalize_attempt/1)
    upstream_nodes = Enum.map(base.nodes, &normalize_node(&1, default_driver))

    upstream_sessions =
      Enum.map(base.providerSessions, &normalize_session(&1, default_cwd, default_model))

    upstream_pthreads = Enum.map(base.providerThreads, &normalize_provider_thread/1)
    upstream_pturns = Enum.map(base.providerTurns, &normalize_provider_turn(&1, default_driver))
    upstream_messages = Enum.map(base.messages, &normalize_message/1)

    upstream_items =
      base.turnItems
      |> Enum.map(&normalize_turn_item(&1, default_driver, upstream_messages))
      |> append_missing_assistant_items(thread.id, upstream_messages, upstream_runs, root_node_id)

    visible_turn_items =
      upstream_items
      |> Enum.with_index()
      |> Enum.map(fn {item, position} ->
        %{
          position: position,
          visibility: "local",
          sourceThreadId: thread.id,
          sourceItemId: Map.get(item, "id"),
          item: item
        }
      end)

    upstream_scopes =
      Enum.map(base.checkpointScopes, &normalize_checkpoint_scope(&1, default_cwd, root_node_id))

    upstream_checkpoints =
      Enum.map(base.checkpoints, &normalize_checkpoint(&1, root_node_id, upstream_runs))

    base
    |> Map.put(:thread, upstream_thread)
    |> Map.put(:runs, upstream_runs)
    |> Map.put(:attempts, upstream_attempts)
    |> Map.put(:nodes, upstream_nodes)
    |> Map.put(:providerSessions, upstream_sessions)
    |> Map.put(:providerThreads, upstream_pthreads)
    |> Map.put(:providerTurns, upstream_pturns)
    |> Map.put(:messages, upstream_messages)
    |> Map.put(:turnItems, upstream_items)
    |> Map.put(:checkpointScopes, upstream_scopes)
    |> Map.put(:checkpoints, upstream_checkpoints)
    |> Map.put(:visibleTurnItems, visible_turn_items)
  end

  defp append_missing_assistant_items(items, thread_id, messages, runs, root_node_id) do
    existing_msg_ids =
      items
      |> Enum.filter(&(Map.get(&1, "type") == "assistant_message"))
      |> MapSet.new(&Map.get(&1, "messageId"))

    extras =
      messages
      |> Enum.filter(fn msg ->
        Map.get(msg, "role") == "assistant" and
          not MapSet.member?(existing_msg_ids, Map.get(msg, "id"))
      end)
      |> Enum.with_index(length(items) + 1)
      |> Enum.map(fn {msg, ordinal} ->
        msg_id = Map.get(msg, "id")
        run_id = Map.get(msg, "runId")
        run = Enum.find(runs, &(&1["id"] == run_id))
        streaming? = Map.get(msg, "streaming") == true
        status = if streaming?, do: "running", else: "completed"
        updated_at = Map.get(msg, "updatedAt") || Map.get(msg, "createdAt")

        %{
          "id" => "itm_msg_#{msg_id}",
          "threadId" => thread_id,
          "type" => "assistant_message",
          "ordinal" => ordinal,
          "runId" => run_id,
          "nodeId" => Map.get(msg, "nodeId") || (run && run["rootNodeId"]) || root_node_id,
          "providerThreadId" => run && run["providerThreadId"],
          "providerTurnId" => nil,
          "nativeItemRef" => nil,
          "parentItemId" => nil,
          "status" => status,
          "title" => "Assistant message",
          "messageId" => msg_id,
          "text" => Map.get(msg, "text") || "",
          "streaming" => streaming?,
          "startedAt" => Map.get(msg, "createdAt"),
          "completedAt" => if(streaming?, do: nil, else: updated_at),
          "updatedAt" => updated_at
        }
      end)

    items ++ extras
  end

  defp normalize_run(run) do
    run
    |> Map.update("explicitQueue", nil, fn
      true -> true
      _ -> nil
    end)
    |> normalize_model_selection_field()
  end

  defp normalize_attempt(att) do
    case Map.get(att, "startedModes") do
      %{} = modes ->
        Map.put(
          att,
          "startedModes",
          Map.put(modes, "runtimeMode", format_kebab(Map.get(modes, "runtimeMode")))
        )

      _ ->
        att
    end
  end

  defp normalize_node(node, default_driver) do
    node
    |> Map.put_new("countsForRun", Map.get(node, "kind") == "root_turn")
    |> Map.put_new("providerThreadId", nil)
    |> Map.put_new("providerTurnId", nil)
    |> Map.put_new("runtimeRequestId", nil)
    |> Map.put_new("checkpointScopeId", nil)
    |> Map.update("nativeItemRef", nil, &normalize_provider_ref(&1, default_driver))
  end

  defp normalize_session(sess, default_cwd, default_model) do
    status = if Map.get(sess, "status") == "closed", do: "stopped", else: Map.get(sess, "status")

    caps =
      case Map.get(sess, "capabilities") do
        %{"identity" => %{} = identity} = c ->
          mapped_id = Map.new(identity, fn {k, v} -> {k, map_ref_strength(v)} end)
          Map.put(c, "identity", mapped_id)

        other ->
          other
      end

    sess
    |> Map.put("status", status)
    |> Map.put("capabilities", caps)
    |> Map.put_new("cwd", default_cwd)
    |> Map.put_new("model", default_model)
    |> Map.put_new("createdAt", Map.get(sess, "startedAt") || Map.get(sess, "updatedAt"))
    |> drop_if_nil("startupPhase")
    |> drop_if_nil("startupPhaseThreadId")
  end

  defp normalize_provider_thread(pt) do
    driver = Map.get(pt, "driver") || "codex"

    pt
    |> Map.put_new("ownerNodeId", nil)
    |> Map.put_new("nativeConversationHeadRef", nil)
    |> Map.update("nativeThreadRef", nil, &normalize_provider_ref(&1, driver))
  end

  defp normalize_provider_turn(turn, default_driver) do
    turn
    |> Map.update("promptDropped", nil, fn
      true -> true
      _ -> nil
    end)
    |> Map.update("nativeThreadRef", nil, &normalize_provider_ref(&1, default_driver))
    |> Map.update("nativeTurnRef", nil, &normalize_provider_ref(&1, default_driver))
  end

  defp normalize_message(msg) do
    msg
    |> Map.put("createdBy", Map.get(msg, "createdBy") || "user")
    |> Map.put("creationSource", normalize_creation_source(Map.get(msg, "creationSource")))
    |> Map.put_new("attachments", [])
    |> Map.update("followsThreadSelection", nil, fn
      true -> true
      _ -> nil
    end)
  end

  defp normalize_turn_item(item, default_driver, messages) do
    payload = Map.get(item, "payload") || %{}

    base =
      item
      |> Map.delete("payload")
      |> Map.update("nativeItemRef", nil, &normalize_provider_ref(&1, default_driver))

    case Map.get(item, "type") do
      "user_message" ->
        msg_id = Map.get(payload, "messageId") || find_msg_id(messages, item["runId"], "user")
        text = Map.get(payload, "text") || ""

        base
        |> Map.put("createdBy", "user")
        |> Map.put("creationSource", "web")
        |> Map.put("messageId", msg_id || item["id"])
        |> Map.put("freshContext", false)
        |> Map.put("inputIntent", Map.get(payload, "intent") || "turn_start")
        |> Map.put("text", text)
        |> Map.put("attachments", [])

      "reasoning" ->
        base
        |> Map.put("text", Map.get(payload, "text") || "")
        |> Map.put("streaming", item["status"] in ["pending", "starting", "running", "waiting"])

      "command_execution" ->
        base
        |> Map.put("input", Map.get(payload, "command") || Map.get(payload, "input") || "")
        |> maybe_put_map("output", Map.get(payload, "output"))
        |> maybe_put_map("exitCode", Map.get(payload, "exitCode"))

      "assistant_message" ->
        msg_id =
          Map.get(payload, "messageId") || find_msg_id(messages, item["runId"], "assistant")

        base
        |> Map.put("messageId", msg_id || item["id"])
        |> Map.put("text", Map.get(payload, "text") || "")
        |> Map.put("streaming", item["status"] in ["pending", "starting", "running", "waiting"])

      _ ->
        Map.merge(payload, base)
    end
  end

  defp normalize_checkpoint_scope(scope, default_cwd, root_node_id) do
    scope
    |> Map.put_new("runId", nil)
    |> Map.put_new("nodeId", root_node_id || scope["id"])
    |> Map.put_new("parentScopeId", nil)
    |> Map.put_new("providerThreadId", nil)
    |> Map.put_new("kind", "root_run")
    |> Map.put_new("ordinalWithinParent", 0)
    |> Map.put_new("advancesAppRunCount", true)
    |> Map.put_new("cwd", Map.get(scope, "workspaceRoot") || default_cwd)
    |> Map.delete("workspaceRoot")
  end

  defp normalize_checkpoint(cp, root_node_id, runs) do
    run_id = Map.get(cp, "runId")
    run = Enum.find(runs, &(&1["id"] == run_id))

    cp
    |> Map.put_new("nodeId", (run && run["rootNodeId"]) || root_node_id || cp["id"])
    |> Map.put_new("parentCheckpointId", nil)
    |> Map.put_new("ordinalWithinScope", (run && run["ordinal"]) || 0)
    |> Map.put_new("appRunOrdinal", run && run["ordinal"])
    |> Map.put_new("ref", Map.get(cp, "gitRef") || cp["id"])
    |> Map.put_new("status", "ready")
    |> Map.put_new("files", Map.get(cp, "filesChanged") || [])
    |> Map.delete("gitRef")
    |> Map.delete("filesChanged")
    |> Map.delete("treeSha")
  end

  defp normalize_provider_ref(nil, _driver), do: nil

  defp normalize_provider_ref(%{} = ref, default_driver) do
    ref
    |> Map.put_new("driver", default_driver)
    |> Map.update("strength", "weak", &map_ref_strength/1)
  end

  defp map_ref_strength("stable"), do: "strong"
  defp map_ref_strength("ephemeral"), do: "weak"
  defp map_ref_strength("strong"), do: "strong"
  defp map_ref_strength("weak"), do: "weak"
  defp map_ref_strength("none"), do: "none"
  defp map_ref_strength(_), do: "weak"

  defp drop_if_nil(map, key) do
    if is_nil(Map.get(map, key)), do: Map.delete(map, key), else: map
  end

  defp normalize_model_selection_field(%{"modelSelection" => %{} = ms} = map) do
    cleaned =
      case Map.get(ms, "options") do
        %{} = opts when map_size(opts) == 0 -> Map.delete(ms, "options")
        _ -> ms
      end

    Map.put(map, "modelSelection", cleaned)
  end

  defp normalize_model_selection_field(map), do: map

  defp find_default_driver(%ThreadProjection{provider_threads: [pt | _]}),
    do: to_string(pt.driver)

  defp find_default_driver(%ThreadProjection{provider_sessions: [ps | _]}),
    do: to_string(ps.driver)

  defp find_default_driver(_), do: "codex"

  defp find_root_node_id(nodes) do
    case Enum.find(nodes, &(&1["kind"] == "root_turn")) || List.first(nodes) do
      %{"id" => id} -> id
      _ -> nil
    end
  end

  defp find_msg_id(messages, run_id, role) do
    case Enum.find(messages, &(&1["runId"] == run_id and &1["role"] == role)) do
      %{"id" => id} -> id
      _ -> nil
    end
  end

  defp maybe_put_map(map, _k, nil), do: map
  defp maybe_put_map(map, k, v), do: Map.put(map, k, v)

  @doc """
  Builds an upstream `OrchestrationV2ThreadDetailSnapshot`.
  """
  @spec thread_detail_snapshot(Runtime.t(), String.t()) :: {:ok, map()} | :not_found
  def thread_detail_snapshot(%Runtime{} = runtime, thread_id) do
    case Runtime.get_projection(runtime, thread_id) do
      %ThreadProjection{} = proj ->
        {:ok,
         %{
           snapshotSequence: latest_sequence(runtime),
           projection: thread_projection(proj)
         }}

      nil ->
        :not_found
    end
  end

  @doc """
  Builds an upstream `OrchestrationV2ThreadBoundedSnapshot`.
  """
  @spec thread_bounded_snapshot(Runtime.t(), String.t()) :: {:ok, map()} | :not_found
  def thread_bounded_snapshot(%Runtime{} = runtime, thread_id) do
    case Runtime.get_projection(runtime, thread_id) do
      %ThreadProjection{} = proj ->
        latest_ordinal =
          case Enum.max_by(proj.runs || [], & &1.ordinal, fn -> nil end) do
            %Run{ordinal: ord} -> ord
            nil -> nil
          end

        {:ok,
         %{
           snapshotSequence: latest_sequence(runtime),
           projection: thread_projection(proj),
           historyCursor: nil,
           hasMoreHistory: false,
           latestLocalTurnOrdinal: latest_ordinal
         }}

      nil ->
        :not_found
    end
  end

  @doc """
  Builds the initial upstream `ServerLifecycleStreamEvent` welcome + ready sequence.
  """
  @spec lifecycle_welcome_and_ready(map() | keyword()) :: [map()]
  def lifecycle_welcome_and_ready(meta \\ %{}) do
    meta = Map.new(meta)
    env = environment_descriptor(meta)
    cwd = Map.get(meta, :cwd) || File.cwd!()
    now = DateTime.utc_now() |> DateTime.to_iso8601()

    [
      %{
        version: 1,
        sequence: 1,
        type: "welcome",
        payload: %{
          environment: env,
          cwd: cwd,
          projectName: Path.basename(cwd),
          bootstrapStatus: "complete"
        }
      },
      %{
        version: 1,
        sequence: 2,
        type: "ready",
        payload: %{
          at: now,
          environment: env
        }
      }
    ]
  end

  @doc """
  Builds the initial upstream `AuthAccessStreamSnapshotEvent`.
  """
  @spec auth_access_snapshot() :: map()
  def auth_access_snapshot do
    %{
      version: 1,
      revision: 0,
      type: "snapshot",
      payload: %{
        pairingLinks: [],
        clientSessions: []
      }
    }
  end

  @doc """
  Converts a committed `StoredEvent` into an upstream `OrchestrationV2ShellStreamItem`.
  """
  @spec shell_stream_event(StoredEvent.t(), Runtime.t()) :: map()
  def shell_stream_event(
        %StoredEvent{sequence: seq, event: %{type: :"thread.deleted", thread_id: tid}},
        _runtime
      ) do
    %{kind: "thread.deleted", sequence: seq, threadId: tid}
  end

  def shell_stream_event(
        %StoredEvent{sequence: seq, event: %{thread_id: tid}},
        %Runtime{} = runtime
      )
      when is_binary(tid) do
    case Runtime.get_projection(runtime, tid) do
      %ThreadProjection{thread: %{deleted_at: deleted_at}} when not is_nil(deleted_at) ->
        %{kind: "thread.deleted", sequence: seq, threadId: tid}

      %ThreadProjection{} = proj ->
        location = if is_nil(proj.thread.archived_at), do: "active", else: "archive"
        %{kind: "thread.updated", sequence: seq, location: location, thread: thread_shell(proj)}

      nil ->
        %{kind: "cursor", sequence: seq}
    end
  end

  def shell_stream_event(%StoredEvent{sequence: seq}, _runtime) do
    %{kind: "cursor", sequence: seq}
  end

  @doc """
  Converts a `CommandOutputHub` frame into an upstream `OrchestrationV2CommandOutputFrame`.
  """
  @spec command_output_frame_to_upstream(map(), String.t()) :: map()
  def command_output_frame_to_upstream(frame, kind \\ "append") do
    %{
      kind: kind,
      text: Map.get(frame, :chunk, ""),
      truncated: false,
      running: not (Map.get(frame, :done, false) == true)
    }
  end

  defp maybe_atom_string(nil), do: nil
  defp maybe_atom_string(atom) when is_atom(atom), do: Atom.to_string(atom)
  defp maybe_atom_string(other), do: other

  defp format_kebab(nil), do: nil

  defp format_kebab(atom) when is_atom(atom) do
    atom |> Atom.to_string() |> String.replace("_", "-")
  end

  defp format_kebab(str) when is_binary(str), do: String.replace(str, "_", "-")

  defp normalize_creation_source(src) when src in [:web, :mobile, :mcp, :provider, :server],
    do: Atom.to_string(src)

  defp normalize_creation_source(src) when src in ["web", "mobile", "mcp", "provider", "server"],
    do: src

  defp normalize_creation_source(_), do: "web"

  defp detect_os do
    case :os.type() do
      {:unix, :linux} -> "linux"
      {:unix, :darwin} -> "darwin"
      {:win32, _} -> "windows"
      _ -> "unknown"
    end
  end

  defp detect_arch do
    arch = :erlang.system_info(:system_architecture) |> List.to_string()

    cond do
      String.contains?(arch, "aarch64") or String.contains?(arch, "arm64") -> "arm64"
      String.contains?(arch, "x86_64") or String.contains?(arch, "amd64") -> "x64"
      true -> "other"
    end
  end
end
