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
              models: [],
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

    %{
      environment: environment_descriptor(meta),
      auth: auth_descriptor(meta),
      cwd: cwd,
      keybindingsConfigPath: Path.join(cwd, "keybindings.json"),
      keybindings: [],
      issues: [],
      providers: providers_config(runtime),
      availableEditors: [],
      observability: %{
        logsDirectoryPath: Path.join(cwd, "logs"),
        localTracingEnabled: false,
        otlpTracesEnabled: false,
        otlpMetricsEnabled: false,
        otlpLogsEnabled: false
      },
      settings: %{}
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
            createdAt: WireProjection.encode_value(latest_visible_msg.created_at)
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
      createdBy: WireProjection.encode_value(thread.created_by),
      creationSource: WireProjection.encode_value(thread.creation_source)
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
  Builds an upstream `OrchestrationV2ThreadDetailSnapshot`.
  """
  @spec thread_detail_snapshot(Runtime.t(), String.t()) :: {:ok, map()} | :not_found
  def thread_detail_snapshot(%Runtime{} = runtime, thread_id) do
    case Runtime.get_projection(runtime, thread_id) do
      %ThreadProjection{} = proj ->
        {:ok,
         %{
           snapshotSequence: latest_sequence(runtime),
           projection: WireProjection.thread_projection(proj)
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
           projection: WireProjection.thread_projection(proj),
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
        %{kind: "thread.updated", sequence: seq, thread: thread_shell(proj)}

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
