defmodule T3CodeWeb.ProjectRegistry do
  @moduledoc """
  Lightweight in-memory project registry supporting upstream v0.1.17
  `/api/projects`, `/api/projects/mutate`, and `OrchestrationV2ShellSnapshot`
  project rows without altering the zero-dependency core store.
  """

  use GenServer

  alias T3Code.Contracts.Domain.{AppThread, ThreadProjection}
  alias T3Code.Contracts.Ids
  alias T3Code.Orchestration.{Runtime, Store}

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, init_opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, init_opts, if(name, do: [name: name], else: []))
  end

  @doc """
  Lists active (non-deleted) projects, synthesizing minimal entries for any
  `project_id` referenced by threads in `runtime` that was not explicitly created.
  """
  @spec list(GenServer.server() | nil, Runtime.t()) :: [map()]
  def list(registry, %Runtime{} = runtime) do
    explicit = if registry, do: GenServer.call(registry, :all), else: %{}
    now = DateTime.utc_now() |> DateTime.to_iso8601()

    inferred =
      runtime.store
      |> Store.list_projections()
      |> Enum.reduce(%{}, fn %ThreadProjection{thread: %AppThread{} = t}, acc ->
        pid = t.project_id

        if is_binary(pid) and pid != "" and not Map.has_key?(explicit, pid) and
             not Map.has_key?(acc, pid) do
          root = non_empty(t.worktree_path) || File.cwd!()

          Map.put(acc, pid, %{
            id: pid,
            title: pid,
            workspaceRoot: root,
            defaultModelSelection: nil,
            scripts: [],
            createdAt: DateTime.to_iso8601(t.created_at),
            updatedAt: DateTime.to_iso8601(t.updated_at || t.created_at) || now,
            deletedAt: nil
          })
        else
          acc
        end
      end)

    explicit
    |> Map.values()
    |> Enum.filter(&is_nil(&1.deletedAt))
    |> Kernel.++(Map.values(inferred))
    |> Enum.sort_by(& &1.id)
  end

  @doc """
  Returns an upstream v0.1.17 `ProjectSnapshot` map.
  """
  @spec snapshot(GenServer.server() | nil, Runtime.t()) :: map()
  def snapshot(registry, %Runtime{} = runtime) do
    %{
      projects: list(registry, runtime),
      updatedAt: DateTime.utc_now() |> DateTime.to_iso8601()
    }
  end

  @doc """
  Applies an upstream `ProjectMutation` (`create`, `update`, or `delete`).
  """
  @spec mutate(GenServer.server(), map()) :: {:ok, map()} | {:error, term()}
  def mutate(registry, raw_mutation) when is_map(raw_mutation) do
    GenServer.call(registry, {:mutate, raw_mutation})
  end

  # --- GenServer Callbacks ---

  @impl true
  def init(opts) do
    initial =
      opts
      |> Keyword.get(:projects, [])
      |> Map.new(fn proj -> {proj.id, proj} end)

    {:ok, initial}
  end

  @impl true
  def handle_call(:all, _from, state) do
    {:reply, state, state}
  end

  def handle_call({:mutate, raw}, _from, state) do
    mutation_type = Map.get(raw, "type") || Map.get(raw, :type)

    case mutation_type do
      t when t in ["project.create", "create", :"project.create", :create] ->
        create_project(raw, state)

      t when t in ["project.update", "update", :"project.update", :update] ->
        update_project(raw, state)

      t when t in ["project.delete", "delete", :"project.delete", :delete] ->
        delete_project(raw, state)

      other ->
        {:reply, {:error, {:unsupported_mutation, other}}, state}
    end
  end

  defp create_project(raw, state) do
    now = DateTime.utc_now() |> DateTime.to_iso8601()
    id = non_empty(fetch_field(raw, ["id", "projectId"], :id)) || Ids.new("prj")

    workspace_root =
      non_empty(fetch_field(raw, ["workspaceRoot", "workspace_root"], :workspaceRoot))

    title =
      non_empty(fetch_field(raw, ["title"], :title)) ||
        (workspace_root && Path.basename(workspace_root)) ||
        id

    cond do
      is_nil(workspace_root) ->
        {:reply, {:error, :workspace_root_required}, state}

      Map.has_key?(state, id) and is_nil(state[id].deletedAt) ->
        {:reply, {:error, :project_already_exists}, state}

      true ->
        proj = %{
          id: id,
          title: title,
          workspaceRoot: workspace_root,
          defaultModelSelection:
            fetch_field(raw, ["defaultModelSelection"], :defaultModelSelection),
          scripts: fetch_list(raw, ["scripts"], :scripts),
          pinnedAt: fetch_field(raw, ["pinnedAt"], :pinnedAt),
          archivedAt: fetch_field(raw, ["archivedAt"], :archivedAt),
          createdAt: now,
          updatedAt: now,
          deletedAt: nil
        }

        {:reply, {:ok, proj}, Map.put(state, id, proj)}
    end
  end

  defp update_project(raw, state) do
    id = non_empty(fetch_field(raw, ["id", "projectId"], :id))

    case id && Map.get(state, id) do
      nil ->
        {:reply, {:error, :project_not_found}, state}

      %{deletedAt: deleted_at} when not is_nil(deleted_at) ->
        {:reply, {:error, :project_not_found}, state}

      proj ->
        now = DateTime.utc_now() |> DateTime.to_iso8601()

        updated =
          proj
          |> maybe_update(:title, fetch_field(raw, ["title"], :title))
          |> maybe_update(
            :workspaceRoot,
            fetch_field(raw, ["workspaceRoot", "workspace_root"], :workspaceRoot)
          )
          |> maybe_update_key(raw, ["defaultModelSelection"], :defaultModelSelection)
          |> maybe_update_key(raw, ["scripts"], :scripts)
          |> maybe_update_key(raw, ["pinnedAt"], :pinnedAt)
          |> maybe_update_key(raw, ["archivedAt"], :archivedAt)
          |> Map.put(:updatedAt, now)

        {:reply, {:ok, updated}, Map.put(state, id, updated)}
    end
  end

  defp delete_project(raw, state) do
    id = non_empty(fetch_field(raw, ["id", "projectId"], :id))

    case id && Map.get(state, id) do
      nil ->
        {:reply, {:error, :project_not_found}, state}

      proj ->
        now = DateTime.utc_now() |> DateTime.to_iso8601()
        deleted = %{proj | deletedAt: now, updatedAt: now}
        {:reply, {:ok, deleted}, Map.put(state, id, deleted)}
    end
  end

  defp fetch_field(map, string_keys, atom_key) do
    Enum.find_value(string_keys, fn k ->
      case Map.fetch(map, k) do
        {:ok, v} -> v
        :error -> nil
      end
    end) || Map.get(map, atom_key)
  end

  defp fetch_list(map, string_keys, atom_key) do
    case fetch_field(map, string_keys, atom_key) do
      list when is_list(list) -> list
      _ -> []
    end
  end

  defp maybe_update(map, _key, nil), do: map
  defp maybe_update(map, key, val), do: Map.put(map, key, val)

  defp maybe_update_key(map, raw, string_keys, atom_key) do
    found =
      Enum.find_value(string_keys, :not_present, fn k ->
        if Map.has_key?(raw, k), do: {:found, Map.get(raw, k)}, else: nil
      end)

    case found do
      {:found, val} ->
        Map.put(map, atom_key, val)

      :not_present ->
        if Map.has_key?(raw, atom_key),
          do: Map.put(map, atom_key, Map.get(raw, atom_key)),
          else: map
    end
  end

  defp non_empty(val) when is_binary(val) do
    trimmed = String.trim(val)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_empty(_), do: nil
end
