defmodule T3Code.Provider.AcpClientPolicy do
  @moduledoc """
  Client-side ACP runtime permission policy, symlink-safe workspace containment,
  and session/turn execute approval grants mirroring
  `packages/provider-acp/src/server/clientPolicy.ts` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.RuntimePolicy

  @type disposition :: :allow | :ask | :deny
  @type changed_paths :: [String.t()] | :unknown

  @max_changed_paths 256
  @max_symlink_depth 40
  @raw_input_path_keys ["path", "filePath", "file_path"]
  @read_kinds ["read", "search", "think"]
  @mutation_kinds ["edit", "delete", "move"]

  defmodule Grants do
    @moduledoc """
    Tracks user-approved `execute` grants for the current turn or accepted session.
    Mirrors `makeAcpClientPolicyGrants` in `packages/provider-acp/src/server/clientPolicy.ts`.
    """

    defstruct session_execute: false, turn_execute: nil

    @type t :: %__MODULE__{
            session_execute: boolean(),
            turn_execute: String.t() | nil
          }

    @spec new() :: t()
    def new, do: %__MODULE__{}

    @doc """
    Records an approved permission request. Only `tool_kind == "execute"` grants
    command execution; other tool kinds never open terminals.
    """
    @spec record_approval(t(), %{
            required(:tool_kind) => String.t() | nil,
            required(:scope) => :session | :turn,
            required(:turn_key) => String.t() | nil
          }) :: t()
    def record_approval(%__MODULE__{} = grants, %{tool_kind: "execute", scope: :session}) do
      %{grants | session_execute: true}
    end

    def record_approval(%__MODULE__{} = grants, %{
          tool_kind: "execute",
          scope: :turn,
          turn_key: turn_key
        })
        when is_binary(turn_key) do
      %{grants | turn_execute: turn_key}
    end

    def record_approval(%__MODULE__{} = grants, _input), do: grants

    @spec allows_execute?(t(), String.t() | nil) :: boolean()
    def allows_execute?(%__MODULE__{session_execute: true}, _turn_key), do: true

    def allows_execute?(%__MODULE__{turn_execute: turn_execute}, turn_key)
        when is_binary(turn_key) and turn_execute == turn_key,
        do: true

    def allows_execute?(%__MODULE__{}, _turn_key), do: false
  end

  @doc """
  Merges two changed-path sets; `:unknown` stays `:unknown`, and exceeding
  #{@max_changed_paths} distinct paths collapses to `:unknown`.
  """
  @spec merge_changed_paths(changed_paths() | nil, changed_paths() | nil) :: changed_paths()
  def merge_changed_paths(:unknown, _right), do: :unknown
  def merge_changed_paths(_left, :unknown), do: :unknown
  def merge_changed_paths(nil, nil), do: []
  def merge_changed_paths([], nil), do: []
  def merge_changed_paths(nil, right) when is_list(right), do: right
  def merge_changed_paths([], right) when is_list(right), do: right
  def merge_changed_paths(left, nil) when is_list(left), do: left
  def merge_changed_paths(left, []) when is_list(left), do: left

  def merge_changed_paths(left, right) when is_list(left) and is_list(right) do
    merged = Enum.uniq(left ++ right)
    if length(merged) > @max_changed_paths, do: :unknown, else: merged
  end

  @doc """
  Extracts every file path changed by an ACP tool call from `locations`,
  `content` (diff entries), and `rawInput` path keys (`path`, `filePath`,
  `file_path`), returning `:unknown` whenever any part is unreadable or uses an
  unknown content/diff operation.
  """
  @spec changed_paths_of_tool_call(map() | nil) :: changed_paths()
  def changed_paths_of_tool_call(nil), do: []

  def changed_paths_of_tool_call(tool_call) when is_map(tool_call) do
    locations = get_field(tool_call, "locations", :locations)
    content = get_field(tool_call, "content", :content)
    raw_input = get_field(tool_call, "rawInput", :raw_input)

    acc = {MapSet.new(), true}
    acc = collect_locations(locations, acc)
    acc = collect_content(content, acc)
    {paths, complete?} = collect_raw_input(raw_input, acc)

    if complete? and MapSet.size(paths) <= @max_changed_paths do
      MapSet.to_list(paths)
    else
      :unknown
    end
  end

  def changed_paths_of_tool_call(_), do: :unknown

  @doc """
  Evaluates the client-side permission disposition (`:allow`, `:ask`, or `:deny`)
  for an ACP `session/request_permission` request under `runtime_policy`.
  """
  @spec permission_disposition(RuntimePolicy.t() | map(), map()) :: disposition()
  def permission_disposition(runtime_policy, request) when is_map(request) do
    subject = get_field(request, "subject", :subject)
    tool_call = get_field(request, "toolCall", :tool_call) || %{}

    kind =
      if is_map(subject) and get_field(subject, "type", :type) == "command" do
        "execute"
      else
        get_field(tool_call, "kind", :kind)
      end

    changed_paths =
      case Map.get(request, :tracked_changed_paths) do
        nil -> changed_paths_of_tool_call(tool_call)
        tracked -> merge_changed_paths(tracked, changed_paths_of_tool_call(tool_call))
      end

    operation_disposition(runtime_policy, %{kind: kind, changed_paths: changed_paths})
  end

  @doc """
  Evaluates the disposition for a client-side command execution under `runtime_policy`.
  """
  @spec client_execute_disposition(RuntimePolicy.t() | map()) :: disposition()
  def client_execute_disposition(runtime_policy) do
    operation_disposition(runtime_policy, %{kind: "execute", changed_paths: []})
  end

  @doc """
  Evaluates an MCP tool-approval elicitation under `runtime_policy`.
  Returns `:ask`, `:allow`, or `nil` when the elicitation is not an MCP tool approval.
  """
  @spec mcp_tool_approval_elicitation_disposition(
          RuntimePolicy.t() | map(),
          map(),
          String.t() | nil
        ) :: :ask | :allow | nil
  def mcp_tool_approval_elicitation_disposition(runtime_policy, request, native_request_id \\ nil)
      when is_map(request) do
    mode = get_field(request, "mode", :mode)
    meta = get_field(request, "_meta", :_meta)

    codex_kind =
      if is_map(meta), do: get_field(meta, "codex_approval_kind", :codex_approval_kind), else: nil

    is_mcp_approval? =
      codex_kind == "mcp_tool_call" or
        (is_binary(native_request_id) and
           String.starts_with?(native_request_id, "mcp_tool_call_approval_"))

    if mode != "form" or not is_mcp_approval? do
      nil
    else
      if policy_requires_approval?(runtime_policy), do: :ask, else: :allow
    end
  end

  @doc """
  Canonicalizes existing ancestors via symlink resolution before checking containment,
  failing closed on errors (including broken symlinks or symlink loops).
  """
  @spec canonical_path_for_containment(String.t()) :: String.t() | nil
  def canonical_path_for_containment(path) when is_binary(path) and path != "" do
    do_canonical_for_containment(path, [])
  end

  def canonical_path_for_containment(_), do: nil

  @doc """
  Returns true when canonical `path` is equal to or strictly inside canonical `root`.
  """
  @spec path_within_root?(String.t(), String.t()) :: boolean()
  def path_within_root?(path, root) when is_binary(path) and is_binary(root) do
    rel = Path.relative_to(path, root)

    cond do
      path == root ->
        true

      rel == path ->
        false

      rel == "" ->
        true

      rel == ".." or String.starts_with?(rel, "../") or Path.type(rel) == :absolute ->
        false

      true ->
        true
    end
  end

  # --- Core Policy Engine ---

  defp operation_disposition(runtime_policy, %{kind: kind, changed_paths: changed_paths}) do
    tool_kind = kind || "other"

    cond do
      tool_kind in @read_kinds ->
        read_disposition(runtime_policy)

      policy_requires_approval?(runtime_policy) ->
        :ask

      true ->
        sandbox_policy = normalize_sandbox_policy(runtime_policy)
        sandbox_type = sandbox_policy && get_field(sandbox_policy, "type", :type)
        runtime_mode = policy_runtime_mode(runtime_policy)
        approval_policy = policy_approval_policy(runtime_policy)

        case normalize_sandbox_type(sandbox_type) do
          :read_only ->
            :deny

          :workspace_write ->
            if tool_kind in @mutation_kinds and
                 mutation_stays_in_workspace?(runtime_policy, sandbox_policy, changed_paths) do
              :allow
            else
              :deny
            end

          :danger_full_access ->
            :allow

          :external_sandbox ->
            :allow

          nil ->
            cond do
              runtime_mode == :approval_required ->
                :deny

              runtime_mode == :auto_accept_edits and is_nil(approval_policy) ->
                if tool_kind in @mutation_kinds and
                     mutation_stays_in_workspace?(runtime_policy, %{}, changed_paths) do
                  :allow
                else
                  :ask
                end

              true ->
                :allow
            end

          _unknown ->
            :deny
        end
    end
  end

  defp policy_requires_approval?(runtime_policy) do
    case policy_approval_policy(runtime_policy) do
      nil -> policy_runtime_mode(runtime_policy) == :approval_required
      "never" -> false
      :never -> false
      _ -> true
    end
  end

  defp read_disposition(runtime_policy) do
    sandbox_policy = normalize_sandbox_policy(runtime_policy)
    sandbox_type = sandbox_policy && get_field(sandbox_policy, "type", :type)

    case normalize_sandbox_type(sandbox_type) do
      t when t in [nil, :read_only, :workspace_write, :danger_full_access, :external_sandbox] ->
        :allow

      _ ->
        :deny
    end
  end

  defp mutation_stays_in_workspace?(_runtime_policy, _sandbox_policy, :unknown), do: false
  defp mutation_stays_in_workspace?(_runtime_policy, _sandbox_policy, []), do: false

  defp mutation_stays_in_workspace?(runtime_policy, sandbox_policy, changed_paths)
       when is_list(changed_paths) do
    raw_cwd = policy_cwd(runtime_policy)

    cwd =
      if is_binary(raw_cwd) and String.trim(raw_cwd) != "" do
        resolve_permission_path(raw_cwd, File.cwd!())
      else
        nil
      end

    cwd_roots =
      case cwd && canonical_path_for_containment(cwd) do
        nil -> []
        canonical -> [canonical]
      end

    writable_roots =
      sandbox_writable_roots(sandbox_policy) ++ policy_extra_roots(runtime_policy)

    extra_canonical_roots =
      writable_roots
      |> Enum.filter(&is_binary/1)
      |> Enum.flat_map(fn root ->
        case resolve_permission_path(root, cwd) do
          nil ->
            []

          resolved ->
            case canonical_path_for_containment(resolved) do
              nil -> []
              canonical -> [canonical]
            end
        end
      end)

    roots = cwd_roots ++ extra_canonical_roots

    if roots == [] do
      false
    else
      Enum.all?(changed_paths, fn changed_path ->
        with resolved when is_binary(resolved) <- resolve_permission_path(changed_path, cwd),
             canonical when is_binary(canonical) <- canonical_path_for_containment(resolved) do
          Enum.any?(roots, &path_within_root?(canonical, &1))
        else
          _ -> false
        end
      end)
    end
  end

  # --- Path Extraction & Validation ---

  defp collect_locations(nil, acc), do: acc

  defp collect_locations(locations, acc) when is_list(locations) do
    Enum.reduce(locations, acc, fn loc, cur ->
      path = if is_map(loc), do: get_field(loc, "path", :path), else: nil
      require_path(path, cur)
    end)
  end

  defp collect_locations(_other, {paths, _}), do: {paths, false}

  defp collect_content(nil, acc), do: acc

  defp collect_content(content, acc) when is_list(content) do
    Enum.reduce(content, acc, fn entry, {paths, _complete?} = cur ->
      cond do
        not is_map(entry) ->
          {paths, false}

        get_field(entry, "type", :type) in ["content", "terminal"] ->
          cur

        get_field(entry, "type", :type) != "diff" ->
          {paths, false}

        true ->
          collect_diff_entry(entry, cur)
      end
    end)
  end

  defp collect_content(_other, {paths, _}), do: {paths, false}

  defp collect_diff_entry(entry, acc) do
    changes = get_field(entry, "changes", :changes)
    entry_path = get_field(entry, "path", :path)

    cond do
      is_nil(changes) ->
        require_path(entry_path, acc)

      not is_list(changes) ->
        {elem(acc, 0), false}

      true ->
        acc = if is_nil(entry_path), do: acc, else: require_path(entry_path, acc)

        Enum.reduce(changes, acc, fn change, cur ->
          if not is_map(change) do
            {elem(cur, 0), false}
          else
            case get_field(change, "operation", :operation) do
              "move" ->
                cur
                |> then(&require_path(get_field(change, "oldPath", :old_path), &1))
                |> then(&require_path(get_field(change, "path", :path), &1))

              op when op in ["add", "delete", "modify", "copy"] ->
                require_path(get_field(change, "path", :path), cur)

              _unknown ->
                {elem(cur, 0), false}
            end
          end
        end)
    end
  end

  defp collect_raw_input(raw_input, acc) when is_map(raw_input) do
    Enum.reduce(@raw_input_path_keys, acc, fn key, cur ->
      atom_key = String.to_atom(key)

      value =
        cond do
          Map.has_key?(raw_input, key) -> Map.get(raw_input, key)
          Map.has_key?(raw_input, atom_key) -> Map.get(raw_input, atom_key)
          true -> nil
        end

      if is_nil(value), do: cur, else: require_path(value, cur)
    end)
  end

  defp collect_raw_input(_raw_input, acc), do: acc

  defp require_path(value, {paths, complete?}) do
    case checkable_path(value) do
      nil -> {paths, false}
      path -> {MapSet.put(paths, path), complete?}
    end
  end

  defp checkable_path(value) when not is_binary(value), do: nil

  defp checkable_path(value) do
    cond do
      String.trim(value) == "" or String.contains?(value, <<0>>) ->
        nil

      Path.type(value) == :absolute ->
        value

      String.starts_with?(value, "~") or Regex.match?(~r/^[A-Za-z][A-Za-z0-9+.-]*:/, value) ->
        nil

      String.contains?(value, "\\") ->
        nil

      true ->
        value
    end
  end

  defp resolve_permission_path(path, cwd) do
    cond do
      not is_binary(path) or String.trim(path) == "" ->
        nil

      Path.type(path) == :absolute ->
        path

      not is_binary(cwd) or String.trim(cwd) == "" ->
        nil

      String.ends_with?(cwd, "/") ->
        cwd <> path

      true ->
        cwd <> "/" <> path
    end
  end

  # --- Symlink-Aware Canonical Path Resolution ---

  defp do_canonical_for_containment(candidate, missing_suffix) do
    case resolve_realpath(candidate) do
      {:ok, real} ->
        Path.expand(Path.join([real | missing_suffix]))

      {:error, :enoent} ->
        case File.lstat(candidate) do
          {:error, :enoent} ->
            parent = Path.dirname(candidate)

            if parent == candidate do
              nil
            else
              base = Path.basename(candidate)
              do_canonical_for_containment(parent, [base | missing_suffix])
            end

          _ ->
            # Broken symlink or other lstat error: fail closed.
            nil
        end

      {:error, _other} ->
        nil
    end
  end

  defp resolve_realpath(path) do
    abs = if Path.type(path) == :absolute, do: path, else: Path.join(File.cwd!(), path)
    parts = split_raw_path(abs)
    walk_realpath("/", parts, 0)
  end

  defp walk_realpath(current, [], _depth), do: {:ok, current}

  defp walk_realpath(current, ["." | rest], depth) do
    walk_realpath(current, rest, depth)
  end

  defp walk_realpath(current, [".." | rest], depth) do
    walk_realpath(Path.dirname(current), rest, depth)
  end

  defp walk_realpath(current, [segment | rest], depth) do
    next = if current == "/", do: "/" <> segment, else: current <> "/" <> segment

    case File.lstat(next) do
      {:ok, %File.Stat{type: :symlink}} ->
        if depth >= @max_symlink_depth do
          {:error, :eloop}
        else
          case File.read_link(next) do
            {:ok, target} ->
              if Path.type(target) == :absolute do
                walk_realpath("/", split_raw_path(target) ++ rest, depth + 1)
              else
                walk_realpath(current, split_raw_path(target) ++ rest, depth + 1)
              end

            {:error, reason} ->
              {:error, reason}
          end
        end

      {:ok, _stat} ->
        walk_realpath(next, rest, depth)

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp split_raw_path(path) do
    path
    |> String.split("/", trim: true)
  end

  # --- Field Access Helpers ---

  defp policy_runtime_mode(%RuntimePolicy{runtime_mode: mode}), do: mode

  defp policy_runtime_mode(map) when is_map(map) do
    case get_field(map, "runtimeMode", :runtime_mode) do
      mode when is_atom(mode) and not is_nil(mode) ->
        mode

      wire when is_binary(wire) ->
        case RuntimePolicy.runtime_mode_from_wire(wire) do
          {:ok, mode} -> mode
          :error -> :approval_required
        end

      _ ->
        :approval_required
    end
  end

  defp policy_cwd(%RuntimePolicy{cwd: cwd}), do: cwd
  defp policy_cwd(map) when is_map(map), do: get_field(map, "cwd", :cwd)

  defp policy_approval_policy(%RuntimePolicy{approval_policy: ap}), do: ap

  defp policy_approval_policy(map) when is_map(map),
    do: get_field(map, "approvalPolicy", :approval_policy)

  defp normalize_sandbox_policy(%RuntimePolicy{sandbox_policy: sp}) when is_map(sp), do: sp
  defp normalize_sandbox_policy(%RuntimePolicy{}), do: nil

  defp normalize_sandbox_policy(map) when is_map(map) do
    case get_field(map, "sandboxPolicy", :sandbox_policy) do
      sp when is_map(sp) -> sp
      _ -> nil
    end
  end

  defp normalize_sandbox_type(nil), do: nil
  defp normalize_sandbox_type(t) when t in [:read_only, "readOnly"], do: :read_only

  defp normalize_sandbox_type(t) when t in [:workspace_write, "workspaceWrite"],
    do: :workspace_write

  defp normalize_sandbox_type(t) when t in [:danger_full_access, "dangerFullAccess"],
    do: :danger_full_access

  defp normalize_sandbox_type(t) when t in [:external_sandbox, "externalSandbox"],
    do: :external_sandbox

  defp normalize_sandbox_type(other), do: {:unknown, other}

  defp sandbox_writable_roots(sp) when is_map(sp) do
    case get_field(sp, "writableRoots", :writable_roots) do
      list when is_list(list) -> list
      _ -> []
    end
  end

  defp sandbox_writable_roots(_), do: []

  defp policy_extra_roots(%RuntimePolicy{workspace: %RuntimePolicy.Workspace{extra_roots: roots}})
       when is_list(roots),
       do: roots

  defp policy_extra_roots(%RuntimePolicy{workspace: ws}) when is_map(ws) do
    case get_field(ws, "extraRoots", :extra_roots) do
      list when is_list(list) -> list
      _ -> []
    end
  end

  defp policy_extra_roots(map) when is_map(map) do
    case get_field(map, "workspace", :workspace) do
      ws when is_map(ws) ->
        case get_field(ws, "extraRoots", :extra_roots) do
          list when is_list(list) -> list
          _ -> []
        end

      _ ->
        []
    end
  end

  defp policy_extra_roots(_), do: []

  defp get_field(map, str_key, atom_key) do
    cond do
      Map.has_key?(map, atom_key) -> Map.get(map, atom_key)
      Map.has_key?(map, str_key) -> Map.get(map, str_key)
      true -> nil
    end
  end
end
