defmodule T3Code.Contracts.RuntimePolicy do
  @moduledoc """
  Runtime permission policy, interaction mode, model selection, and redacted
  workspace environment handling mirroring `providerPolicy.ts`, `modelSelection.ts`,
  and `ProviderAdapterRuntimePolicy` in T3 Code v0.1.17.
  """

  @type runtime_mode :: :approval_required | :auto_accept_edits | :auto | :full_access
  @type interaction_mode :: :default | :plan
  @type approval_decision :: :accept | :accept_for_session | :accept_always | :decline | :cancel
  @type request_kind ::
          :command
          | :file_read
          | :file_change
          | :mcp_elicitation
          | :permission
          | :dynamic_tool_call
          | :user_input
          | :auth_refresh

  @default_runtime_mode :full_access
  @default_interaction_mode :default
  @default_model_sentinel "Default"

  @runtime_mode_rank %{
    approval_required: 0,
    auto_accept_edits: 1,
    auto: 2,
    full_access: 3
  }

  @runtime_mode_wire %{
    approval_required: "approval-required",
    auto_accept_edits: "auto-accept-edits",
    auto: "auto",
    full_access: "full-access"
  }

  @wire_to_runtime_mode Map.new(@runtime_mode_wire, fn {k, v} -> {v, k} end)

  @approval_decisions [:accept, :accept_for_session, :accept_always, :decline, :cancel]
  @interaction_modes [:default, :plan]

  defmodule Redacted do
    @moduledoc "Wrapper preventing secret workspace env vars from leaking into logs or `inspect/1`."
    @enforce_keys [:value]
    defstruct [:value]

    @type t :: %__MODULE__{value: String.t()}

    @spec new(String.t()) :: t()
    def new(value) when is_binary(value), do: %__MODULE__{value: value}

    @spec reveal(t()) :: String.t()
    def reveal(%__MODULE__{value: value}), do: value

    defimpl Inspect do
      def inspect(_redacted, _opts), do: "#T3Code.Redacted<***>"
    end
  end

  defmodule ModelSelection do
    @moduledoc """
    Provider instance + model + optional provider option selections.
    Mirrors `ModelSelection` in `@t3tools/contracts`.
    """
    @enforce_keys [:instance_id, :model]
    defstruct [:instance_id, :model, options: %{}]

    @type t :: %__MODULE__{
            instance_id: String.t(),
            model: String.t(),
            options: map()
          }

    @spec new(String.t(), String.t(), map()) :: t()
    def new(instance_id, model, options \\ %{})
        when is_binary(instance_id) and is_binary(model) and is_map(options) do
      %__MODULE__{instance_id: instance_id, model: String.trim(model), options: options}
    end

    @doc """
    In T3 Code (`03_providers.md`), `"Default"` is a UI sentinel, never a model ID to send to a provider.
    Returns `nil` when the model is the `"Default"` sentinel, or the model string otherwise.
    """
    @spec provider_model_id(t()) :: String.t() | nil
    def provider_model_id(%__MODULE__{model: "Default"}), do: nil
    def provider_model_id(%__MODULE__{model: ""}), do: nil
    def provider_model_id(%__MODULE__{model: model}), do: model

    @spec equal?(t(), t()) :: boolean()
    def equal?(%__MODULE__{} = a, %__MODULE__{} = b) do
      a.instance_id == b.instance_id and a.model == b.model and a.options == b.options
    end
  end

  defmodule Workspace do
    @moduledoc "Multi-folder workspace roots besides `cwd`."
    defstruct folders: [], extra_roots: []

    @type folder :: %{name: String.t(), path: String.t(), is_git_repository: boolean()}
    @type t :: %__MODULE__{folders: [folder()], extra_roots: [String.t()]}
  end

  defstruct runtime_mode: @default_runtime_mode,
            interaction_mode: @default_interaction_mode,
            cwd: nil,
            approval_policy: nil,
            sandbox_policy: nil,
            max_runtime_mode: nil,
            workspace: nil,
            environment: %{}

  @type t :: %__MODULE__{
          runtime_mode: runtime_mode(),
          interaction_mode: interaction_mode(),
          cwd: String.t() | nil,
          approval_policy: term(),
          sandbox_policy: term(),
          max_runtime_mode: runtime_mode() | nil,
          workspace: Workspace.t() | nil,
          environment: %{optional(String.t()) => Redacted.t()}
        }

  @spec default_runtime_mode() :: runtime_mode()
  def default_runtime_mode, do: @default_runtime_mode

  @spec default_interaction_mode() :: interaction_mode()
  def default_interaction_mode, do: @default_interaction_mode

  @spec default_model_sentinel() :: String.t()
  def default_model_sentinel, do: @default_model_sentinel

  @spec valid_runtime_mode?(term()) :: boolean()
  def valid_runtime_mode?(mode), do: Map.has_key?(@runtime_mode_rank, mode)

  @spec valid_interaction_mode?(term()) :: boolean()
  def valid_interaction_mode?(mode), do: mode in @interaction_modes

  @spec valid_approval_decision?(term()) :: boolean()
  def valid_approval_decision?(decision), do: decision in @approval_decisions

  @spec runtime_mode_to_wire(runtime_mode()) :: String.t()
  def runtime_mode_to_wire(mode), do: Map.fetch!(@runtime_mode_wire, mode)

  @spec runtime_mode_from_wire(String.t()) :: {:ok, runtime_mode()} | :error
  def runtime_mode_from_wire(wire), do: Map.fetch(@wire_to_runtime_mode, wire)

  @doc """
  Whether `mode` grants the agent more permissions than `ceiling`.
  Matches `isRuntimeModeAbove` in `packages/contracts/src/providerPolicy.ts`.
  """
  @spec runtime_mode_above?(runtime_mode(), runtime_mode() | nil) :: boolean()
  def runtime_mode_above?(_mode, nil), do: false

  def runtime_mode_above?(mode, ceiling) do
    Map.fetch!(@runtime_mode_rank, mode) > Map.fetch!(@runtime_mode_rank, ceiling)
  end

  @doc """
  Normalizes a stored runtime mode against the provider's natively offered modes.
  Unoffered stored modes fall back to `:approval_required` (Supervised), matching `03_providers.md`.
  """
  @spec resolve_offered_runtime_mode(runtime_mode(), [runtime_mode()]) :: runtime_mode()
  def resolve_offered_runtime_mode(mode, offered_modes) when is_list(offered_modes) do
    if mode in offered_modes, do: mode, else: :approval_required
  end

  @spec new(keyword() | map()) :: t()
  def new(attrs \\ []) do
    map = Map.new(attrs)
    env = map |> Map.get(:environment, %{}) |> redact_env()
    struct(__MODULE__, Map.put(map, :environment, env))
  end

  @doc """
  Returns plain string key-value environment map for handing to a spawned provider process.
  Matches `runtimePolicyEnvironment` in `ProviderAdapter.ts`.
  """
  @spec plain_environment(t() | nil) :: %{optional(String.t()) => String.t()}
  def plain_environment(nil), do: %{}

  def plain_environment(%__MODULE__{environment: env}) do
    Map.new(env, fn
      {k, %Redacted{} = r} -> {k, Redacted.reveal(r)}
      {k, v} when is_binary(v) -> {k, v}
    end)
  end

  @doc """
  Deterministic SHA-256 fingerprint of workspace environment variables without holding secret values.
  Matches `runtimePolicyEnvironmentKey` in `ProviderAdapter.ts`.
  """
  @spec environment_key(t() | nil) :: String.t()
  def environment_key(policy) do
    policy
    |> plain_environment()
    |> Enum.sort_by(fn {name, _} -> name end)
    |> Enum.map(fn {name, value} ->
      [name, :crypto.hash(:sha256, value) |> Base.encode16(case: :lower)]
    end)
    |> JSON.encode!()
  end

  defp redact_env(env) when is_map(env) do
    Map.new(env, fn
      {k, %Redacted{} = r} -> {to_string(k), r}
      {k, v} -> {to_string(k), Redacted.new(to_string(v))}
    end)
  end
end
