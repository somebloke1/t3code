defmodule T3Code.Provider.SelectionTransition do
  @moduledoc """
  Model and provider selection transition planning mirroring
  `packages/provider-core/src/server/selectionTransition.ts` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.Capabilities
  alias T3Code.Contracts.RuntimePolicy.ModelSelection

  @type plan ::
          :apply_on_next_turn
          | :restart_session
          | :create_with_handoff
          | {:reject, String.t()}

  @type input :: %{
          current: ModelSelection.t(),
          target: ModelSelection.t(),
          session_capabilities: Capabilities.t()
        }

  @spec turn_scoped(input()) :: plan()
  def turn_scoped(%{
        current: %ModelSelection{instance_id: a},
        target: %ModelSelection{instance_id: b}
      })
      when a != b do
    :create_with_handoff
  end

  def turn_scoped(_input), do: :apply_on_next_turn

  @spec acp_transition(input()) :: plan()
  def acp_transition(%{
        current: %ModelSelection{instance_id: a},
        target: %ModelSelection{instance_id: b}
      })
      when a != b do
    :create_with_handoff
  end

  def acp_transition(%{
        current: %ModelSelection{model: current_model},
        target: %ModelSelection{model: target_model},
        session_capabilities: %Capabilities{
          sessions: %{supports_model_switch_in_session: false}
        }
      })
      when current_model != target_model do
    {:reject, "The active ACP session does not expose a model-switch capability."}
  end

  def acp_transition(_input), do: :apply_on_next_turn
end
