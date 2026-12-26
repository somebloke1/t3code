defmodule T3Code.Provider.ScriptedAdapterContractTest do
  use ExUnit.Case, async: true
  use T3Code.ProviderTesting.AdapterContract

  alias T3Code.Contracts.Capabilities
  alias T3Code.ProviderTesting.ScriptedAdapter

  @impl true
  def adapter_spec do
    {ScriptedAdapter,
     %{
       instance_id: "scripted-contract-1",
       driver: :scripted,
       capabilities:
         Capabilities.new(
           planning: [emits_proposed_plan: false],
           checkpointing: [provider_can_rollback_conversation: false]
         )
     }}
  end
end
