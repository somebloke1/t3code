defmodule T3Code.Contracts.Ids do
  @moduledoc """
  Identifier generation and deterministic provider-scoped derivation,
  mirroring `@t3tools/provider-core/server/IdAllocator` in T3 Code v0.1.17.

  App IDs are primary; provider native IDs are always scoped by
  driver/session/thread so two providers or instances can never collide.
  """

  @spec new(String.t()) :: String.t()
  def new(prefix) when is_binary(prefix) do
    random = :crypto.strong_rand_bytes(16) |> Base.encode16(case: :lower)
    "#{prefix}_#{random}"
  end

  @spec thread_id() :: String.t()
  def thread_id, do: new("thr")

  @spec project_id() :: String.t()
  def project_id, do: new("prj")

  @spec command_id() :: String.t()
  def command_id, do: new("cmd")

  @spec run_id() :: String.t()
  def run_id, do: new("run")

  @spec run_attempt_id() :: String.t()
  def run_attempt_id, do: new("att")

  @spec node_id() :: String.t()
  def node_id, do: new("nod")

  @spec message_id() :: String.t()
  def message_id, do: new("msg")

  @spec turn_item_id() :: String.t()
  def turn_item_id, do: new("itm")

  @spec provider_session_id() :: String.t()
  def provider_session_id, do: new("pses")

  @spec provider_thread_id() :: String.t()
  def provider_thread_id, do: new("pthr")

  @spec provider_turn_id() :: String.t()
  def provider_turn_id, do: new("ptrn")

  @spec runtime_request_id() :: String.t()
  def runtime_request_id, do: new("rreq")

  @spec plan_id() :: String.t()
  def plan_id, do: new("pln")

  @spec checkpoint_scope_id() :: String.t()
  def checkpoint_scope_id, do: new("cscp")

  @spec checkpoint_id() :: String.t()
  def checkpoint_id, do: new("chk")

  @spec context_handoff_id() :: String.t()
  def context_handoff_id, do: new("hnd")

  @spec context_transfer_id() :: String.t()
  def context_transfer_id, do: new("xfr")

  @spec effect_id() :: String.t()
  def effect_id, do: new("eff")

  @spec event_id() :: String.t()
  def event_id, do: new("evt")

  @doc """
  Deterministically derives a scoped TurnItemId from a provider driver and native item ID.
  Matches `IdAllocator.derive.turnItemFromProviderItem`.
  """
  @spec derive_turn_item_id(String.t() | atom(), String.t()) :: String.t()
  def derive_turn_item_id(driver, native_item_id) do
    derive("itm", [to_string(driver), native_item_id])
  end

  @doc """
  Deterministically derives a scoped RuntimeRequestId from driver + provider thread + native request ID.
  """
  @spec derive_runtime_request_id(String.t() | atom(), String.t(), String.t()) :: String.t()
  def derive_runtime_request_id(driver, provider_thread_id, native_request_id) do
    derive("rreq", [to_string(driver), provider_thread_id, native_request_id])
  end

  @doc """
  Deterministically derives a scoped NodeId from driver + provider thread + native ID.
  """
  @spec derive_node_id(String.t() | atom(), String.t(), String.t()) :: String.t()
  def derive_node_id(driver, provider_thread_id, native_id) do
    derive("nod", [to_string(driver), provider_thread_id, native_id])
  end

  defp derive(prefix, parts) do
    hash =
      parts
      |> Enum.join("\0")
      |> then(&:crypto.hash(:sha256, &1))
      |> Base.encode16(case: :lower)
      |> binary_part(0, 24)

    "#{prefix}_#{hash}"
  end
end
