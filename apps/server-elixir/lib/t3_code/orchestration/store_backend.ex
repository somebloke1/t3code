defmodule T3Code.Orchestration.StoreBackend do
  @moduledoc """
  Behaviour for transactional orchestration storage backends backing
  `T3Code.Orchestration.Store`.

  Every backend owns the four co-committed tables of T3 Code Orchestration V2:
  1. Event log (`StoredEvent` with monotonic sequence + bounded replay window)
  2. Thread projections (`ThreadProjection` read models)
  3. Command receipts (`CommandReceipt` keyed by `command_id` for idempotency)
  4. Effect outbox (`OutboxEffect` with 4-lane scheduling, leases, retry, cancel, prune)
  """

  alias T3Code.Contracts.Domain.{
    CommandReceipt,
    OutboxEffect,
    StoredEvent,
    ThreadProjection
  }

  @type state :: term()

  @callback init(opts :: keyword()) :: {:ok, state()} | {:error, term()}

  @callback commit(state(), input :: map()) ::
              {{:ok, map()} | {:duplicate, CommandReceipt.t()} | {:error, term()}, state()}

  @callback get_projection(state(), thread_id :: String.t()) :: ThreadProjection.t() | nil
  @callback list_projections(state()) :: [ThreadProjection.t()]
  @callback get_receipt(state(), command_id :: String.t()) :: CommandReceipt.t() | nil
  @callback list_events(state(), opts :: keyword()) :: [StoredEvent.t()]

  @callback claim_next_effect(state(), worker_id :: String.t(), opts :: keyword()) ::
              {OutboxEffect.t() | nil, state()}

  @callback succeed_effect(state(), effect_id :: String.t(), worker_id :: String.t()) ::
              {boolean(), state()}

  @callback retry_effect(
              state(),
              effect_id :: String.t(),
              worker_id :: String.t(),
              error :: String.t(),
              delay_ms :: non_neg_integer()
            ) :: {boolean(), state()}

  @callback fail_effect(
              state(),
              effect_id :: String.t(),
              worker_id :: String.t(),
              error :: String.t()
            ) :: {boolean(), state()}

  @callback get_effect(state(), effect_id :: String.t()) :: OutboxEffect.t() | nil
  @callback list_effects(state(), opts :: keyword()) :: [OutboxEffect.t()]

  @callback cancel_unsettled_effects(state(), thread_id :: String.t(), opts :: keyword()) ::
              {[String.t()], state()}

  @callback prune_settled_effects(state()) :: {non_neg_integer(), state()}

  @callback close(state()) :: :ok
  @optional_callbacks close: 1
end
