defmodule T3Code.Orchestration.EventSink do
  @moduledoc """
  Atomic event/projection/outbox commit coordinator with post-commit PubSub
  broadcast, mirroring `EventSink.ts` in T3 Code v0.1.17.

  Subscribers receive `StoredEvent` notifications via an Elixir `Registry`
  (`keys: :duplicate`) strictly AFTER the underlying `Store.commit/2` succeeds.
  """

  alias T3Code.Contracts.Domain.StoredEvent
  alias T3Code.Orchestration.{EffectOutbox, Store}

  defstruct [:store, :pubsub, :effect_notifier]

  @type t :: %__MODULE__{
          store: GenServer.server(),
          pubsub: Registry.registry(),
          effect_notifier: ([T3Code.Contracts.Domain.OutboxEffect.lane()] -> any()) | nil
        }

  @spec new(keyword()) :: t()
  def new(opts) do
    %__MODULE__{
      store: Keyword.fetch!(opts, :store),
      pubsub: Keyword.fetch!(opts, :pubsub),
      effect_notifier: Keyword.get(opts, :effect_notifier)
    }
  end

  @doc """
  Subscribes the calling process to all orchestration events (`:all`) or events
  for a single `thread_id`.
  """
  @spec subscribe(t(), :all | String.t()) :: {:ok, pid()} | {:error, term()}
  def subscribe(%__MODULE__{pubsub: pubsub}, topic \\ :all) do
    Registry.register(pubsub, topic, [])
  end

  @doc """
  Atomically writes events (and optional outbox effects + command receipt),
  broadcasts committed `StoredEvent`s post-commit, and wakes relevant effect lanes.
  """
  @spec write_with_effects(t(), map()) ::
          {:ok, map()}
          | {:duplicate, T3Code.Contracts.Domain.CommandReceipt.t()}
          | {:error, term()}
  def write_with_effects(%__MODULE__{} = sink, input) when is_map(input) do
    case Store.commit(sink.store, input) do
      {:ok, %{stored_events: stored_events, effects: effects} = result} ->
        broadcast(sink.pubsub, stored_events)
        notify_lanes(sink.effect_notifier, effects)
        {:ok, result}

      {:duplicate, _receipt} = dup ->
        dup

      {:error, _} = err ->
        err
    end
  end

  @spec write(t(), map()) ::
          {:ok, map()}
          | {:duplicate, T3Code.Contracts.Domain.CommandReceipt.t()}
          | {:error, term()}
  def write(%__MODULE__{} = sink, input) when is_map(input) do
    write_with_effects(sink, Map.put(input, :effects, []))
  end

  defp broadcast(_pubsub, []), do: :ok

  defp broadcast(pubsub, stored_events) do
    Enum.each(stored_events, fn %StoredEvent{event: %{thread_id: thread_id}} = stored ->
      Registry.dispatch(pubsub, :all, fn entries ->
        for {pid, _} <- entries, do: send(pid, {:t3_event, stored})
      end)

      Registry.dispatch(pubsub, thread_id, fn entries ->
        for {pid, _} <- entries, do: send(pid, {:t3_event, stored})
      end)
    end)
  end

  defp notify_lanes(nil, _effects), do: :ok
  defp notify_lanes(_notifier, []), do: :ok

  defp notify_lanes(notifier, effects) when is_function(notifier, 1) do
    effects
    |> EffectOutbox.lanes_for_effects()
    |> notifier.()
  end
end
