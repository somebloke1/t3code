defmodule T3Code.Orchestration.EffectOutbox do
  @moduledoc """
  Lane routing and per-thread claim eligibility rules mirroring
  `apps/server/src/orchestration-v2/EffectOutbox.ts` in T3 Code v0.1.17.

  Key invariants:
  - Effects are partitioned into 4 worker lanes: `:control`, `:turns`, `:titles`, `:housekeeping`.
    A wedged provider turn cannot starve a Stop (`:control`) or cleanup (`:housekeeping`).
  - Within one thread, non-title effects execute strictly in FIFO `rowid` order across lanes,
    with two explicit T3 Code exceptions:
      1. `:"thread-title.generate"` serializes only with other `:"thread-title.generate"` effects
         on the same thread.
      2. A conversation-only `:"provider-thread.rollback"` (`restore_files: false`) does not wait
         behind `:"checkpoint.capture"`.
      3. `:"provider-turn.interrupt"` and `:"provider-session.detach"` may overtake a running
         `:"provider-turn.steer"` so a provider holding a steer cannot block a Stop.
  """

  alias T3Code.Contracts.Domain.OutboxEffect

  @lanes [:control, :turns, :titles, :housekeeping]

  @lane_by_type %{
    :"provider-turn.interrupt" => :control,
    :"runtime-request.respond" => :control,
    :"provider-session.detach" => :control,
    :"provider-session.apply-model-selection" => :control,
    :"provider-session.apply-thread-title" => :control,
    :"delegated-tasks.stop" => :control,
    :"provider-turn.start" => :turns,
    :"provider-turn.restart" => :turns,
    :"provider-turn.steer" => :turns,
    :"provider-runtime.continue" => :turns,
    :"thread-title.generate" => :titles,
    :"checkpoint.capture" => :housekeeping,
    :"provider-thread.rollback" => :housekeeping,
    :"scheduled-tasks.cleanup" => :housekeeping,
    :"terminal.cleanup" => :housekeeping,
    :"preview.cleanup" => :housekeeping,
    :"attachment.cleanup" => :housekeeping,
    :"thread-content.purge" => :housekeeping
  }

  @spec lanes() :: [OutboxEffect.lane()]
  def lanes, do: @lanes

  @doc """
  Maps an effect request type to its worker lane. Unknown effect types fall into
  `:housekeeping` so a downgraded server fails them cleanly instead of blocking a thread.
  """
  @spec lane_for_type(atom()) :: OutboxEffect.lane()
  def lane_for_type(type) when is_atom(type) do
    Map.get(@lane_by_type, type, :housekeeping)
  end

  @spec lane_for_request(map()) :: OutboxEffect.lane()
  def lane_for_request(%{type: type}), do: lane_for_type(type)

  @doc """
  Returns the unique list of lanes touched by a batch of effect structs.
  """
  @spec lanes_for_effects([OutboxEffect.t()]) :: [OutboxEffect.lane()]
  def lanes_for_effects(effects) do
    effects
    |> Enum.map(& &1.lane)
    |> Enum.uniq()
  end

  @doc """
  Determines whether `candidate` is currently claimable given `all_effects`, `now`,
  and claim options (`:lane`, `:exclude_restart_continuations`).
  """
  @spec claimable?(OutboxEffect.t(), [OutboxEffect.t()], DateTime.t(), keyword()) :: boolean()
  def claimable?(%OutboxEffect{} = candidate, all_effects, %DateTime{} = now, opts \\ []) do
    lane = Keyword.get(opts, :lane)
    exclude_restart = Keyword.get(opts, :exclude_restart_continuations, false)
    req_type = candidate.request.type

    candidate.status == :pending and
      (is_nil(candidate.available_at) or DateTime.compare(candidate.available_at, now) != :gt) and
      (is_nil(lane) or candidate.lane == lane) and
      not (exclude_restart and req_type == :"provider-runtime.continue") and
      not blocked_by_thread_peer?(candidate, all_effects, exclude_restart)
  end

  @doc """
  Selects the next claimable effect following T3 Code's ordering:
  `(available_at, created_at, rowid, id)`.
  """
  @spec select_next_claimable([OutboxEffect.t()], DateTime.t(), keyword()) ::
          OutboxEffect.t() | nil
  def select_next_claimable(all_effects, %DateTime{} = now, opts \\ []) do
    all_effects
    |> Enum.filter(&claimable?(&1, all_effects, now, opts))
    |> Enum.min_by(
      fn eff ->
        {
          DateTime.to_unix(eff.available_at || eff.created_at || now, :microsecond),
          DateTime.to_unix(eff.created_at || now, :microsecond),
          eff.rowid,
          eff.id
        }
      end,
      fn -> nil end
    )
  end

  defp blocked_by_thread_peer?(%OutboxEffect{} = candidate, all_effects, exclude_restart) do
    c_type = candidate.request.type
    c_is_title = c_type == :"thread-title.generate"

    Enum.any?(all_effects, fn active ->
      active.id != candidate.id and
        active.thread_id == candidate.thread_id and
        active.status in [:running, :pending] and
        prior_or_running?(active, candidate, exclude_restart) and
        same_serialization_group?(c_is_title, active.request.type == :"thread-title.generate") and
        not exempt_from_blocking?(candidate, active)
    end)
  end

  defp prior_or_running?(%OutboxEffect{status: :running}, _candidate, _exclude_restart), do: true

  defp prior_or_running?(%OutboxEffect{status: :pending} = active, candidate, exclude_restart) do
    active.rowid < candidate.rowid and
      not (exclude_restart and active.request.type == :"provider-runtime.continue")
  end

  defp same_serialization_group?(true, true), do: true
  defp same_serialization_group?(false, false), do: true
  defp same_serialization_group?(_, _), do: false

  # Conversation-only rollback touches no files and does not wait behind checkpoint capture.
  defp exempt_from_blocking?(
         %OutboxEffect{request: %{type: :"provider-thread.rollback", restore_files: false}},
         %OutboxEffect{request: %{type: :"checkpoint.capture"}}
       ),
       do: true

  # Interrupt and session detach may overtake a running steer so a wedged steer cannot block Stop.
  defp exempt_from_blocking?(
         %OutboxEffect{request: %{type: c_type}},
         %OutboxEffect{status: :running, request: %{type: :"provider-turn.steer"}}
       )
       when c_type in [:"provider-turn.interrupt", :"provider-session.detach"],
       do: true

  # Interrupt may also overtake a running provider-turn.start if the provider hasn't settled yet,
  # matching T3 Code's control lane responsiveness (early Stop gating happens inside the service).
  defp exempt_from_blocking?(
         %OutboxEffect{request: %{type: :"runtime-request.respond"}},
         %OutboxEffect{status: :running, request: %{type: c_type}}
       )
       when c_type in [:"provider-turn.start", :"provider-turn.restart"],
       do: true

  defp exempt_from_blocking?(_, _), do: false
end
