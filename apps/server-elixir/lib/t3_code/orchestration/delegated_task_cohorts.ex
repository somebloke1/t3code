defmodule T3Code.Orchestration.DelegatedTaskCohorts do
  @moduledoc """
  Pure, event-sourced `delegated_task.*` subagent completion cohort state machine
  and replay reducer mirroring `delegatedTaskModes.ts` and delegated-task wake
  semantics in T3 Code v0.1.17.

  Invariants:
  1. A child subagent's runtime mode is never broader than its parent's
     (`approval_required < auto_accept_edits < auto < full_access`).
     Inherited modes step down to the broadest supported mode at or below the
     parent mode; explicit unsupported or escalating requests are refused.
  2. Child terminal transitions are idempotent: re-submitting a terminal event
     for an already-settled child emits no duplicate events and never re-wakes
     the parent.
  3. Parent wake notifications are emitted deterministically according to the
     cohort's selected wake policy (`:all_settled`, `:each_completed`,
     `:first_completed`, `:on_failure_or_all_settled`, or `:manual`) and survive
     exact event-log replay without double-waking.
  """

  alias T3Code.Contracts.RuntimePolicy

  @wake_policies [
    :all_settled,
    :each_completed,
    :first_completed,
    :on_failure_or_all_settled,
    :manual
  ]

  @terminal_statuses [:completed, :failed, :cancelled, :interrupted]

  @type wake_policy ::
          :all_settled
          | :each_completed
          | :first_completed
          | :on_failure_or_all_settled
          | :manual

  @type child_status :: :pending | :running | :completed | :failed | :cancelled | :interrupted

  @type event :: %{
          required(:type) => atom(),
          required(:cohort_id) => String.t(),
          required(:occurred_at) => DateTime.t(),
          required(:payload) => map()
        }

  @type child_state :: %{
          id: String.t(),
          status: child_status(),
          runtime_mode: RuntimePolicy.runtime_mode(),
          result: term(),
          error: term(),
          started_at: DateTime.t() | nil,
          completed_at: DateTime.t() | nil
        }

  @type cohort_state :: %{
          cohort_id: String.t(),
          parent_thread_id: String.t(),
          wake_policy: wake_policy(),
          parent_runtime_mode: RuntimePolicy.runtime_mode(),
          children: %{required(String.t()) => child_state()},
          child_order: [String.t()],
          woken_reasons: MapSet.t(term()),
          wake_history: [map()],
          created_at: DateTime.t()
        }

  @type t :: %{cohorts: %{required(String.t()) => cohort_state()}}

  @spec wake_policies() :: [wake_policy()]
  def wake_policies, do: @wake_policies

  @spec terminal_statuses() :: [child_status()]
  def terminal_statuses, do: @terminal_statuses

  @doc """
  Returns an empty cohort projection state.
  """
  @spec new() :: t()
  def new, do: %{cohorts: %{}}

  @doc """
  Resolves a delegated child's effective runtime mode against its parent mode
  and optional target provider's supported runtime modes.

  Mirrors `resolveRuntimeMode` in `apps/server/src/mcp/delegatedTaskModes.ts`:
  - `requested` of `nil` or `:inherit` inherits `parent_mode`, stepping down to
    the broadest mode in `supported_modes` that is not broader than `parent_mode`.
  - Any explicit mode broader than `parent_mode` returns
    `{:error, :runtime_mode_escalation_denied}`.
  - Any explicit mode absent from non-empty `supported_modes` returns
    `{:error, {:unsupported_runtime_mode, requested}}`.
  """
  @spec resolve_child_runtime_mode(
          RuntimePolicy.runtime_mode(),
          RuntimePolicy.runtime_mode() | :inherit | nil,
          [RuntimePolicy.runtime_mode()] | nil
        ) ::
          {:ok, RuntimePolicy.runtime_mode()}
          | {:error,
             :runtime_mode_escalation_denied
             | {:unsupported_runtime_mode, term()}
             | {:invalid_runtime_mode, term()}}
  def resolve_child_runtime_mode(parent_mode, requested \\ :inherit, supported_modes \\ nil) do
    inherited? = is_nil(requested) or requested == :inherit
    resolved = if inherited?, do: parent_mode, else: requested

    cond do
      not RuntimePolicy.valid_runtime_mode?(parent_mode) ->
        {:error, {:invalid_runtime_mode, parent_mode}}

      not RuntimePolicy.valid_runtime_mode?(resolved) ->
        {:error, {:invalid_runtime_mode, resolved}}

      RuntimePolicy.runtime_mode_above?(resolved, parent_mode) ->
        {:error, :runtime_mode_escalation_denied}

      is_nil(supported_modes) or supported_modes == [] ->
        {:ok, resolved}

      resolved in supported_modes ->
        {:ok, resolved}

      not inherited? ->
        {:error, {:unsupported_runtime_mode, resolved}}

      true ->
        stepped =
          supported_modes
          |> Enum.filter(fn mode ->
            RuntimePolicy.valid_runtime_mode?(mode) and
              not RuntimePolicy.runtime_mode_above?(mode, resolved)
          end)
          |> Enum.max_by(&mode_rank/1, fn -> :approval_required end)

        {:ok, stepped}
    end
  end

  @doc """
  Pure decider emitting `delegated_task.*` events from current cohort state.
  """
  @spec decide(t(), map(), keyword() | map()) :: {:ok, [event()]} | {:error, term()}
  def decide(state, cmd, ctx \\ %{})

  def decide(%{cohorts: cohorts}, %{type: :create_cohort} = cmd, ctx) do
    now = fetch_now(ctx)
    cohort_id = Map.get(cmd, :cohort_id)
    parent_thread_id = Map.get(cmd, :parent_thread_id)
    child_ids = Map.get(cmd, :child_ids, [])
    wake_policy = Map.get(cmd, :wake_policy, :all_settled)
    parent_mode = Map.get(cmd, :parent_runtime_mode, :full_access)
    requested_mode = Map.get(cmd, :child_runtime_mode, :inherit)
    supported_modes = Map.get(cmd, :supported_runtime_modes)

    cond do
      not is_binary(cohort_id) or cohort_id == "" ->
        {:error, :invalid_cohort_id}

      Map.has_key?(cohorts, cohort_id) ->
        {:error, :cohort_already_exists}

      not is_binary(parent_thread_id) or parent_thread_id == "" ->
        {:error, :invalid_parent_thread_id}

      not is_list(child_ids) or child_ids == [] ->
        {:error, :empty_cohort}

      length(Enum.uniq(child_ids)) != length(child_ids) ->
        {:error, :duplicate_child_id}

      wake_policy not in @wake_policies ->
        {:error, {:invalid_wake_policy, wake_policy}}

      true ->
        with {:ok, child_mode} <-
               resolve_child_runtime_mode(parent_mode, requested_mode, supported_modes) do
          ev = %{
            type: :"delegated_task.cohort.created",
            cohort_id: cohort_id,
            occurred_at: now,
            payload: %{
              parent_thread_id: parent_thread_id,
              child_ids: child_ids,
              wake_policy: wake_policy,
              parent_runtime_mode: parent_mode,
              child_runtime_mode: child_mode
            }
          }

          {:ok, [ev]}
        end
    end
  end

  def decide(%{cohorts: cohorts}, %{type: :record_child_started} = cmd, ctx) do
    now = fetch_now(ctx)
    cohort_id = Map.get(cmd, :cohort_id)
    child_id = Map.get(cmd, :child_id)

    with {:ok, cohort} <- fetch_cohort(cohorts, cohort_id),
         {:ok, child} <- fetch_child(cohort, child_id) do
      cond do
        child.status == :running ->
          {:ok, []}

        child.status in @terminal_statuses ->
          {:ok, []}

        true ->
          ev = %{
            type: :"delegated_task.child.started",
            cohort_id: cohort_id,
            occurred_at: now,
            payload: %{child_id: child_id}
          }

          {:ok, [ev]}
      end
    end
  end

  def decide(%{cohorts: cohorts}, %{type: :record_child_terminal} = cmd, ctx) do
    now = fetch_now(ctx)
    cohort_id = Map.get(cmd, :cohort_id)
    child_id = Map.get(cmd, :child_id)
    status = Map.get(cmd, :status)
    result = Map.get(cmd, :result)
    error = Map.get(cmd, :error)

    with {:ok, cohort} <- fetch_cohort(cohorts, cohort_id),
         {:ok, child} <- fetch_child(cohort, child_id),
         true <- status in @terminal_statuses || {:error, {:invalid_terminal_status, status}} do
      if child.status in @terminal_statuses do
        {:ok, []}
      else
        child_ev = %{
          type: terminal_event_type(status),
          cohort_id: cohort_id,
          occurred_at: now,
          payload: %{
            child_id: child_id,
            status: status,
            result: result,
            error: error
          }
        }

        updated_cohort = apply_cohort_event(cohort, child_ev)

        wake_events =
          case maybe_wake_reason(updated_cohort, child_id, status) do
            nil ->
              []

            reason ->
              [
                %{
                  type: :"delegated_task.parent.woken",
                  cohort_id: cohort_id,
                  occurred_at: now,
                  payload: %{
                    parent_thread_id: updated_cohort.parent_thread_id,
                    wake_policy: updated_cohort.wake_policy,
                    reason: reason,
                    trigger_child_id: child_id,
                    delegatedCompletion: %{
                      cohortId: cohort_id,
                      parentThreadId: updated_cohort.parent_thread_id,
                      wakePolicy: Atom.to_string(updated_cohort.wake_policy),
                      reason: format_reason(reason),
                      triggerChildId: child_id,
                      summary: summarize_children(updated_cohort)
                    }
                  }
                }
              ]
          end

        {:ok, [child_ev | wake_events]}
      end
    end
  end

  def decide(_state, %{type: other}, _ctx), do: {:error, {:unknown_command, other}}

  @doc """
  Applies a single `delegated_task.*` event deterministically to `state`.
  """
  @spec apply_event(t(), event()) :: t()
  def apply_event(%{cohorts: cohorts} = state, %{
        type: :"delegated_task.cohort.created",
        cohort_id: cohort_id,
        occurred_at: now,
        payload: p
      }) do
    if Map.has_key?(cohorts, cohort_id) do
      state
    else
      children =
        Map.new(p.child_ids, fn cid ->
          {cid,
           %{
             id: cid,
             status: :pending,
             runtime_mode: p.child_runtime_mode,
             result: nil,
             error: nil,
             started_at: nil,
             completed_at: nil
           }}
        end)

      cohort = %{
        cohort_id: cohort_id,
        parent_thread_id: p.parent_thread_id,
        wake_policy: p.wake_policy,
        parent_runtime_mode: p.parent_runtime_mode,
        children: children,
        child_order: p.child_ids,
        woken_reasons: MapSet.new(),
        wake_history: [],
        created_at: now
      }

      %{state | cohorts: Map.put(cohorts, cohort_id, cohort)}
    end
  end

  def apply_event(%{cohorts: cohorts} = state, %{cohort_id: cohort_id} = ev) do
    case Map.get(cohorts, cohort_id) do
      nil ->
        state

      cohort ->
        %{state | cohorts: Map.put(cohorts, cohort_id, apply_cohort_event(cohort, ev))}
    end
  end

  @doc """
  Deterministically rebuilds cohort state from an ordered list of events.
  """
  @spec replay([event()]) :: t()
  def replay(events) when is_list(events) do
    Enum.reduce(events, new(), &apply_event(&2, &1))
  end

  @doc """
  Returns the current state for `cohort_id`, or `nil` if absent.
  """
  @spec get_cohort(t(), String.t()) :: cohort_state() | nil
  def get_cohort(%{cohorts: cohorts}, cohort_id), do: Map.get(cohorts, cohort_id)

  @doc """
  Returns whether every child in `cohort` has reached a terminal state.
  """
  @spec all_settled?(cohort_state()) :: boolean()
  def all_settled?(%{children: children}) do
    Enum.all?(Map.values(children), &(&1.status in @terminal_statuses))
  end

  # --- Internal Helpers ---

  defp apply_cohort_event(cohort, %{
         type: :"delegated_task.child.started",
         occurred_at: now,
         payload: %{child_id: child_id}
       }) do
    case Map.get(cohort.children, child_id) do
      %{status: :pending} = child ->
        updated = %{child | status: :running, started_at: now}
        %{cohort | children: Map.put(cohort.children, child_id, updated)}

      _ ->
        cohort
    end
  end

  defp apply_cohort_event(cohort, %{
         type: type,
         occurred_at: now,
         payload: %{child_id: child_id, status: status} = p
       })
       when type in [
              :"delegated_task.child.completed",
              :"delegated_task.child.failed",
              :"delegated_task.child.cancelled",
              :"delegated_task.child.interrupted"
            ] do
    case Map.get(cohort.children, child_id) do
      nil ->
        cohort

      %{status: current} when current in @terminal_statuses ->
        cohort

      child ->
        updated = %{
          child
          | status: status,
            result: Map.get(p, :result),
            error: Map.get(p, :error),
            completed_at: now
        }

        %{cohort | children: Map.put(cohort.children, child_id, updated)}
    end
  end

  defp apply_cohort_event(cohort, %{
         type: :"delegated_task.parent.woken",
         occurred_at: now,
         payload: %{reason: reason} = p
       }) do
    if MapSet.member?(cohort.woken_reasons, reason) do
      cohort
    else
      entry = %{
        reason: reason,
        trigger_child_id: p.trigger_child_id,
        woken_at: now,
        delegatedCompletion: p.delegatedCompletion
      }

      %{
        cohort
        | woken_reasons: MapSet.put(cohort.woken_reasons, reason),
          wake_history: cohort.wake_history ++ [entry]
      }
    end
  end

  defp apply_cohort_event(cohort, _event), do: cohort

  defp maybe_wake_reason(%{wake_policy: :manual}, _child_id, _status), do: nil

  defp maybe_wake_reason(%{wake_policy: :all_settled} = cohort, _child_id, _status) do
    if all_settled?(cohort) and not MapSet.member?(cohort.woken_reasons, :all_settled) do
      :all_settled
    else
      nil
    end
  end

  defp maybe_wake_reason(%{wake_policy: :first_completed} = cohort, _child_id, status) do
    cond do
      status == :completed and not MapSet.member?(cohort.woken_reasons, :first_completed) ->
        :first_completed

      all_settled?(cohort) and not MapSet.member?(cohort.woken_reasons, :first_completed) and
          not MapSet.member?(cohort.woken_reasons, :all_settled_without_completion) ->
        :all_settled_without_completion

      true ->
        nil
    end
  end

  defp maybe_wake_reason(%{wake_policy: :each_completed} = cohort, child_id, status) do
    reason = {:child_completed, child_id}

    if status == :completed and not MapSet.member?(cohort.woken_reasons, reason) do
      reason
    else
      nil
    end
  end

  defp maybe_wake_reason(%{wake_policy: :on_failure_or_all_settled} = cohort, child_id, status) do
    cond do
      status in [:failed, :interrupted] and
          not MapSet.member?(cohort.woken_reasons, {:child_failed, child_id}) ->
        {:child_failed, child_id}

      all_settled?(cohort) and
        not MapSet.member?(cohort.woken_reasons, :all_settled) and
          not Enum.any?(cohort.woken_reasons, &match?({:child_failed, _}, &1)) ->
        :all_settled

      true ->
        nil
    end
  end

  defp summarize_children(%{child_order: order, children: children}) do
    counts =
      Enum.reduce(
        order,
        %{completed: 0, failed: 0, cancelled: 0, interrupted: 0, active: 0},
        fn id, acc ->
          case Map.fetch!(children, id).status do
            :completed -> Map.update!(acc, :completed, &(&1 + 1))
            :failed -> Map.update!(acc, :failed, &(&1 + 1))
            :cancelled -> Map.update!(acc, :cancelled, &(&1 + 1))
            :interrupted -> Map.update!(acc, :interrupted, &(&1 + 1))
            _ -> Map.update!(acc, :active, &(&1 + 1))
          end
        end
      )

    Map.put(counts, :total, length(order))
  end

  defp format_reason(atom) when is_atom(atom), do: Atom.to_string(atom)
  defp format_reason({tag, id}) when is_atom(tag), do: "#{tag}:#{id}"

  defp terminal_event_type(:completed), do: :"delegated_task.child.completed"
  defp terminal_event_type(:failed), do: :"delegated_task.child.failed"
  defp terminal_event_type(:cancelled), do: :"delegated_task.child.cancelled"
  defp terminal_event_type(:interrupted), do: :"delegated_task.child.interrupted"

  defp fetch_cohort(cohorts, id) do
    case Map.get(cohorts, id) do
      nil -> {:error, :cohort_not_found}
      cohort -> {:ok, cohort}
    end
  end

  defp fetch_child(cohort, id) do
    case Map.get(cohort.children, id) do
      nil -> {:error, :child_not_found}
      child -> {:ok, child}
    end
  end

  defp fetch_now(ctx) when is_map(ctx), do: Map.get(ctx, :now, DateTime.utc_now())
  defp fetch_now(ctx) when is_list(ctx), do: Keyword.get(ctx, :now, DateTime.utc_now())

  defp mode_rank(:approval_required), do: 0
  defp mode_rank(:auto_accept_edits), do: 1
  defp mode_rank(:auto), do: 2
  defp mode_rank(:full_access), do: 3
end
