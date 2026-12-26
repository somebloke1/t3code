defmodule T3Code.ProviderTesting.AdapterHarness do
  @moduledoc """
  Shared end-to-end test harness driving any `T3Code.Provider.Adapter` through
  the real `Orchestrator`, `EventSink`, `EffectOutbox`, `EffectWorker`,
  `SessionManager`, `ProviderEventIngestor`, and `Projector`.

  Mirrors `@t3tools/provider-testing/adapterHarness` in T3 Code v0.1.17.
  """

  alias T3Code.Contracts.RuntimePolicy.ModelSelection
  alias T3Code.Orchestration.Runtime

  @spec normalize_adapter_spec({module(), map()} | {module(), map(), keyword()}) ::
          {module(), map()}
  def normalize_adapter_spec({m, c, _o}), do: {m, c}
  def normalize_adapter_spec({m, c}), do: {m, c}

  @spec start(keyword()) :: {:ok, Runtime.t()}
  def start(opts \\ []) do
    Runtime.start_link(opts)
  end

  @spec create_thread(Runtime.t(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def create_thread(%Runtime{} = rt, opts) do
    instance_id = Keyword.fetch!(opts, :provider_instance_id)
    model = Keyword.get(opts, :model, "test-model-1")

    cmd = %{
      type: :"thread.create",
      project_id: Keyword.get(opts, :project_id, "prj_test"),
      title: Keyword.get(opts, :title, "Test Thread"),
      provider_instance_id: instance_id,
      model_selection:
        Keyword.get(opts, :model_selection, ModelSelection.new(instance_id, model)),
      runtime_mode: Keyword.get(opts, :runtime_mode, :full_access),
      interaction_mode: Keyword.get(opts, :interaction_mode, :default),
      worktree_path: Keyword.get(opts, :worktree_path)
    }

    case Runtime.dispatch(rt, cmd) do
      {:ok, %{result: %{thread_id: tid}}} -> {:ok, tid}
      {:error, _} = err -> err
    end
  end

  @spec send_message(Runtime.t(), String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def send_message(%Runtime{} = rt, thread_id, text, opts \\ []) do
    cmd =
      %{
        type: :"message.dispatch",
        thread_id: thread_id,
        text: text,
        attachments: Keyword.get(opts, :attachments, []),
        fresh_context: Keyword.get(opts, :fresh_context, false),
        output_schema: Keyword.get(opts, :output_schema),
        explicit_queue: Keyword.get(opts, :explicit_queue, false),
        dispatch_mode: Keyword.get(opts, :dispatch_mode, %{type: :start_immediately})
      }
      |> maybe_put(:command_id, Keyword.get(opts, :command_id))
      |> maybe_put(:model_selection, Keyword.get(opts, :model_selection))

    Runtime.dispatch(rt, cmd)
  end

  @doc """
  Polls `pred.(projection)` until truthy or `timeout_ms` expires.
  """
  @spec wait_for_projection(
          Runtime.t(),
          String.t(),
          (T3Code.Contracts.Domain.ThreadProjection.t() -> boolean()),
          pos_integer()
        ) ::
          T3Code.Contracts.Domain.ThreadProjection.t()
  def wait_for_projection(%Runtime{} = rt, thread_id, pred, timeout_ms \\ 3_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_for_projection(rt, thread_id, pred, deadline)
  end

  defp do_wait_for_projection(rt, thread_id, pred, deadline) do
    proj = Runtime.get_projection(rt, thread_id)

    cond do
      not is_nil(proj) and pred.(proj) ->
        proj

      System.monotonic_time(:millisecond) >= deadline ->
        raise "Timed out waiting for projection condition on thread #{thread_id}. Last projection: #{inspect(proj, pretty: true, limit: 30)}"

      true ->
        Process.sleep(10)
        do_wait_for_projection(rt, thread_id, pred, deadline)
    end
  end

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, val), do: Map.put(map, key, val)
end
