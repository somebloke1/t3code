defmodule T3Code.ProviderTesting.AdapterContract do
  @moduledoc """
  Reusable ExUnit conformance test suite for any `T3Code.Provider.Adapter`
  implementation, mirroring `@t3tools/provider-testing/adapterContract` in
  T3 Code v0.1.17.

  Usage:

      defmodule MyAdapterContractTest do
        use ExUnit.Case, async: true
        use T3Code.ProviderTesting.AdapterContract

        @impl true
        def adapter_spec do
          {MyAdapter, %{instance_id: "my-instance-1"}}
        end
      end
  """

  @callback adapter_spec() :: {module(), map()} | {module(), map(), keyword()}

  defmacro __using__(_opts) do
    quote do
      @behaviour T3Code.ProviderTesting.AdapterContract

      alias T3Code.Contracts.Capabilities
      alias T3Code.Contracts.RuntimePolicy.ModelSelection
      alias T3Code.Orchestration.Runtime
      alias T3Code.ProviderTesting.AdapterHarness

      setup do
        spec = adapter_spec()
        {mod, cfg} = AdapterHarness.normalize_adapter_spec(spec)

        {:ok, rt} = AdapterHarness.start(adapters: [spec])
        on_exit(fn -> Runtime.stop(rt) end)
        {:ok, caps} = mod.get_capabilities(cfg)

        {:ok,
         runtime: rt,
         adapter_mod: mod,
         adapter_cfg: cfg,
         instance_id: mod.instance_id(cfg),
         capabilities: caps}
      end

      test "contract: completes a full turn lifecycle and captures post-turn checkpoint", %{
        runtime: rt,
        instance_id: instance_id
      } do
        {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

        {:ok, %{result: %{run_id: run_id}}} =
          AdapterHarness.send_message(rt, thread_id, "Hello contract")

        proj =
          AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
            Enum.any?(
              p.runs,
              &(&1.id == run_id and &1.status == :completed and not &1.checkpoint_pending)
            )
          end)

        run = Enum.find(proj.runs, &(&1.id == run_id))
        assert run.status == :completed
        assert is_binary(run.checkpoint_id)
        assert Enum.any?(proj.messages, &(&1.role == :assistant and not &1.streaming))

        assert Enum.any?(
                 proj.provider_threads,
                 &(&1.app_thread_id == thread_id and &1.status == :active)
               )

        assert Enum.any?(proj.provider_turns, &(&1.status == :completed))
      end

      test "contract: preserves conversation continuity across multiple turns on one thread", %{
        runtime: rt,
        instance_id: instance_id
      } do
        {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
        {:ok, %{result: %{run_id: r1}}} = AdapterHarness.send_message(rt, thread_id, "Turn one")

        p1 =
          AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
            Enum.any?(
              p.runs,
              &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
            )
          end)

        pt1_id = p1.thread.active_provider_thread_id
        assert is_binary(pt1_id)

        {:ok, %{result: %{run_id: r2}}} = AdapterHarness.send_message(rt, thread_id, "Turn two")

        p2 =
          AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
            Enum.any?(
              p.runs,
              &(&1.id == r2 and &1.status == :completed and not &1.checkpoint_pending)
            )
          end)

        assert p2.thread.active_provider_thread_id == pt1_id
        assert length(p2.provider_threads) == 1
        assert length(p2.provider_turns) == 2
      end

      test "contract: command_id idempotency prevents duplicate turns", %{
        runtime: rt,
        instance_id: instance_id
      } do
        {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)
        cmd_id = "cmd_idempotent_contract_1"

        {:ok, first} = AdapterHarness.send_message(rt, thread_id, "Once only", command_id: cmd_id)

        {:ok, second} =
          AdapterHarness.send_message(rt, thread_id, "Once only", command_id: cmd_id)

        assert first.duplicate == false
        assert second.duplicate == true
        assert second.result.run_id == first.result.run_id

        proj =
          AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
            Enum.any?(
              p.runs,
              &(&1.id == first.result.run_id and &1.status == :completed and
                  not &1.checkpoint_pending)
            )
          end)

        assert length(proj.runs) == 1
      end

      test "contract: honors declared plan-mode and rollback capabilities honestly", %{
        runtime: rt,
        instance_id: instance_id,
        capabilities: caps
      } do
        {:ok, thread_id} = AdapterHarness.create_thread(rt, provider_instance_id: instance_id)

        plan_res =
          Runtime.dispatch(rt, %{
            type: :"thread.interaction-mode.set",
            thread_id: thread_id,
            interaction_mode: :plan
          })

        if Capabilities.supports_plan_mode?(caps) do
          assert {:ok, _} = plan_res
        else
          assert {:error, :plan_mode_not_supported} = plan_res
        end

        {:ok, %{result: %{run_id: r1}}} =
          AdapterHarness.send_message(rt, thread_id, "Check rollback")

        proj =
          AdapterHarness.wait_for_projection(rt, thread_id, fn p ->
            Enum.any?(
              p.runs,
              &(&1.id == r1 and &1.status == :completed and not &1.checkpoint_pending)
            )
          end)

        cp_id = hd(proj.checkpoints).id

        rb_res =
          Runtime.dispatch(rt, %{
            type: :"checkpoint.rollback",
            thread_id: thread_id,
            checkpoint_id: cp_id
          })

        if caps.checkpointing.provider_can_rollback_conversation do
          assert {:ok, _} = rb_res
        else
          assert {:error, :provider_cannot_rollback_conversation} = rb_res
        end
      end
    end
  end
end
