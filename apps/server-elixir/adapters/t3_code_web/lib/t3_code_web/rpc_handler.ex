defmodule T3CodeWeb.RpcHandler do
  @moduledoc """
  Shared JSON-RPC dispatcher for both `POST /api/v2/rpc` and WebSocket `GET /ws`.
  """

  alias T3Code.Contracts.Domain.ThreadProjection
  alias T3Code.Orchestration.Runtime
  alias T3CodeWeb.{CommandDecoder, WireProjection}

  @type context :: %{
          required(:runtime) => Runtime.t(),
          optional(:command_output_hub) => GenServer.server()
        }

  @spec handle_http(context(), map()) :: {200 | 400, map()}
  def handle_http(ctx, %{"method" => method} = req) when is_binary(method) do
    id = Map.get(req, "id")
    params = Map.get(req, "params", %{})

    case dispatch_sync(ctx, method, params) do
      {:ok, result} ->
        {200, %{id: id, result: result}}

      {:error, error} ->
        {200, %{id: id, error: error}}
    end
  end

  def handle_http(_ctx, req) do
    {400, %{id: Map.get(req, "id"), error: %{code: -32_600, message: "Invalid Request"}}}
  end

  @spec dispatch_sync(context(), String.t(), map()) :: {:ok, term()} | {:error, map()}
  def dispatch_sync(ctx, method, params) when is_map(params) do
    case method do
      "orchestration.v2.getShellSnapshot" ->
        {:ok, WireProjection.shell_snapshot(ctx.runtime)}

      "orchestration.v2.getThreadProjection" ->
        handle_get_thread_projection(ctx.runtime, params)

      "orchestration.v2.dispatchCommand" ->
        handle_dispatch_command(ctx.runtime, params)

      method
      when method in [
             "orchestration.v2.subscribeThread",
             "orchestration.v2.subscribeCommandOutput"
           ] ->
        {:error, %{code: -32_601, message: "Method requires WebSocket transport: #{method}"}}

      _ ->
        {:error, %{code: -32_601, message: "Method not found: #{method}"}}
    end
  end

  def dispatch_sync(_ctx, _method, _params) do
    {:error, %{code: -32_602, message: "Invalid params: expected JSON object"}}
  end

  defp handle_get_thread_projection(runtime, params) do
    thread_id = Map.get(params, "threadId") || Map.get(params, "thread_id")

    if is_binary(thread_id) and byte_size(thread_id) > 0 do
      case Runtime.get_projection(runtime, thread_id) do
        %ThreadProjection{} = proj ->
          {:ok, WireProjection.thread_projection(proj)}

        nil ->
          {:error, %{code: -32_004, message: "Thread not found: #{thread_id}"}}
      end
    else
      {:error, %{code: -32_602, message: "Invalid params: threadId is required"}}
    end
  end

  defp handle_dispatch_command(runtime, params) do
    raw_cmd = Map.get(params, "command")

    with true <- is_map(raw_cmd) || {:error, %{code: -32_602, message: "command is required"}},
         {:ok, cmd} <- decode_command(raw_cmd),
         {:ok, result} <- dispatch_to_runtime(runtime, cmd) do
      {:ok, WireProjection.encode_value(result)}
    else
      {:error, %{code: _, message: _} = err} -> {:error, err}
    end
  end

  defp decode_command(raw_cmd) do
    case CommandDecoder.decode(raw_cmd) do
      {:ok, cmd} -> {:ok, cmd}
      {:error, msg} -> {:error, %{code: -32_602, message: msg}}
    end
  end

  defp dispatch_to_runtime(runtime, cmd) do
    case Runtime.dispatch(runtime, cmd) do
      {:ok, res} -> {:ok, res}
      {:error, reason} -> {:error, %{code: -32_000, message: format_reason(reason)}}
    end
  end

  defp format_reason(reason) when is_binary(reason), do: reason
  defp format_reason(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp format_reason(reason), do: inspect(reason)
end
