defmodule T3Code.Application do
  @moduledoc """
  OTP Application entrypoint for T3Code (Elixir port of T3 Code v0.1.17).

  Individual isolated orchestration runtimes can be started via
  `T3Code.Orchestration.Runtime.start_link/1` or supervised directly under
  a host application's supervision tree.
  """

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Registry, keys: :unique, name: T3Code.RuntimeRegistry}
    ]

    opts = [strategy: :one_for_one, name: T3Code.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
