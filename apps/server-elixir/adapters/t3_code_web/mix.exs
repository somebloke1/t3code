defmodule T3CodeWeb.MixProject do
  use Mix.Project

  def project do
    [
      app: :t3_code_web,
      version: "0.1.17-elixir.1",
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases()
    ]
  end

  def application do
    [
      extra_applications: [:logger, :crypto]
    ]
  end

  defp deps do
    [
      {:t3_code, path: "../.."},
      {:bandit, "~> 1.12"},
      {:plug, "~> 1.20"},
      {:websock_adapter, "~> 0.5"}
    ]
  end

  defp aliases do
    [
      check: ["format --check-formatted", "compile --warnings-as-errors", "test"]
    ]
  end
end
