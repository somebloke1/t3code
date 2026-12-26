defmodule T3CodeServer.MixProject do
  use Mix.Project

  def project do
    [
      app: :t3_code_server,
      version: "0.1.17-elixir.1",
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      releases: [
        t3_code_server: [
          include_executables_for: [:unix]
        ]
      ]
    ]
  end

  def application do
    [
      extra_applications: [:logger, :crypto, :inets, :ssl]
    ]
  end

  defp deps do
    [
      {:t3_code, path: "../.."},
      {:t3_code_sqlite, path: "../t3_code_sqlite"},
      {:t3_code_web, path: "../t3_code_web"}
    ]
  end

  defp aliases do
    [
      check: ["format --check-formatted", "compile --warnings-as-errors", "test"]
    ]
  end
end
