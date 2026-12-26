defmodule T3CodeSqlite.MixProject do
  use Mix.Project

  def project do
    [
      app: :t3_code_sqlite,
      version: "0.1.17-elixir.1",
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases()
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  defp deps do
    [
      {:t3_code, path: "../.."},
      {:exqlite, "~> 0.27"}
    ]
  end

  defp aliases do
    [
      check: ["format --check-formatted", "compile --warnings-as-errors", "test"]
    ]
  end
end
