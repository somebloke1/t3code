defmodule T3Code.MixProject do
  use Mix.Project

  @source_t3code_version "v0.1.17"
  @source_t3code_commit "7d83e0cad934e53da313b1e4e410695d9706669d"

  def project do
    [
      app: :t3_code,
      version: "0.1.17-elixir.1",
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      consolidate_protocols: Mix.env() != :test,
      deps: deps(),
      aliases: aliases(),
      description:
        "Elixir/OTP port of the T3 Code (#{@source_t3code_version}, #{@source_t3code_commit}) cross-provider agentic loop harness."
    ]
  end

  def cli do
    [preferred_envs: [check: :test]]
  end

  def application do
    [
      extra_applications: [:logger, :crypto, :inets, :ssl],
      mod: {T3Code.Application, []}
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    []
  end

  defp aliases do
    [
      check: ["format --check-formatted", "compile --warnings-as-errors", "test"]
    ]
  end
end
