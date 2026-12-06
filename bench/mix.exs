defmodule Bench.MixProject do
  use Mix.Project

  def project, do: [app: :bench, version: "0.0.0", elixir: "~> 1.18", deps: deps()]
  def application, do: [extra_applications: [:logger]]

  defp deps do
    [{:marionettedb, path: ".."}, {:ecto_sql, "~> 3.12"}, {:myxql, "0.9.0"}]
  end
end
