defmodule VirtualDB.MixProject do
  use Mix.Project

  def project do
    [
      app: :virtualdb,
      version: "0.1.0-dev",
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto, :ssl]]

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      # Pinned exactly: the MariaDB adapter uses MyXQL.Client, which is not a documented interface.
      {:myxql, "0.9.0"},
      {:telemetry, "~> 1.0"},
      {:ecto_sql, "~> 3.12", optional: true}
    ]
  end
end
