defmodule VirtualDB.MixProject do
  use Mix.Project

  @version "0.1.0"

  def project do
    [
      app: :virtualdb,
      version: @version,
      elixir: "~> 1.17",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      name: "VirtualDB",
      description:
        "Private, persistent SQL databases on a shared MariaDB server: one real database and one " <>
          "restricted account per key, for example one per AI agent conversation.",
      package: package(),
      docs: docs()
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto, :ssl, :public_key]]

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      # Pinned exactly: the MariaDB adapter uses MyXQL.Client, which is not a documented interface.
      {:myxql, "0.9.0"},
      {:telemetry, "~> 1.0"},
      {:ecto_sql, "~> 3.12", optional: true},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      files: ~w(lib mix.exs README.md CHANGELOG.md LICENSE* examples/quickstart),
      # licenses: and links: are set once the licence and repository are decided.
      licenses: [],
      links: %{}
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "v#{@version}",
      extras: ["README.md", "CHANGELOG.md"],
      groups_for_modules: [
        "Agent API": [VirtualDB, VirtualDB.Context, VirtualDB.Handle, VirtualDB.Result, VirtualDB.Error],
        Administration: [VirtualDB.Admin, VirtualDB.Admin.Context, VirtualDB.Reconciler, VirtualDB.Export],
        Configuration: [VirtualDB.Host, VirtualDB.Policy, VirtualDB.Credentials, VirtualDB.Filter],
        "Registry and audit": ~r/VirtualDB\.(Registry|Audit)/,
        Extension: [VirtualDB.Export.File, VirtualDB.Adapter.MariaDB, VirtualDB.Adapter.MariaDB.Conn]
      ]
    ]
  end
end
