defmodule MarionetteDB.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/jtippett/marionettedb"

  def project do
    [
      app: :marionettedb,
      version: @version,
      elixir: "~> 1.17",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      name: "MarionetteDB",
      description:
        "Private, persistent SQL databases on a shared MariaDB server: one real database and one " <>
          "restricted account per key, for example one per AI agent conversation.",
      source_url: @source_url,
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
      licenses: ["MIT"],
      links: %{"GitHub" => @source_url, "Changelog" => "#{@source_url}/blob/main/CHANGELOG.md"}
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "v#{@version}",
      extras: ["README.md", "CHANGELOG.md", "LICENSE"],
      groups_for_modules: [
        "Agent API": [
          MarionetteDB,
          MarionetteDB.Context,
          MarionetteDB.Handle,
          MarionetteDB.Result,
          MarionetteDB.Error
        ],
        Administration: [
          MarionetteDB.Admin,
          MarionetteDB.Admin.Context,
          MarionetteDB.Reconciler,
          MarionetteDB.Export
        ],
        Configuration: [MarionetteDB.Host, MarionetteDB.Policy, MarionetteDB.Credentials, MarionetteDB.Filter],
        "Registry and audit": ~r/MarionetteDB\.(Registry|Audit)/,
        Extension: [MarionetteDB.Export.File, MarionetteDB.Adapter.MariaDB, MarionetteDB.Adapter.MariaDB.Conn]
      ]
    ]
  end
end
