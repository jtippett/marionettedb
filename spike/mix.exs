defmodule Spike.MixProject do
  use Mix.Project

  def project do
    [app: :spike, version: "0.0.1", elixir: "~> 1.18", deps: deps()]
  end

  def application, do: [extra_applications: [:logger, :crypto, :ssl]]

  defp deps, do: [{:myxql, "0.9.0"}]
end
