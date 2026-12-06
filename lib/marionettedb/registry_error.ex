defmodule MarionetteDB.RegistryError do
  @moduledoc false
  # Raised inside the library when a registry call fails, and turned into
  # `{:error, %MarionetteDB.Error{category: :unavailable}}` at the public API.
  defexception [:operation, :reason]

  @impl true
  def message(%{operation: operation}), do: "the registry failed during #{operation}"

  @doc false
  def unavailable,
    do:
      {:error,
       MarionetteDB.Error.new(
         :unavailable,
         "the registry could not be reached; if this call was changing something, check its state before trying again"
       )}
end
