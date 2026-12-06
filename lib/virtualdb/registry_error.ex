defmodule VirtualDB.RegistryError do
  @moduledoc false
  # Raised inside the library when a registry call fails, and turned into
  # `{:error, %VirtualDB.Error{category: :unavailable}}` at the public API.
  defexception [:operation, :reason]

  @impl true
  def message(%{operation: operation}), do: "the registry failed during #{operation}"

  @doc false
  def unavailable,
    do:
      {:error,
       VirtualDB.Error.new(
         :unavailable,
         "the registry could not be reached; nothing was changed by this call unless a storage error says otherwise"
       )}
end
