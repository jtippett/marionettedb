defmodule MarionetteDB.Error do
  @moduledoc """
  The error returned by every MarionetteDB call.

  `category` is stable and safe to branch on. `message` is safe to show to an
  agent: it never contains credentials, physical names or other tenants'
  details. `code` is the engine's error number when the engine produced the error.
  """

  @type category ::
          :not_found
          | :forbidden
          | :unsupported_sql
          | :invalid_sql
          | :quota_exceeded
          | :busy
          | :timeout
          | :unavailable
          | :conflict
          | :outcome_unknown
          | :internal_error

  @type t :: %__MODULE__{category: category(), message: String.t(), code: integer() | nil}

  defexception [:category, :message, :code]

  @spec new(category(), String.t(), integer() | nil) :: t()
  def new(category, message, code \\ nil), do: %__MODULE__{category: category, message: message, code: code}
end
