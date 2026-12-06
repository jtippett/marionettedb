defmodule MarionetteDB.Handle do
  @moduledoc """
  A reference to a logical database. It is a plain value: it holds no
  connection, process or secret, and authorizes nothing without a context.
  """

  @enforce_keys [:id, :tenant_id, :external_key]
  defstruct [:id, :tenant_id, :external_key]

  @type t :: %__MODULE__{id: String.t(), tenant_id: String.t(), external_key: String.t()}
end
