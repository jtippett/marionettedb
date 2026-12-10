defmodule MarionetteDB.Admin.Context do
  @moduledoc """
  Who is performing an administrative action, built by trusted application
  code. It is separate from `MarionetteDB.Context`: an agent's context grants
  nothing here.

  Capabilities are independent:

    * `:inventory` - list databases; see owner, state, size and activity
    * `:read_content` - describe schemas and run read-only SQL against tenant data
    * `:operate` - suspend, resume, export, delete, purge, restore, set limits, reconcile
      and rotate credentials

  `principal` identifies the person or service for the audit log.
  """

  @capabilities [:inventory, :read_content, :operate]

  @enforce_keys [:instance, :principal, :capabilities]
  defstruct [:instance, :principal, :capabilities]

  @type t :: %__MODULE__{instance: atom(), principal: String.t(), capabilities: MapSet.t(atom())}

  @spec new(atom(), keyword()) :: t()
  def new(instance, opts) when is_atom(instance) do
    principal = Keyword.fetch!(opts, :principal)
    (is_binary(principal) and principal != "") or raise ArgumentError, ":principal must be a non-empty string"
    capabilities = opts |> Keyword.get(:capabilities, []) |> List.wrap()

    Enum.all?(capabilities, &(&1 in @capabilities)) or
      raise ArgumentError, ":capabilities must be drawn from #{inspect(@capabilities)}"

    %__MODULE__{instance: instance, principal: principal, capabilities: MapSet.new(capabilities)}
  end

  @doc false
  def can?(%__MODULE__{capabilities: set}, capability), do: MapSet.member?(set, capability)
end
