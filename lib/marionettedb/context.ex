defmodule MarionetteDB.Context do
  @moduledoc """
  Who is calling, built by trusted application code and never from agent input.

  A context names the MarionetteDB instance, the tenant, and which of that tenant's
  databases (by external key) the caller may use. Every call checks it.
  """

  @enforce_keys [:instance, :tenant_id]
  defstruct [:instance, :tenant_id, databases: :all, can_create: true]

  @type t :: %__MODULE__{
          instance: atom(),
          tenant_id: String.t(),
          databases: :all | MapSet.t(String.t()),
          can_create: boolean()
        }

  @doc """
  Builds a context.

    * `:tenant_id` (required) - the owning tenant.
    * `:databases` - `:all` (default) or a list of external keys the caller may use.
    * `:can_create` - whether `open/3` with `create: true` is allowed (default true).
  """
  @spec new(atom(), keyword()) :: t()
  def new(instance, opts) when is_atom(instance) do
    tenant_id = Keyword.fetch!(opts, :tenant_id)
    (is_binary(tenant_id) and tenant_id != "") or raise ArgumentError, ":tenant_id must be a non-empty string"

    databases =
      case Keyword.get(opts, :databases, :all) do
        :all -> :all
        list when is_list(list) -> MapSet.new(list)
      end

    %__MODULE__{
      instance: instance,
      tenant_id: tenant_id,
      databases: databases,
      can_create: Keyword.get(opts, :can_create, true)
    }
  end

  @doc false
  def allows?(%__MODULE__{databases: :all}, _key), do: true
  def allows?(%__MODULE__{databases: set}, key), do: MapSet.member?(set, key)
end
