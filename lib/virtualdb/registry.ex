defmodule VirtualDB.Registry do
  @moduledoc """
  The durable record of every logical database: identity, ownership, placement
  and lifecycle state. The registry is the source of truth for these; the
  storage host is the source of truth for data and access control.

  An implementation is configured as `{module, handle}`; every callback
  receives the handle first.
  """

  defmodule Record do
    @moduledoc "One logical database."
    @enforce_keys [:id, :tenant_id, :external_key, :host_id, :physical_name]
    defstruct [
      :id,
      :tenant_id,
      :external_key,
      :host_id,
      :physical_name,
      :created_at,
      :last_access_at,
      :purge_after,
      :last_error,
      credential_version: 1,
      state: :provisioning,
      generation: 1
    ]

    @type state :: :provisioning | :ready | :suspended | :pending_deletion | :purging | :deleted
    @type t :: %__MODULE__{}
  end

  @type handle :: term()

  @doc "The live (not deleted) record for a tenant's external key."
  @callback fetch(handle, tenant_id :: String.t(), external_key :: String.t()) :: {:ok, Record.t()} | :error
  @callback fetch_by_id(handle, id :: String.t()) :: {:ok, Record.t()} | :error

  @doc "Inserts a new record. Fails with `:conflict` if the tenant already has a live record for the key."
  @callback insert(handle, Record.t()) :: {:ok, Record.t()} | {:error, :conflict}

  @doc """
  Applies `changes` if the stored generation still equals `generation`, and
  increments the generation. This compare-and-set is what serializes lifecycle work.
  """
  @callback update(handle, id :: String.t(), generation :: pos_integer(), changes :: map()) ::
              {:ok, Record.t()} | {:error, :stale}

  @doc "Number of live records owned by a tenant."
  @callback count_live(handle, tenant_id :: String.t()) :: non_neg_integer()

  @doc "Records approximate last-access times in bulk. Never called on the query path."
  @callback touch(handle, [{id :: String.t(), DateTime.t()}]) :: :ok
end
