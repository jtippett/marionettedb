defmodule MarionetteDB.Registry do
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
      :table_count,
      :size_bytes,
      :allocated_bytes,
      :stats_at,
      # Which master key made the current password. See MarionetteDB.Credentials.key_id/1.
      :key_id,
      # This database's own limits; nil means the instance policy's. See MarionetteDB.Policy.
      :max_database_bytes,
      :max_tables,
      :max_write_connections,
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

  @doc """
  Inserts a new record. Fails with `:conflict` if the tenant already has a live
  record for the key, and with `:name_taken` if any record, deleted or not,
  already has the physical name.
  """
  @callback insert(handle, Record.t()) :: {:ok, Record.t()} | {:error, :conflict | :name_taken}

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

  @doc """
  One page of records ordered by id, and the cursor for the next page (or `nil`).

  Options, all optional and combined with AND:

    * `:state` - a state or a list of states. Without it, deleted records are included.
    * `:tenant_id`, `:host_id`, `:physical_name` - exact matches.
    * `:key_id_not` - records whose `key_id` differs from this one.
    * `:purge_due` - a `DateTime`; records whose `purge_after` is at or before it.
    * `:limit` (default 100) and `:after` (a cursor from an earlier page).
  """
  @callback list(handle, keyword()) :: {[Record.t()], next :: String.t() | nil}

  @doc """
  Up to `limit` ready or suspended records whose size has never been measured
  or that were used since it was, most recently used first.
  """
  @callback stats_candidates(handle, limit :: pos_integer()) :: [Record.t()]

  @doc "Stores a size measurement (`:table_count`, `:size_bytes`, `:allocated_bytes`, `:stats_at`). Does not change the generation."
  @callback put_stats(handle, id :: String.t(), map()) :: :ok
end
