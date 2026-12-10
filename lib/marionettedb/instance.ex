defmodule MarionetteDB.Instance do
  @moduledoc false
  # Immutable configuration of one running MarionetteDB instance, kept in :persistent_term.

  @enforce_keys [:name, :registry, :host, :master_key, :policy]
  defstruct [
    :name,
    :registry,
    :host,
    :master_key,
    :policy,
    :key_id,
    :tasks,
    :admission,
    :cache,
    :tracker,
    # Every master key this node holds, by id: the current one and any previous ones.
    keys: %{},
    adapter: MarionetteDB.Adapter.MariaDB,
    audit: {MarionetteDB.Audit.Telemetry, nil},
    export_destinations: %{},
    registry_ttl_ms: 5_000,
    touch_interval_ms: 60_000
  ]

  def put(%__MODULE__{name: name} = instance), do: :persistent_term.put({MarionetteDB, name}, instance)
  def delete(name), do: :persistent_term.erase({MarionetteDB, name})

  def fetch!(name) do
    case :persistent_term.get({MarionetteDB, name}, nil) do
      nil -> raise ArgumentError, "MarionetteDB instance #{inspect(name)} is not running"
      instance -> instance
    end
  end

  def registry(%__MODULE__{registry: {module, handle}}, fun, args) do
    apply(module, fun, [handle | args])
  rescue
    # A registry that cannot be reached raises whatever its client raises. The
    # public API turns this into an :unavailable error instead of a crash.
    error -> reraise MarionetteDB.RegistryError, [operation: fun, reason: error], __STACKTRACE__
  catch
    :exit, reason -> raise MarionetteDB.RegistryError, operation: fun, reason: reason
  end

  @doc """
  The password of one of a record's accounts (`:write` or `:read`).
  `{:error, :unknown_key}` when it was made with a master key this node was not given.
  """
  def secret(%__MODULE__{keys: keys}, record, access \\ :write) do
    case Map.fetch(keys, record.key_id) do
      {:ok, key} ->
        account = MarionetteDB.Credentials.account_name(record.physical_name, access)
        {:ok, MarionetteDB.Credentials.derive(key, record.host_id, account, record.credential_version)}

      :error ->
        {:error, :unknown_key}
    end
  end

  @doc "The passwords of both of a record's accounts."
  def secrets(%__MODULE__{} = instance, record) do
    with {:ok, write} <- secret(instance, record, :write),
         {:ok, read} <- secret(instance, record, :read) do
      {:ok, %{write: write, read: read}}
    end
  end

  @doc """
  The account options a record's database is provisioned with: the statement
  time limit and how many connections each account may hold.
  """
  def account_options(%__MODULE__{policy: policy}, record) do
    effective = MarionetteDB.Policy.for_database(policy, record)

    %{
      statement_seconds: div(max(policy.query_timeout_ms, policy.transaction_timeout_ms), 1000) + 5,
      write_connections: effective.max_write_connections,
      read_connections: policy.max_read_connections
    }
  end
end

defimpl Inspect, for: MarionetteDB.Instance do
  # The struct holds the master key. Never print it.
  def inspect(instance, _opts), do: "#MarionetteDB.Instance<#{inspect(instance.name)}>"
end
