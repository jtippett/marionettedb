defmodule VirtualDB.Instance do
  @moduledoc false
  # Immutable configuration of one running VirtualDB instance, kept in :persistent_term.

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
    adapter: VirtualDB.Adapter.MariaDB,
    audit: {VirtualDB.Audit.Telemetry, nil},
    export_destinations: %{},
    registry_ttl_ms: 5_000,
    touch_interval_ms: 60_000
  ]

  def put(%__MODULE__{name: name} = instance), do: :persistent_term.put({VirtualDB, name}, instance)
  def delete(name), do: :persistent_term.erase({VirtualDB, name})

  def fetch!(name) do
    case :persistent_term.get({VirtualDB, name}, nil) do
      nil -> raise ArgumentError, "VirtualDB instance #{inspect(name)} is not running"
      instance -> instance
    end
  end

  def registry(%__MODULE__{registry: {module, handle}}, fun, args) do
    apply(module, fun, [handle | args])
  rescue
    # A registry that cannot be reached raises whatever its client raises. The
    # public API turns this into an :unavailable error instead of a crash.
    error -> reraise VirtualDB.RegistryError, [operation: fun, reason: error], __STACKTRACE__
  catch
    :exit, reason -> raise VirtualDB.RegistryError, operation: fun, reason: reason
  end

  @doc """
  The password of a record's account. `{:error, :unknown_key}` when it was made
  with a master key this node was not given.
  """
  def secret(%__MODULE__{keys: keys}, record) do
    case Map.fetch(keys, record.key_id) do
      {:ok, key} ->
        {:ok,
         VirtualDB.Credentials.derive(key, record.host_id, record.physical_name, record.credential_version)}

      :error ->
        {:error, :unknown_key}
    end
  end
end

defimpl Inspect, for: VirtualDB.Instance do
  # The struct holds the master key. Never print it.
  def inspect(instance, _opts), do: "#VirtualDB.Instance<#{inspect(instance.name)}>"
end
