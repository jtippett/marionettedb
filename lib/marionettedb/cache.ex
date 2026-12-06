defmodule MarionetteDB.Cache do
  @moduledoc false
  # Short-lived cache of registry records, so the query path does not read the
  # registry on every call. A stale entry is safe: suspension and deletion are
  # enforced by the storage host, and a refused login makes the caller refresh.
  use GenServer

  alias MarionetteDB.Instance

  def start_link(opts), do: GenServer.start_link(__MODULE__, Keyword.fetch!(opts, :name))

  @impl true
  def init(table) do
    :ets.new(table, [:named_table, :public, :set, read_concurrency: true])
    {:ok, table}
  end

  def by_id(%Instance{} = instance, id, opts \\ []), do: lookup(instance, {:id, id}, :fetch_by_id, [id], opts)

  def by_key(%Instance{} = instance, tenant_id, key, opts \\ []),
    do: lookup(instance, {:key, tenant_id, key}, :fetch, [tenant_id, key], opts)

  def put(%Instance{} = instance, record) do
    expires = now() + instance.registry_ttl_ms

    :ets.insert(instance.cache, {{:id, record.id}, record, expires})

    # A deleted record no longer owns its key; a new database may take it.
    if record.state == :deleted,
      do: :ets.delete(instance.cache, {:key, record.tenant_id, record.external_key}),
      else: :ets.insert(instance.cache, {{:key, record.tenant_id, record.external_key}, record, expires})

    record
  end

  def invalidate(%Instance{} = instance, record) do
    :ets.delete(instance.cache, {:id, record.id})
    :ets.delete(instance.cache, {:key, record.tenant_id, record.external_key})
    :ok
  end

  defp lookup(instance, cache_key, fun, args, opts) do
    fresh? = Keyword.get(opts, :fresh, false)

    case not fresh? && :ets.lookup(instance.cache, cache_key) do
      [{_, record, expires}] ->
        if expires > now(), do: {:ok, record}, else: load(instance, fun, args)

      _ ->
        load(instance, fun, args)
    end
  end

  defp load(instance, fun, args) do
    case Instance.registry(instance, fun, args) do
      {:ok, record} -> {:ok, put(instance, record)}
      :error -> :error
    end
  end

  defp now, do: System.monotonic_time(:millisecond)
end
