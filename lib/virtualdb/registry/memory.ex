defmodule VirtualDB.Registry.Memory do
  @moduledoc "An in-memory registry for tests only. It loses everything when its process stops."
  @behaviour VirtualDB.Registry
  use Agent

  alias VirtualDB.Registry.Record

  def start_link(opts \\ []), do: Agent.start_link(fn -> %{} end, Keyword.take(opts, [:name]))

  @impl true
  def fetch(agent, tenant_id, key) do
    Agent.get(agent, fn recs ->
      Enum.find_value(recs, :error, fn {_, r} ->
        if r.tenant_id == tenant_id and r.external_key == key and r.state != :deleted, do: {:ok, r}
      end)
    end)
  end

  @impl true
  def fetch_by_id(agent, id), do: Agent.get(agent, &Map.fetch(&1, id))

  @impl true
  def insert(agent, %Record{} = rec) do
    Agent.get_and_update(agent, fn recs ->
      live? =
        Enum.any?(recs, fn {_, r} ->
          r.tenant_id == rec.tenant_id and r.external_key == rec.external_key and r.state != :deleted
        end)

      if live?, do: {{:error, :conflict}, recs}, else: {{:ok, rec}, Map.put(recs, rec.id, rec)}
    end)
  end

  @impl true
  def update(agent, id, generation, changes) do
    Agent.get_and_update(agent, fn recs ->
      case recs do
        %{^id => %{generation: ^generation} = rec} ->
          rec = rec |> struct!(changes) |> Map.put(:generation, generation + 1)
          {{:ok, rec}, Map.put(recs, id, rec)}

        _ ->
          {{:error, :stale}, recs}
      end
    end)
  end

  @impl true
  def count_live(agent, tenant_id) do
    Agent.get(agent, fn recs ->
      Enum.count(recs, fn {_, r} -> r.tenant_id == tenant_id and r.state != :deleted end)
    end)
  end

  @impl true
  def touch(agent, entries) do
    Agent.update(agent, fn recs ->
      Enum.reduce(entries, recs, fn {id, at}, acc ->
        if Map.has_key?(acc, id), do: Map.update!(acc, id, &%{&1 | last_access_at: at}), else: acc
      end)
    end)
  end
end
