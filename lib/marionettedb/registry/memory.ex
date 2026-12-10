defmodule MarionetteDB.Registry.Memory do
  @moduledoc "An in-memory registry for tests only. It loses everything when its process stops."
  @behaviour MarionetteDB.Registry
  use Agent

  alias MarionetteDB.Registry.Record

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

      cond do
        live? ->
          {{:error, :conflict}, recs}

        Enum.any?(recs, fn {_, r} -> r.physical_name == rec.physical_name end) ->
          {{:error, :name_taken}, recs}

        true ->
          {{:ok, rec}, Map.put(recs, rec.id, rec)}
      end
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

  @impl true
  def list(agent, opts) do
    limit = Keyword.get(opts, :limit, 100)
    cursor = Keyword.get(opts, :after)

    states =
      case Keyword.get(opts, :state) do
        nil -> nil
        list -> List.wrap(list)
      end

    page =
      agent
      |> Agent.get(&Map.values/1)
      |> Enum.filter(fn r ->
        (cursor == nil or r.id > cursor) and (states == nil or r.state in states) and
          match_opt(opts, :tenant_id, r.tenant_id) and match_opt(opts, :host_id, r.host_id) and
          match_opt(opts, :physical_name, r.physical_name) and
          Keyword.get(opts, :key_id_not) != r.key_id and
          case Keyword.get(opts, :purge_due) do
            nil -> true
            at -> r.purge_after != nil and DateTime.compare(r.purge_after, at) != :gt
          end
      end)
      |> Enum.sort_by(& &1.id)
      |> Enum.take(limit)

    {page, if(length(page) == limit, do: List.last(page).id)}
  end

  defp match_opt(opts, key, value) do
    case Keyword.get(opts, key) do
      nil -> true
      wanted -> wanted == value
    end
  end

  @impl true
  def stats_candidates(agent, limit) do
    agent
    |> Agent.get(&Map.values/1)
    |> Enum.filter(fn r ->
      r.state in [:ready, :suspended] and
        (r.stats_at == nil or
           (r.last_access_at != nil and DateTime.compare(r.last_access_at, r.stats_at) == :gt))
    end)
    |> Enum.sort_by(&(&1.last_access_at || &1.created_at), {:desc, DateTime})
    |> Enum.take(limit)
  end

  @impl true
  def put_stats(agent, id, stats) do
    Agent.update(agent, fn recs ->
      if Map.has_key?(recs, id),
        do:
          Map.update!(
            recs,
            id,
            &struct!(&1, Map.take(stats, [:table_count, :size_bytes, :allocated_bytes, :stats_at]))
          ),
        else: recs
    end)
  end
end
