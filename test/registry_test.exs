defmodule MarionetteDB.RegistryTest do
  use ExUnit.Case, async: false

  alias MarionetteDB.Registry.Record

  setup_all do
    {:ok, memory} = MarionetteDB.Registry.Memory.start_link()

    %{
      registries: [
        {MarionetteDB.Registry.Memory, memory},
        {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo}
      ]
    }
  end

  defp new(tenant, key) do
    %Record{
      id: Base.encode16(:crypto.strong_rand_bytes(16), case: :lower),
      tenant_id: tenant,
      external_key: key,
      host_id: "h",
      key_id: "k1",
      physical_name: MarionetteDB.Credentials.new_physical_name(),
      created_at: DateTime.utc_now()
    }
  end

  test "both implementations satisfy the registry contract", %{registries: registries} do
    for {mod, reg} <- registries do
      tenant = MarionetteDB.TestSupport.unique("tenant")
      rec = new(tenant, "a")

      assert mod.fetch(reg, tenant, "a") == :error
      assert {:ok, stored} = mod.insert(reg, rec)
      assert stored.state == :provisioning and stored.generation == 1
      assert {:error, :conflict} = mod.insert(reg, new(tenant, "a")), "#{mod}: second live record for a key"
      assert {:ok, _} = mod.insert(reg, new(tenant, "b"))
      assert {:ok, _} = mod.insert(reg, new(tenant <> "-other", "a"))
      assert mod.count_live(reg, tenant) == 2

      assert {:ok, fetched} = mod.fetch(reg, tenant, "a")
      assert fetched.id == rec.id and fetched.physical_name == rec.physical_name
      assert {:ok, ^fetched} = mod.fetch_by_id(reg, rec.id)

      # Compare-and-set: only the holder of the current generation wins.
      assert {:ok, ready} = mod.update(reg, rec.id, 1, %{state: :ready})
      assert ready.state == :ready and ready.generation == 2
      assert {:error, :stale} = mod.update(reg, rec.id, 1, %{state: :suspended})
      assert {:ok, %{state: :ready}} = mod.fetch_by_id(reg, rec.id)

      at = DateTime.utc_now()
      assert :ok = mod.touch(reg, [{rec.id, at}, {"missing", at}])
      assert {:ok, %{last_access_at: %DateTime{}}} = mod.fetch_by_id(reg, rec.id)

      # Listing: filters, ordering by id and cursors.
      {all, nil} = mod.list(reg, tenant_id: tenant)
      assert Enum.map(all, & &1.id) == Enum.sort(Enum.map(all, & &1.id)) and length(all) == 2
      {[first], cursor} = mod.list(reg, tenant_id: tenant, limit: 1)
      assert cursor == first.id
      {[second], _} = mod.list(reg, tenant_id: tenant, limit: 1, after: cursor)
      assert second.id != first.id
      assert {[%{id: id}], nil} = mod.list(reg, tenant_id: tenant, state: :ready)
      assert id == rec.id
      assert {[%{id: ^id}], nil} = mod.list(reg, physical_name: rec.physical_name)
      assert {[], nil} = mod.list(reg, tenant_id: tenant, state: [:suspended, :purging])

      past = DateTime.add(DateTime.utc_now(), -60, :second)
      future = DateTime.add(DateTime.utc_now(), 3600, :second)
      assert {:ok, pending} = mod.update(reg, rec.id, 2, %{state: :pending_deletion, purge_after: future})

      assert {[], nil} =
               mod.list(reg, tenant_id: tenant, state: :pending_deletion, purge_due: DateTime.utc_now())

      assert {:ok, _} = mod.update(reg, rec.id, pending.generation, %{purge_after: past, state: :ready})

      assert {[%{id: ^id}], nil} =
               mod.list(reg, tenant_id: tenant, purge_due: DateTime.utc_now())

      # Size measurements do not disturb the generation, and measured records stop being candidates
      # until they are used again.
      assert rec.id in Enum.map(mod.stats_candidates(reg, 100_000), & &1.id)
      measured = DateTime.utc_now()
      assert :ok = mod.put_stats(reg, rec.id, %{table_count: 3, size_bytes: 49_152, stats_at: measured})
      assert {:ok, %{table_count: 3, size_bytes: 49_152, generation: 4}} = mod.fetch_by_id(reg, rec.id)
      refute rec.id in Enum.map(mod.stats_candidates(reg, 100_000), & &1.id)
      assert :ok = mod.touch(reg, [{rec.id, DateTime.add(measured, 5, :second)}])
      assert rec.id in Enum.map(mod.stats_candidates(reg, 100_000), & &1.id)

      # A deleted record frees its key for a new database with a new identity.
      assert {:ok, %{state: :deleted}} = mod.update(reg, rec.id, 4, %{state: :deleted})
      assert mod.fetch(reg, tenant, "a") == :error
      assert mod.count_live(reg, tenant) == 1
      assert {:ok, again} = mod.insert(reg, new(tenant, "a"))
      assert again.id != rec.id
      assert {:ok, %{state: :deleted}} = mod.fetch_by_id(reg, rec.id)
    end
  end
end
