defmodule VirtualDB.RegistryTest do
  use ExUnit.Case, async: false

  alias VirtualDB.Registry.Record

  setup_all do
    {:ok, memory} = VirtualDB.Registry.Memory.start_link()
    %{registries: [{VirtualDB.Registry.Memory, memory}, {VirtualDB.Registry.Ecto, VirtualDB.TestRepo}]}
  end

  defp new(tenant, key) do
    %Record{
      id: Base.encode16(:crypto.strong_rand_bytes(16), case: :lower),
      tenant_id: tenant,
      external_key: key,
      host_id: "h",
      physical_name: VirtualDB.Credentials.new_physical_name(),
      created_at: DateTime.utc_now()
    }
  end

  test "both implementations satisfy the registry contract", %{registries: registries} do
    for {mod, reg} <- registries do
      tenant = VirtualDB.TestSupport.unique("tenant")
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

      # A deleted record frees its key for a new database with a new identity.
      assert {:ok, %{state: :deleted}} = mod.update(reg, rec.id, 2, %{state: :deleted})
      assert mod.fetch(reg, tenant, "a") == :error
      assert mod.count_live(reg, tenant) == 1
      assert {:ok, again} = mod.insert(reg, new(tenant, "a"))
      assert again.id != rec.id
      assert {:ok, %{state: :deleted}} = mod.fetch_by_id(reg, rec.id)
    end
  end
end
