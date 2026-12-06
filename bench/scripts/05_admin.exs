# Cost of the administrative and background operations on a host holding 50,000 other databases.
import Bench
alias MarionetteDB.{Admin, Reconciler, Stats}
File.mkdir_p!("/tmp/vdb-bench-exports")
start(export_destinations: %{local: {MarionetteDB.Export.File, dir: "/tmp/vdb-bench-exports"}})
instance = MarionetteDB.Instance.fetch!(instance())
admin = Admin.Context.new(instance(), principal: "bench", capabilities: [:inventory, :read_content, :operate])
[{_, a}, {_, b} | _] = tenants(2)
time = fn label, fun ->
  {us, result} = :timer.tc(fun)
  line(label, "#{Float.round(us / 1000, 1)} ms")
  result
end

section("Administration")
{:ok, %{databases: page}} = time.("inventory page of 1,000:", fn -> Admin.list(admin, limit: 1000) end)
line("", "#{length(page)} records")
time.("get one:", fn -> Admin.get(admin, a.id) end)
time.("measure one database:", fn -> Admin.stats(admin, a.id) end)
time.("describe one database (10 tables):", fn -> Admin.describe(admin, a.id) end)

time.("read-only SQL joining two databases:", fn ->
  {:ok, _} =
    Admin.query(admin, "SELECT COUNT(*) FROM {{a}}.t1 x JOIN {{b}}.t1 y ON y.id = x.id", [],
      databases: %{"a" => a.id, "b" => b.id}
    )
end)

{:ok, export} = time.("export one database:", fn -> Admin.export(admin, a.id, :local) end)
line("", inspect(Map.delete(export, :location)))

section("Background work")
n = time.("measure a batch (up to 100 databases):", fn -> Stats.collect(instance) end)
line("", "#{n} measured")
{:ok, findings} = time.("reconcile the whole host:", fn -> Reconciler.run(instance) end)
line("", inspect(Enum.frequencies_by(findings, &{&1.kind, &1.action})))
