# Kills the storage host under write load through the gateway and checks every acknowledged insert afterwards.
import Bench
start()
writers = tenants(64, 200)
table = "crash_#{System.os_time(:second)}"
for {ctx, db} <- writers, do: {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE #{table} (id BIGINT PRIMARY KEY)")
seq = :counters.new(1, [])
log = :ets.new(:log, [:public, :bag])

write = fn {ctx, db} ->
  :counters.add(seq, 1, 1)
  id = :counters.get(seq, 1)
  result = MarionetteDB.query(db, ctx, "INSERT INTO #{table} VALUES (?)", [id])
  :ets.insert(log, {db.id, id, outcome(result), System.monotonic_time(:millisecond)})
  result
end

section("64 databases inserting through the gateway; the server is killed after 5 s")
parent = self()

spawn(fn ->
  Process.sleep(5_000)
  killed = System.monotonic_time(:millisecond)
  {_, 0} = System.cmd("podman", ~w(kill --signal KILL vdb-spike))
  {_, 0} = System.cmd("podman", ~w(start vdb-spike))
  send(parent, {:killed, killed})
end)

samples = load(writers, 40, nil, write)
killed = receive do: ({:killed, at} -> at)
rows = :ets.tab2list(log)
first_refusal = rows |> Enum.filter(fn {_, _, o, _} -> o != :ok end) |> Enum.map(&elem(&1, 3)) |> Enum.min()
first_ok_after = rows |> Enum.filter(fn {_, _, o, at} -> o == :ok and at > first_refusal end) |> Enum.map(&elem(&1, 3)) |> Enum.min()
line("requests:", summary(samples))
line("from the kill to the first success after it:", "#{first_ok_after - killed} ms")

section("Verification")
present =
  for {ctx, db} <- writers, into: %{} do
    {:ok, %{rows: [[n]]}} = MarionetteDB.query(db, ctx, "SELECT COUNT(*) FROM #{table}")
    {:ok, %{rows: ids}} = MarionetteDB.query(db, ctx, "SELECT id FROM #{table} WHERE id > ? ORDER BY id DESC LIMIT 1000", [0])
    {db.id, {n, MapSet.new(List.flatten(ids))}}
  end

acked = Enum.filter(rows, &(elem(&1, 2) == :ok))
acked_by_db = Enum.frequencies_by(acked, &elem(&1, 0))
unknown = Enum.filter(rows, &(elem(&1, 2) == :outcome_unknown))
refused = rows |> Enum.reject(&(elem(&1, 2) in [:ok, :outcome_unknown])) |> Enum.frequencies_by(&elem(&1, 2))

# Every acknowledged insert must be there; rows beyond the acknowledged ones must be explained by unknown outcomes.
lost =
  Enum.sum(
    for {id, {count, _}} <- present do
      max(Map.get(acked_by_db, id, 0) - count, 0)
    end
  )

extra = Enum.sum(for {id, {count, _}} <- present, do: max(count - Map.get(acked_by_db, id, 0), 0))
line("acknowledged inserts:", "#{length(acked)}")
line("acknowledged inserts missing afterwards:", "#{lost}")
line("reported as outcome unknown:", "#{length(unknown)}, of which #{extra} were in fact applied")
line("refused during the outage:", inspect(refused))
for {ctx, db} <- writers, do: MarionetteDB.query(db, ctx, "DROP TABLE #{table}")
