# Durability check around a crash.
#   mix run scripts/09_writeload.exs load SECONDS   -- 64 tenants insert rows; every acknowledged insert is logged
#   mix run scripts/09_writeload.exs verify         -- after recovery, compare stored rows with acknowledged inserts
import Spike
names = "results/tenants.txt" |> File.read!() |> String.split("\n", trim: true) |> Enum.take(64)
ack = "results/acks.txt"
case System.argv() do
  ["load", secs] ->
    File.rm(ack)
    deadline = System.monotonic_time(:millisecond) + String.to_integer(secs) * 1000
    names
    |> Task.async_stream(fn name ->
      f = File.open!(ack, [:append])
      try do
        {:ok, cl} = login(tenant_opts(name))
        {:ok, _} = MyXQL.Client.com_query(cl, "CREATE TABLE IF NOT EXISTS wl (id BIGINT PRIMARY KEY, v VARCHAR(100))")
        {:ok, _} = MyXQL.Client.com_query(cl, "DELETE FROM wl")
        Stream.iterate(1, &(&1 + 1))
        |> Enum.reduce_while(0, fn i, _ ->
          case MyXQL.Client.com_query(cl, "INSERT INTO wl VALUES (#{i}, REPEAT('w', 100))") do
            {:ok, {:ok_packet, _, _, _, _, _}} ->
              IO.write(f, "#{name} #{i}\n")
              if rem(i, 50) == 0, do: MyXQL.Client.com_query(cl, "CREATE TABLE IF NOT EXISTS wl_#{i} (id INT)")
              if System.monotonic_time(:millisecond) > deadline, do: {:halt, i}, else: {:cont, i}
            _ -> {:halt, i}
          end
        end)
      rescue
        _ -> :lost
      catch
        _, _ -> :lost
      end
    end, max_concurrency: 64, timeout: :infinity)
    |> Stream.run()
  ["verify"] ->
    acked = ack |> File.stream!() |> Enum.reduce(%{}, fn line, m -> [n, i] = String.split(line); Map.put(m, n, String.to_integer(i)) end)
    root = open(root_opts())
    results = for {name, last} <- acked do
      [[count, mx]] = MyXQL.query!(root, "SELECT COUNT(*), COALESCE(MAX(id), 0) FROM `#{name}`.wl").rows
      {name, last, count, mx}
    end
    lost = Enum.filter(results, fn {_, last, count, _} -> count < last end)
    extra = Enum.count(results, fn {_, last, count, _} -> count > last end)
    total = results |> Enum.map(&elem(&1, 1)) |> Enum.sum()
    IO.puts("  tenants written: #{length(results)}, acknowledged inserts: #{total}")
    IO.puts("  tenants missing an acknowledged row: #{length(lost)}   tenants with one unacknowledged row stored: #{extra}")
    for {n, last, count, _} <- Enum.take(lost, 5), do: IO.puts("    LOST #{n}: acknowledged #{last}, stored #{count}")
end
