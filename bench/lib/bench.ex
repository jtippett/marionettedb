defmodule Bench.Repo do
  use Ecto.Repo, otp_app: :bench, adapter: Ecto.Adapters.MyXQL
end

defmodule Bench.Migration do
  use Ecto.Migration
  def up, do: MarionetteDB.Registry.Ecto.Migration.up()
  def down, do: MarionetteDB.Registry.Ecto.Migration.down()
end

defmodule Bench do
  @moduledoc "Helpers for the capacity benchmark. It drives the real library against the server on 127.0.0.1:3307."

  @instance Bench.VDB

  def instance, do: @instance

  def start(opts \\ []) do
    {:ok, _} =
      Bench.Repo.start_link(
        hostname: "127.0.0.1",
        port: 3307,
        username: "root",
        password: "spike-root",
        database: "bench_registry",
        pool_size: 40,
        log: false
      )

    Ecto.Migrator.up(Bench.Repo, 1, Bench.Migration, log: false)

    {:ok, _} =
      MarionetteDB.start_link(
        [
          name: @instance,
          registry: {MarionetteDB.Registry.Ecto, Bench.Repo},
          master_key: "bench-master-key-bench-master-key-0123456789",
          host: [
            id: "ryzen",
            hostname: "127.0.0.1",
            port: 3307,
            # The benchmark server uses the certificate MariaDB generates for itself.
            ssl: [verify: :verify_none],
            allow_insecure_tls: true,
            account_host: "127.0.0.1",
            provisioner: [username: "vdb_prov", password: "prov-pw"],
            canceller: [username: "vdb_cancel", password: "cancel-pw"],
            reader: [username: "vdb_reader", password: "reader-pw"]
          ],
          policy: Keyword.merge([max_concurrent_executions: 1_500], Keyword.get(opts, :policy, [])),
          maintenance_interval_ms: Keyword.get(opts, :maintenance_interval_ms),
          reconcile_interval_ms: nil
        ] ++ Keyword.take(opts, [:export_destinations])
      )

    :ok
  end

  def context(i), do: MarionetteDB.Context.new(@instance, tenant_id: "bench-#{i}")

  @doc "Opens the first `n` benchmark databases. Returns `[{context, handle}]`."
  def tenants(n, offset \\ 0) do
    (offset + 1)..(offset + n)
    |> Task.async_stream(
      fn i ->
        ctx = context(i)
        {:ok, db} = MarionetteDB.open(ctx, "main")
        {ctx, db}
      end,
      max_concurrency: 32,
      timeout: 60_000
    )
    |> Enum.map(fn {:ok, pair} -> pair end)
  end

  def percentiles([]), do: "no samples"

  def percentiles(micros) do
    sorted = Enum.sort(micros)
    n = length(sorted)
    at = fn p -> Enum.at(sorted, min(n - 1, trunc(n * p))) / 1000 end

    "n=#{String.pad_leading(Integer.to_string(n), 6)}  p50 #{f(at.(0.50))}  p95 #{f(at.(0.95))}  p99 #{f(at.(0.99))}  max #{f(List.last(sorted) / 1000)} ms"
  end

  defp f(ms), do: ms |> Float.round(1) |> Float.to_string() |> String.pad_leading(7)

  @doc """
  Runs `fun.(tenant)` from one process per tenant until `seconds` have passed.
  With `interval_ms` each tenant paces itself; without, it loops as fast as it can.
  Returns `[{microseconds, outcome}]` where outcome is `:ok` or an error category.
  """
  def load(tenants, seconds, interval_ms, fun) do
    deadline = System.monotonic_time(:millisecond) + seconds * 1000

    tenants
    |> Enum.map(fn tenant ->
      Task.async(fn ->
        if interval_ms, do: Process.sleep(:rand.uniform(interval_ms))
        loop(tenant, deadline, interval_ms, fun, [])
      end)
    end)
    |> Task.await_many(:infinity)
    |> List.flatten()
  end

  defp loop(tenant, deadline, interval_ms, fun, acc) do
    started = System.monotonic_time(:microsecond)

    if div(started, 1000) >= deadline do
      acc
    else
      outcome = outcome(fun.(tenant))
      took = System.monotonic_time(:microsecond) - started
      if interval_ms, do: Process.sleep(max(interval_ms - div(took, 1000), 0))
      loop(tenant, deadline, interval_ms, fun, [{took, outcome} | acc])
    end
  end

  def outcome({:ok, _}), do: :ok
  def outcome({:error, %MarionetteDB.Error{category: category}}), do: category
  def outcome(other), do: other

  def summary(samples) do
    ok = for {us, :ok} <- samples, do: us
    errors = samples |> Enum.reject(&(elem(&1, 1) == :ok)) |> Enum.frequencies_by(&elem(&1, 1))
    percentiles(ok) <> if(errors == %{}, do: "", else: "  errors #{inspect(errors)}")
  end

  def section(title), do: IO.puts("\n## #{title}\n")
  def line(label, text), do: IO.puts("  #{String.pad_trailing(label, 44)} #{text}")
end
