defmodule Spike do
  @moduledoc "Helpers for the MarionetteDB engine spike. Throwaway code."

  @host "127.0.0.1"
  @port 3307
  @master "spike-master-key"

  def base(ssl \\ true) do
    [hostname: @host, port: @port] ++ if(ssl, do: [ssl: [verify: :verify_none]], else: [])
  end

  def secret(name, version \\ 1) do
    :crypto.mac(:hmac, :sha256, @master, "host1|#{name}|#{version}")
    |> Base.url_encode64(padding: false)
  end

  def new_name, do: "vdb" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)

  def root_opts, do: base() ++ [username: "root", password: "spike-root"]
  def tenant_opts(name, ssl \\ true),
    do: base(ssl) ++ [username: name, password: secret(name), database: name]

  @doc "Open a single high-level MyXQL connection that never reconnects."
  def open(opts) do
    Process.flag(:trap_exit, true)
    {:ok, pid} = MyXQL.start_link(opts ++ [pool_size: 1, backoff_type: :stop, max_restarts: 0])
    pid
  end

  def close(pid) do
    try do
      GenServer.stop(pid, :normal, 2000)
    catch
      _, _ -> :ok
    end
  end

  @doc "Low-level login. Returns {:ok, client} or {:error, text}."
  def login(opts) do
    try do
      case MyXQL.Client.connect(opts) do
        {:ok, client} -> {:ok, client}
        {:error, {:err_packet, code, msg}} -> {:error, "ERR #{code}: #{msg}"}
        {:error, other} -> {:error, "ERR #{inspect(other)}"}
      end
    rescue
      e -> {:error, "DRIVER CRASH #{inspect(e.__struct__)}"}
    end
  end

  def logout(client) do
    {mod, sock} = client.sock
    mod.close(sock)
  end

  @grants "SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, REFERENCES"

  def provision(root, name, opts \\ []) do
    grants = Keyword.get(opts, :grants, @grants)
    limits = Keyword.get(opts, :limits, "MAX_USER_CONNECTIONS 1 MAX_STATEMENT_TIME 10")
    text = [query_type: :text]

    MyXQL.query!(root, "CREATE DATABASE IF NOT EXISTS `#{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_uca1400_ai_ci", [], text)

    MyXQL.query!(
      root,
      "CREATE OR REPLACE USER '#{name}'@'127.0.0.1' IDENTIFIED BY '#{secret(name)}' REQUIRE SSL WITH #{limits}",
      [],
      text
    )

    MyXQL.query!(root, "GRANT #{grants} ON `#{name}`.* TO '#{name}'@'127.0.0.1'", [], text)
    name
  end

  def section(title), do: IO.puts("\n## #{title}\n")

  def note(text), do: IO.puts("  -- #{text}")

  def probe(conn, sql, params \\ [], opts \\ []) do
    opts = Keyword.put_new(opts, :timeout, 60_000)
    {label, opts} = Keyword.pop(opts, :label)

    r =
      try do
        MyXQL.query(conn, sql, params, opts)
      catch
        kind, e -> {:caught, {kind, e}}
      end

    shown = (label || sql) |> String.replace(~r/\s+/, " ") |> String.slice(0, 110)
    IO.puts("  #{String.pad_trailing(shown, 112)} => #{fmt(r)}")
    r
  end

  def fmt({:ok, %MyXQL.Result{rows: nil} = r}),
    do: "OK affected=#{r.num_rows} warnings=#{r.num_warnings}"

  def fmt({:ok, %MyXQL.Result{} = r}),
    do: "OK rows=#{r.num_rows} warnings=#{r.num_warnings} #{inspect(Enum.take(r.rows, 4), limit: 16, printable_limit: 90)}"

  def fmt({:ok, list}) when is_list(list), do: "OK MULTI #{length(list)} results"

  def fmt({:error, %MyXQL.Error{mysql: %{code: c, name: n}, message: m}}),
    do: "ERR #{c} #{n}: #{m |> String.replace(~r/\s+/, " ") |> String.slice(0, 150)}"

  def fmt({:error, e}) when is_exception(e),
    do: "ERR #{e |> Exception.message() |> String.replace(~r/\s+/, " ") |> String.slice(0, 170)}"

  def fmt(other), do: "?? #{inspect(other, limit: 12, printable_limit: 160)}"

  def percentiles(samples_us) do
    s = Enum.sort(samples_us)
    n = length(s)
    at = fn p -> Enum.at(s, min(n - 1, trunc(n * p))) / 1000 end
    "n=#{n} p50=#{f(at.(0.5))}ms p95=#{f(at.(0.95))}ms p99=#{f(at.(0.99))}ms max=#{f(List.last(s) / 1000)}ms"
  end

  defp f(x), do: :erlang.float_to_binary(x * 1.0, decimals: 2)
end
