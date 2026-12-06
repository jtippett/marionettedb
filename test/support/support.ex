defmodule VirtualDB.TestSupport do
  @moduledoc false
  alias VirtualDB.Adapter.MariaDB.Conn
  alias VirtualDB.{Host, Instance}

  def host_opts do
    [
      id: "test-host",
      hostname: "127.0.0.1",
      port: 3307,
      ssl: [verify: :verify_none],
      account_host: "%",
      provisioner: [username: "vdb_prov", password: "prov-pw"],
      canceller: [username: "vdb_cancel", password: "cancel-pw"]
    ]
  end

  def master_key, do: "test-master-key-test-master-key-0123456789"

  @doc "Runs trusted SQL as root."
  def root!(sql) do
    {:ok, conn} = Conn.connect(Host.new(host_opts()), "root", "test-root", nil)

    try do
      case Conn.command(conn, sql) do
        {:ok, result} -> result
        {:error, e} -> raise "root SQL failed: #{inspect(e)}"
      end
    after
      Conn.close(conn)
    end
  end

  @doc "The registry record behind a handle."
  def record(instance_name, db) do
    {:ok, record} = Instance.registry(Instance.fetch!(instance_name), :fetch_by_id, [db.id])
    record
  end

  @doc "Logs in directly as the tenant account, with no gateway in the way."
  def direct(instance_name, db) do
    instance = Instance.fetch!(instance_name)
    record = record(instance_name, db)
    Conn.connect(instance.host, record.physical_name, Instance.secret(instance, record), record.physical_name)
  end

  @doc "Runs raw SQL directly as the tenant and returns the adapter's result."
  def direct_sql(instance_name, db, sql) do
    {:ok, conn} = direct(instance_name, db)

    try do
      Conn.command(conn, sql)
    after
      Conn.close(conn)
    end
  end

  def unique(prefix \\ "k"),
    do: "#{prefix}-#{System.unique_integer([:positive])}-#{:rand.uniform(1_000_000_000)}"
end
