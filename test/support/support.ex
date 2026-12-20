defmodule MarionetteDB.TestSupport do
  @moduledoc false
  alias MarionetteDB.Adapter.MariaDB.Conn
  alias MarionetteDB.{Host, Instance}

  # The same variables choose the server in test/support/db.sh.
  def port, do: String.to_integer(System.get_env("MARIONETTEDB_TEST_PORT", "3307"))
  def container, do: System.get_env("MARIONETTEDB_TEST_CONTAINER", "marionettedb-test")

  def host_opts do
    [
      id: "test-host",
      # The test server's certificate names "localhost"; see test/support/db.sh.
      hostname: "localhost",
      port: port(),
      ssl: [cacertfile: tls_file("ca.pem")],
      account_host: "%",
      provisioner: [username: "vdb_prov", password: "prov-pw"],
      canceller: [username: "vdb_cancel", password: "cancel-pw"],
      reader: [username: "vdb_reader", password: "reader-pw"]
    ]
  end

  def tls_file(name), do: Path.join([__DIR__, "tls", name])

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

  @doc "Logs in directly as one of the tenant's accounts (`:write` or `:read`), with no gateway in the way."
  def direct(instance_name, db, access \\ :write) do
    instance = Instance.fetch!(instance_name)
    record = record(instance_name, db)

    Conn.connect(
      instance.host,
      MarionetteDB.Credentials.account_name(record.physical_name, access),
      elem(Instance.secret(instance, record, access), 1),
      record.physical_name
    )
  end

  @doc "Runs raw SQL directly as the tenant and returns the adapter's result."
  def direct_sql(instance_name, db, sql, access \\ :write) do
    {:ok, conn} = direct(instance_name, db, access)

    try do
      Conn.command(conn, sql)
    after
      Conn.close(conn)
    end
  end

  @doc "Runs a block of SQL statements as root through the server's own client, as an operator would."
  def root_client!(database, sql) do
    {out, status} =
      System.cmd(
        "docker",
        ["exec", "-i", container() | ~w(mariadb -h127.0.0.1 -uroot -ptest-root --batch --raw)] ++
          [database, "-e", sql],
        stderr_to_stdout: true
      )

    status == 0 or raise "mariadb client failed: #{out}"
    out
  end

  def export_dir, do: Path.join(System.tmp_dir!(), "marionettedb-test-exports")

  def unique(prefix \\ "k"),
    do: "#{prefix}-#{System.unique_integer([:positive])}-#{:rand.uniform(1_000_000_000)}"
end

defmodule MarionetteDB.TestSupport.FlakyRegistry do
  @moduledoc false
  # The in-memory registry behind a switch: while the flag is set every call raises,
  # as a registry whose database cannot be reached does.
  @behaviour MarionetteDB.Registry
  alias MarionetteDB.Registry.Memory

  for {name, arity} <- [
        fetch: 3,
        fetch_by_id: 2,
        insert: 2,
        update: 4,
        count_live: 2,
        touch: 2,
        list: 2,
        stats_candidates: 2,
        put_stats: 3
      ] do
    args = Macro.generate_arguments(arity - 1, __MODULE__)

    @impl true
    def unquote(name)({memory, flag}, unquote_splicing(args)) do
      if :atomics.get(flag, 1) == 1, do: raise(RuntimeError, "registry connection refused")
      apply(Memory, unquote(name), [memory, unquote_splicing(args)])
    end
  end
end
