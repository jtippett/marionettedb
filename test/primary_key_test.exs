defmodule MarionetteDB.PrimaryKeyTest do
  @moduledoc """
  `require_primary_keys`. The server variable it checks is server-wide, so this
  module is not async: ExUnit runs it alone, after the async modules, and it
  puts the variable back however the test ends.
  """
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.Adapter.MariaDB
  alias MarionetteDB.{Context, Error, Host}

  setup do
    %{rows: [[before]]} = root!("SELECT @@GLOBAL.innodb_force_primary_key")
    on_exit(fn -> root!("SET GLOBAL innodb_force_primary_key = #{before}") end)
    root!("SET GLOBAL innodb_force_primary_key = OFF")
    %{strict: Host.new(Keyword.put(host_opts(), :require_primary_keys, true))}
  end

  test "start-up fails with a clear message when the variable is off", %{strict: strict} do
    assert {:error, [problem]} = MariaDB.check_host(strict)
    assert problem =~ "innodb_force_primary_key must be ON"

    assert {:error, {{%ArgumentError{message: message}, _}, _}} =
             start_supervised(
               {MarionetteDB,
                name: VDB.StrictOff,
                registry: {MarionetteDB.Registry.Memory, nil},
                host: strict,
                master_key: master_key(),
                maintenance_interval_ms: nil}
             )

    assert message =~ "innodb_force_primary_key must be ON"

    # Without the option nothing changes for existing users.
    assert :ok = MariaDB.check_host(Host.new(host_opts()))
  end

  test "migration preserves foreign keys and the retry ledger when primary keys are required" do
    root!("SET GLOBAL innodb_force_primary_key = ON")
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    {:ok, db} = MarionetteDB.open(ctx, "pk", create: true)
    init = {"1", "CREATE TABLE parent (id INT PRIMARY KEY)"}
    assert {:ok, %{applied: ["1"]}} = MarionetteDB.migrate(db, ctx, [init])
    insert = "INSERT INTO parent VALUES (1)"
    assert {:ok, original} = MarionetteDB.query(db, ctx, insert, [], retry_key: "one")

    child = {"2", "CREATE TABLE child (id INT PRIMARY KEY, FOREIGN KEY (id) REFERENCES parent(id))"}
    assert {:ok, %{applied: ["2"]}} = MarionetteDB.migrate(db, ctx, [init, child])
    assert {:ok, ^original} = MarionetteDB.query(db, ctx, insert, [], retry_key: "one")
    assert {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO child VALUES (1)")
    assert {:error, %Error{code: 1452}} = MarionetteDB.query(db, ctx, "INSERT INTO child VALUES (2)")
  end

  test "with the variable on, the check passes and tables need a primary key", %{strict: strict} do
    root!("SET GLOBAL innodb_force_primary_key = ON")
    assert :ok = MariaDB.check_host(strict)

    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    {:ok, db} = MarionetteDB.open(ctx, "pk", create: true)

    assert {:error, %Error{code: 1173}} = MarionetteDB.query(db, ctx, "CREATE TABLE nopk (n INT)")
    assert {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE haspk (n INT PRIMARY KEY)")

    # The retry-key table has a primary key of its own.
    assert {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO haspk VALUES (1)", [], retry_key: "pk")
  end
end
