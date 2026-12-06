defmodule MarionetteDB.IsolationTest do
  @moduledoc """
  The security boundary's own test. Every statement here is sent directly to
  MariaDB as a tenant account, with no gateway and no filter. If isolation only
  held because of the filter, these would fail.
  """
  use ExUnit.Case, async: true

  import MarionetteDB.TestSupport
  alias MarionetteDB.Context

  setup_all do
    a_ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    b_ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    {:ok, a} = MarionetteDB.open(a_ctx, "a", create: true)
    {:ok, b} = MarionetteDB.open(b_ctx, "b", create: true)
    {:ok, _} = MarionetteDB.query(b, b_ctx, "CREATE TABLE secrets (id INT PRIMARY KEY, v TEXT)")
    {:ok, _} = MarionetteDB.query(b, b_ctx, "INSERT INTO secrets VALUES (1, 'b-secret')")
    {:ok, _} = MarionetteDB.query(a, a_ctx, "CREATE TABLE own (id INT PRIMARY KEY)")

    %{
      a: a,
      b: b,
      b_ctx: b_ctx,
      b_name: record(VDB.Test, b).physical_name,
      a_name: record(VDB.Test, a).physical_name
    }
  end

  defp denied?(result),
    do: match?({:error, {:engine, code, _}} when code in [1044, 1045, 1142, 1143, 1227, 1095, 1370], result)

  test "a tenant cannot touch another tenant's data", %{a: a, b: b, b_ctx: b_ctx, b_name: b_name} do
    for sql <- [
          "SELECT * FROM `#{b_name}`.secrets",
          "INSERT INTO `#{b_name}`.secrets VALUES (2, 'x')",
          "UPDATE `#{b_name}`.secrets SET v = 'x'",
          "DELETE FROM `#{b_name}`.secrets",
          "DROP TABLE `#{b_name}`.secrets",
          "TRUNCATE TABLE `#{b_name}`.secrets",
          "ALTER TABLE `#{b_name}`.secrets ADD COLUMN z INT",
          "CREATE TABLE `#{b_name}`.planted (id INT)",
          "CREATE INDEX i ON `#{b_name}`.secrets (id)",
          "RENAME TABLE own TO `#{b_name}`.own",
          "RENAME TABLE `#{b_name}`.secrets TO stolen",
          "CREATE TABLE copy AS SELECT * FROM `#{b_name}`.secrets",
          "CREATE TABLE fk (id INT PRIMARY KEY, s INT, FOREIGN KEY (s) REFERENCES `#{b_name}`.secrets(id))",
          "SELECT * FROM own WHERE id IN (SELECT id FROM `#{b_name}`.secrets)",
          "DROP DATABASE `#{b_name}`",
          "USE `#{b_name}`",
          "SHOW TABLES FROM `#{b_name}`",
          "SHOW CREATE TABLE `#{b_name}`.secrets",
          "HANDLER `#{b_name}`.secrets OPEN"
        ] do
      assert denied?(direct_sql(VDB.Test, a, sql)), "not denied: #{sql}"
    end

    assert {:ok, %{rows: [[1, "b-secret"]]}} = MarionetteDB.query(b, b_ctx, "SELECT * FROM secrets")
  end

  test "a tenant cannot read accounts, grants or the control plane", %{a: a, b_name: b_name} do
    for sql <- [
          "SELECT * FROM mysql.user",
          "SELECT * FROM mysql.global_priv",
          "SELECT * FROM mysql.db",
          "SHOW GRANTS FOR '#{b_name}'@'%'",
          "SHOW CREATE USER '#{b_name}'@'%'",
          "SELECT * FROM marionettedb_registry_test.marionettedb_databases"
        ] do
      assert denied?(direct_sql(VDB.Test, a, sql)), "not denied: #{sql}"
    end
  end

  test "a tenant cannot escalate, administer or reach the filesystem", %{a: a, a_name: a_name, b_name: b_name} do
    for sql <- [
          "GRANT SELECT ON *.* TO '#{a_name}'@'%'",
          "GRANT SELECT ON `#{a_name}`.* TO '#{b_name}'@'%'",
          "CREATE USER 'evil'@'%' IDENTIFIED BY 'x'",
          "CREATE DATABASE vdb000000000000000000000000",
          "SET GLOBAL max_connections = 1",
          "SET SESSION enforce_storage_engine = NULL",
          "SHUTDOWN",
          "FLUSH PRIVILEGES",
          "INSTALL SONAME 'ha_blackhole'",
          "SELECT 1 INTO OUTFILE '/tmp/vdb-test-out'",
          "LOAD DATA INFILE '/etc/passwd' INTO TABLE own",
          "CREATE VIEW v AS SELECT * FROM own",
          "CREATE TRIGGER tr BEFORE INSERT ON own FOR EACH ROW SET NEW.id = 1",
          "CREATE PROCEDURE pr() SELECT 1",
          "CREATE EVENT ev ON SCHEDULE EVERY 1 HOUR DO SELECT 1",
          "CREATE TEMPORARY TABLE tmp1 (id INT)",
          "LOCK TABLES own WRITE",
          "SHOW ENGINE INNODB STATUS",
          "SELECT COUNT(*) FROM information_schema.innodb_trx"
        ] do
      assert denied?(direct_sql(VDB.Test, a, sql)), "not denied: #{sql}"
    end

    assert {:ok, %{rows: [[nil]]}} = direct_sql(VDB.Test, a, "SELECT LOAD_FILE('/etc/passwd')")

    assert {:error, {:engine, 4166, _}} =
             direct_sql(VDB.Test, a, "LOAD DATA LOCAL INFILE '/etc/passwd' INTO TABLE own")
  end

  test "errors do not reveal whether another database exists", %{a: a, b_name: b_name} do
    assert {:error, {:engine, real, _}} = direct_sql(VDB.Test, a, "SELECT * FROM `#{b_name}`.secrets")

    assert {:error, {:engine, ^real, _}} =
             direct_sql(VDB.Test, a, "SELECT * FROM vdbffffffffffffffffffffffff.secrets")

    assert {:error, {:engine, use_code, _}} = direct_sql(VDB.Test, a, "USE `#{b_name}`")
    assert {:error, {:engine, ^use_code, _}} = direct_sql(VDB.Test, a, "USE vdbffffffffffffffffffffffff")
  end

  test "a tenant sees only itself in the catalogue and the process list", %{a: a, a_name: a_name} do
    assert {:ok, %{rows: dbs}} = direct_sql(VDB.Test, a, "SHOW DATABASES")
    assert Enum.sort(List.flatten(dbs)) == ["information_schema", a_name]

    assert {:ok, %{rows: schemas}} =
             direct_sql(
               VDB.Test,
               a,
               "SELECT DISTINCT table_schema FROM information_schema.tables WHERE table_schema LIKE 'vdb%'"
             )

    assert schemas == [[a_name]]

    assert {:ok, %{rows: users}} =
             direct_sql(VDB.Test, a, "SELECT DISTINCT user FROM information_schema.processlist")

    assert users == [[a_name]]

    assert {:ok, %{rows: [[grantee]]}} =
             direct_sql(VDB.Test, a, "SELECT DISTINCT grantee FROM information_schema.schema_privileges")

    assert grantee =~ a_name
  end

  test "a tenant cannot kill another tenant's session", %{a: a, b: b} do
    {:ok, b_conn} = direct(VDB.Test, b)
    id = MarionetteDB.Adapter.MariaDB.Conn.connection_id(b_conn)
    assert denied?(direct_sql(VDB.Test, a, "KILL #{id}"))
    assert {:ok, _} = MarionetteDB.Adapter.MariaDB.Conn.command(b_conn, "SELECT 1")
    MarionetteDB.Adapter.MariaDB.Conn.close(b_conn)
  end

  test "tables are always InnoDB, whatever the tenant asks for", %{a: a} do
    for engine <- ~w(MEMORY MyISAM Aria CSV) do
      _ = direct_sql(VDB.Test, a, "SET SESSION sql_mode = ''")

      _ =
        direct_sql(
          VDB.Test,
          a,
          "CREATE TABLE IF NOT EXISTS eng_#{String.downcase(engine)} (id INT NOT NULL) ENGINE=#{engine}"
        )
    end

    assert {:ok, %{rows: engines}} =
             direct_sql(
               VDB.Test,
               a,
               "SELECT DISTINCT engine FROM information_schema.tables WHERE table_schema = DATABASE()"
             )

    assert engines == [["InnoDB"]]
  end

  test "the account has exactly the intended grants and one connection", %{a: a, a_name: a_name} do
    assert {:ok, %{rows: grants}} = direct_sql(VDB.Test, a, "SHOW GRANTS")
    grants = List.flatten(grants)
    assert length(grants) == 2

    assert Enum.any?(
             grants,
             &(&1 =~ "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `#{a_name}`.*")
           )

    assert Enum.any?(grants, &(&1 =~ "REQUIRE SSL" and &1 =~ "MAX_USER_CONNECTIONS 1"))

    {:ok, held} = direct(VDB.Test, a)
    assert {:error, {:engine, 1226, _}} = direct(VDB.Test, a)
    MarionetteDB.Adapter.MariaDB.Conn.close(held)
  end

  test "the tenant account requires TLS", %{a: a} do
    instance = MarionetteDB.Instance.fetch!(VDB.Test)
    rec = record(VDB.Test, a)
    plain = %{instance.host | ssl: false}

    assert {:error, {:engine, 1045, _}} =
             MarionetteDB.Adapter.MariaDB.Conn.connect(
               plain,
               rec.physical_name,
               elem(MarionetteDB.Instance.secret(instance, rec), 1),
               rec.physical_name
             )
  end
end
