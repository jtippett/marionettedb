defmodule MarionetteDB.MigrateTest do
  @moduledoc "Migrations against a real server: what they do, to whom, and what they leave behind."
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  import MarionetteDB.TestSupport.Migration
  alias MarionetteDB.{Admin, Context, Error, Instance, Reconciler}
  alias MarionetteDB.Adapter.MariaDB.{Conn, Hold}

  @moduletag timeout: 120_000

  setup do
    tenant = unique("tenant")
    ctx = Context.new(VDB.Test, tenant_id: tenant)
    {:ok, db} = MarionetteDB.open(ctx, "main", create: true)

    %{
      ctx: ctx,
      db: db,
      # The same tenant, through another gateway node.
      other: Context.new(VDB.Node2, tenant_id: tenant),
      name: record(VDB.Test, db).physical_name,
      admin:
        Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate, :read_content])
    }
  end

  defp q!(c, sql, params \\ []) do
    {:ok, result} = MarionetteDB.query(c.db, c.ctx, sql, params)
    result
  end

  defp rows(c, sql), do: q!(c, sql).rows

  defp migrate(c, files, opts \\ []), do: MarionetteDB.migrate(c.db, c.ctx, files, opts)

  defp names(c) do
    {:ok, applied} = MarionetteDB.migrations(c.db, c.ctx)
    Enum.map(applied, & &1.name)
  end

  # Everything a failed migration must leave alone.
  defp state(c) do
    tables =
      root!("SELECT table_name FROM information_schema.tables WHERE table_schema = '#{c.name}' ORDER BY 1").rows

    for [table] <- tables do
      quoted = "`#{c.name}`.`#{String.replace(table, "`", "``")}`"
      [[_, sum]] = root!("CHECKSUM TABLE #{quoted}").rows
      [[_, create]] = root!("SHOW CREATE TABLE #{quoted}").rows
      {table, sum, create}
    end
  end

  defp grants(name),
    do:
      root!(
        "SELECT User, JSON_SET(JSON_REMOVE(Priv, '$.password_last_changed'), '$.account_locked', COALESCE(JSON_VALUE(Priv, '$.account_locked'), 0) IN ('1', 'true')) FROM mysql.global_priv WHERE User LIKE '#{name}%' ORDER BY 1"
      ).rows ++ root!("SELECT * FROM mysql.db WHERE Db = '#{name}' ORDER BY User").rows

  @init {"migrations/0001_init.sql",
         "CREATE TABLE notes (id INT PRIMARY KEY AUTO_INCREMENT, body VARCHAR(99));\nINSERT INTO notes (body) VALUES ('a;b');"}

  # Exercise the real swap and settlement reads. Drop the first answer and
  # deterministically let another node acquire the lock before settlement.
  defmodule LostReply do
    alias MarionetteDB.Adapter.MariaDB

    def migrate({host, _next}, name, plan, ready, options, connected) do
      {:ok, ["2"], _} = MariaDB.migrate(host, name, plan, ready, options, connected)
      {:error, %{phase: :swap, error: {:network, :closed}}}
    end

    def settle_migration({host, next}, name, wait, connected) do
      next.()
      MariaDB.settle_migration(host, name, wait, connected)
    end
  end

  test "a lost swap answer is still success when a later migration settled first", c do
    first = [{"1", "CREATE TABLE t (id INT PRIMARY KEY)"}]
    second = first ++ [{"2", "INSERT INTO t VALUES (2)"}]
    third = second ++ [{"3", "INSERT INTO t VALUES (3)"}]
    assert {:ok, %{applied: ["1"]}} = migrate(c, first)

    next = fn ->
      assert {:ok, %{applied: ["3"]}} = MarionetteDB.migrate(c.db, c.other, third)
    end

    node = Instance.fetch!(VDB.Test)
    instance = %{node | adapter: LostReply, host: {node.host, next}}
    {:ok, files} = MarionetteDB.Migrations.parse(second, node.policy)
    limits = %{timeout_ms: 30_000, cancel_grace_ms: 300, max_rows: 100, max_result_bytes: 4096}

    result = MarionetteDB.Migrator.run(instance, record(VDB.Test, c.db), files, ["2"], limits)
    assert names(c) == ~w(1 2 3)
    assert rows(c, "SELECT id FROM t ORDER BY id") == [[2], [3]]
    assert result == {:ok, ["2"]}
    assert {:error, %Error{details: %{reason: :missing}}} = migrate(c, second)

    assert {:error, %Error{details: %{reason: :changed}}} =
             migrate(c, first ++ [{"2", "INSERT INTO t VALUES (99)"}] ++ [List.last(third)])
  end

  describe "a swap waiting behind a reader" do
    # A reader's transaction keeps the RENAME of the swap waiting. The database is
    # suspended or deleted meanwhile, and only then does the reader finish: the
    # swap must not happen after the call that suspended or deleted it returned.
    defp swap_queued_behind_reader(c, stop) do
      {:ok, _} = migrate(c, [@init])
      before = state(c)
      {:ok, reader} = Conn.connect(MarionetteDB.Host.new(host_opts()), "root", "test-root", nil)
      {:ok, _} = Conn.command(reader, "START TRANSACTION")
      {:ok, _} = Conn.command(reader, "SELECT * FROM `#{c.name}`.notes")

      task =
        Task.async(fn ->
          migrate(c, [@init, {"migrations/2.sql", "INSERT INTO notes (body) VALUES ('b')"}])
        end)

      wait_for(fn ->
        one!(
          "SELECT COUNT(*) FROM information_schema.processlist " <>
            "WHERE STATE = 'Waiting for table metadata lock' AND INFO LIKE '%RENAME TABLE%#{c.name}%'"
        ) == 1
      end)

      assert {:ok, _} = stop.()
      {:ok, _} = Conn.command(reader, "COMMIT")
      Conn.close(reader)

      assert {:error, %Error{category: :conflict}} = Task.await(task, 60_000)
      assert leftovers(c.name) == []
      before
    end

    test "is never made once suspend has returned", c do
      before = swap_queued_behind_reader(c, fn -> Admin.suspend(c.admin, c.db.id) end)
      assert state(c) == before
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)

      {:ok, _} = Admin.resume(c.admin, c.db.id)
      assert names(c) == ["migrations/0001_init.sql"]
      assert {:ok, %{applied: ["migrations/2.sql"]}} = migrate(c, [@init, {"migrations/2.sql", "SELECT 1"}])
    end

    test "is never made once delete has returned", c do
      before =
        swap_queued_behind_reader(c, fn ->
          Admin.delete(c.admin, c.db.id, confirmation: "main", retention_ms: 60_000)
        end)

      assert state(c) == before
      {:ok, _} = Admin.restore(c.admin, c.db.id)
      {:ok, _} = Admin.resume(c.admin, c.db.id)
      assert names(c) == ["migrations/0001_init.sql"]
    end
  end

  describe "suspensions at the same time" do
    # Each one ends any migration under way, and none ends another.
    defp suspend_together(c, n) do
      1..n
      |> Enum.map(fn _ -> Task.async(fn -> Admin.suspend(c.admin, c.db.id) end) end)
      |> Task.await_many(30_000)
    end

    test "all succeed on a database already suspended", c do
      {:ok, _} = Admin.suspend(c.admin, c.db.id)

      for trial <- 1..12 do
        results = suspend_together(c, 3)
        assert Enum.all?(results, &match?({:ok, _}, &1)), "trial #{trial}: #{inspect(results)}"
      end

      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
    end

    test "all succeed while a migration runs, which they end", c do
      {:ok, _} = migrate(c, [@init, {"n1", numbers()}])

      for trial <- 1..3 do
        task = Task.async(fn -> migrate(c, [@init, {"n1", numbers()}, {"n2", slow()}]) end)
        wait_for(fn -> running_file(c.name) end)
        results = suspend_together(c, 3)
        assert Enum.all?(results, &match?({:ok, _}, &1)), "trial #{trial}: #{inspect(results)}"
        # Its settling is waited for, not ended, so it can say what ended it.
        assert {:error, %Error{category: :conflict}} = Task.await(task, 60_000)
        assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
        assert leftovers(c.name) == []
        {:ok, _} = Admin.resume(c.admin, c.db.id)
        assert names(c) == ["migrations/0001_init.sql", "n1"]
      end
    end
  end

  describe "applying files" do
    test "runs new ones in order, records them, and runs nothing twice", c do
      second = {"migrations/0002_more.sql", "ALTER TABLE notes ADD n INT NOT NULL DEFAULT 7; -- done\n"}

      assert {:ok, []} = MarionetteDB.migrations(c.db, c.ctx)
      assert {:ok, %{applied: []}} = migrate(c, [])
      assert {:ok, %{applied: ["migrations/0001_init.sql"]}} = migrate(c, [@init])
      assert {:ok, %{applied: []}} = migrate(c, [@init])
      q!(c, "INSERT INTO notes (body) VALUES ('kept')")

      # Given in any order.
      assert {:ok, %{applied: ["migrations/0002_more.sql"]}} = migrate(c, [second, @init])
      assert {:ok, %{applied: []}} = migrate(c, [@init, second])
      assert rows(c, "SELECT * FROM notes ORDER BY id") == [[1, "a;b", 7], [2, "kept", 7]]

      assert {:ok, [first, _]} = MarionetteDB.migrations(c.db, c.ctx)
      assert first.name == "migrations/0001_init.sql"
      assert first.sha256 == :crypto.hash(:sha256, elem(@init, 1))
      assert abs(NaiveDateTime.diff(NaiveDateTime.utc_now(), first.applied_at)) < 60
      assert leftovers(c.name) == []
      # The other node sees the same, and has nothing to do.
      assert {:ok, %{applied: []}} = MarionetteDB.migrate(c.db, c.other, [@init, second])
    end

    test "applies several at once, each seeing the ones before", c do
      files =
        for n <- 1..12 do
          sql = if n == 1, do: "CREATE TABLE s (n INT)", else: "INSERT INTO s SELECT COUNT(*) FROM s"
          {"#{String.pad_leading("#{n}", 2, "0")}.sql", sql}
        end

      assert {:ok, %{applied: applied}} = migrate(c, Enum.shuffle(files))
      assert applied == Enum.map(files, &elem(&1, 0))
      assert names(c) == applied
      assert rows(c, "SELECT n FROM s ORDER BY n") == for(n <- 0..10, do: [n])
    end

    test "refuses changed, missing and early files before touching anything", c do
      two = {"migrations/0002.sql", "CREATE TABLE two (id INT)"}
      four = {"migrations/0004.sql", "CREATE TABLE four (id INT)"}
      {:ok, _} = migrate(c, [@init, two])
      before = state(c)

      {name, sql} = @init

      for {files, reason, file} <- [
            {[{name, sql <> "\n"}, two, four], :changed, name},
            {[@init, four], :missing, "migrations/0002.sql"},
            {[], :missing, name},
            {[@init, {"migrations/0001_later.sql", "SELECT 1"}, two], :early, "migrations/0001_later.sql"}
          ] do
        assert {:error, %Error{category: :conflict, details: %{reason: ^reason, file: ^file}}} =
                 migrate(c, files)
      end

      assert state(c) == before
    end

    test "a failure in any file or statement leaves everything as it was", c do
      {:ok, _} = migrate(c, [@init])
      before = state(c)

      for {sql, category} <- [
            {"ALTER TABLE notes ADD x INT; DELETE FROM notes; SELECT * FROM nowhere", :invalid_sql},
            {"DROP TABLE notes; SELEC 1", :unsupported_sql},
            {"DROP TABLE notes; CREATE TABLE (", :invalid_sql},
            {"INSERT INTO notes (id) VALUES (50); INSERT INTO notes (id) VALUES (50)", :invalid_sql},
            {"DELETE FROM notes; INSERT INTO notes (body) VALUES (?)", :invalid_sql},
            {"DROP TABLE notes; SELECT POINT(1, 1)", :invalid_sql}
          ] do
        assert {:error, %Error{category: ^category, details: %{file: "migrations/0002.sql"}} = error} =
                 migrate(c, [@init, {"migrations/0002.sql", sql}, {"migrations/0003.sql", "SELECT 1"}])

        assert error.message =~ ~r/\Amigrations\/0002.sql, statement \d/
        refute error.message =~ "vdb"
        assert state(c) == before
        assert names(c) == ["migrations/0001_init.sql"]
        assert leftovers(c.name) == []
      end

      # The corrected file applies.
      assert {:ok, _} = migrate(c, [@init, {"migrations/0002.sql", "DROP TABLE notes"}])
      assert rows(c, "SHOW TABLES") == [["marionettedb_migrations"]]
    end

    test "a migration that runs out of time changes nothing and lets writers back in", c do
      {:ok, _} = migrate(c, [@init, {"migrations/2.sql", numbers()}])
      before = state(c)
      started = System.monotonic_time(:millisecond)

      assert {:error, %Error{category: :timeout}} =
               migrate(c, [@init, {"migrations/2.sql", numbers()}, {"migrations/3.sql", slow()}],
                 timeout: 1_500
               )

      assert System.monotonic_time(:millisecond) - started < 4_000
      assert state(c) == before
      assert leftovers(c.name) == []
      q!(c, "INSERT INTO notes (body) VALUES ('after')")
    end

    test "is a tenant call like any other: ownership, suspension and registry rules apply", c do
      stranger = Context.new(VDB.Test, tenant_id: unique("tenant"))
      assert {:error, %Error{category: :not_found}} = MarionetteDB.migrate(c.db, stranger, [@init])
      assert {:error, %Error{category: :not_found}} = MarionetteDB.migrations(c.db, stranger)
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      assert {:error, %Error{category: :forbidden}} = migrate(c, [@init])
      {:ok, _} = Admin.resume(c.admin, c.db.id)
      assert {:ok, %{applied: [_]}} = migrate(c, [@init])
    end

    test "reports itself through telemetry", c do
      test = self()
      id = unique("handler")
      event = [:marionettedb, :migrate, :stop]
      :telemetry.attach(id, event, fn _, m, meta, _ -> send(test, {:migrated, m, meta}) end, nil)
      on_exit(fn -> :telemetry.detach(id) end)
      {:ok, _} = migrate(c, [@init])
      db_id = c.db.id
      assert_receive {:migrated, %{duration: _, held_ms: held}, %{result: :ok, database_id: ^db_id}}
      assert held > 0
      {:error, _} = migrate(c, [@init, {"z", "SELECT * FROM nowhere"}])
      assert_receive {:migrated, _, %{result: :invalid_sql}}
    end
  end

  describe "what is carried over" do
    test "every supported shape keeps its definition and its rows", c do
      for sql <- [
            """
            CREATE TABLE parent (id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT, code VARCHAR(20) UNIQUE,
              up BIGINT UNSIGNED, FOREIGN KEY (up) REFERENCES parent (id) ON DELETE SET NULL)
              AUTO_INCREMENT=500 COMMENT='it''s `odd`; isn''t it'
            """,
            """
            CREATE TABLE `a child` (`id` INT PRIMARY KEY, `p``id` BIGINT UNSIGNED, KEY k (`p``id`),
              CONSTRAINT `fk é` FOREIGN KEY (`p``id`) REFERENCES parent (id) ON DELETE CASCADE ON UPDATE CASCADE)
            """,
            """
            CREATE TABLE kinds (id INT PRIMARY KEY AUTO_INCREMENT, t TEXT, FULLTEXT ft (t), b VARBINARY(300), bb LONGBLOB,
              d DECIMAL(65,30), f DOUBLE, fl FLOAT, bits BIT(64), e ENUM('x','y;z'), s SET('a','b'), j JSON,
              ts TIMESTAMP(6) NULL DEFAULT NULL, dt DATETIME(6), da DATE, ti TIME(6), y YEAR, u UUID, i6 INET6,
              g POINT, v VECTOR(3), hidden INT INVISIBLE DEFAULT 3, upd TIMESTAMP DEFAULT '2001-01-01' ON UPDATE CURRENT_TIMESTAMP,
              gen INT AS (hidden * 2) STORED, virt VARCHAR(50) AS (CONCAT('v', hidden)) VIRTUAL, KEY (virt),
              c INT CHECK (c > 0), ci VARCHAR(10) COLLATE utf8mb4_bin, l1 CHAR(3) CHARACTER SET latin1)
            """,
            "CREATE TABLE empty_one (id INT) ROW_FORMAT=COMPRESSED",
            "CREATE TABLE `select` (`from` INT, `日本` VARCHAR(10))",
            "CREATE TABLE no_key (a INT, b INT)",
            "INSERT INTO parent (id, code, up) VALUES (1, 'r', NULL), (2, 'c', 1), (3, 'self', 3), (499, NULL, 2)",
            "INSERT INTO `a child` VALUES (1, 2), (2, NULL)",
            """
            INSERT INTO kinds (t, b, bb, d, f, fl, bits, e, s, j, ts, dt, da, ti, y, u, i6, g, v, hidden, c, ci, l1) VALUES
              ('naïve 🎉 words', X'00FF0A27', REPEAT(X'00', 100000), 12345678901234567890.123456789, 1.7976931348623157e308, 0.1,
               b'1010', 'y;z', 'a,b', '{"a": 1}', '2038-01-19 03:14:07.999999', '9999-12-31 23:59:59.999999', '1000-01-01',
               '-838:59:59.999999', 2155, '6ccd780c-baba-1026-9564-5b8c656024db', '::1', POINT(1, 2), VEC_FromText('[1,2,3]'),
               99, 5, 'Á', 'é')
            """,
            "INSERT INTO kinds (t) VALUES (NULL)",
            "INSERT INTO `select` VALUES (1, '本')",
            "INSERT INTO no_key VALUES (1, 1), (1, 1), (NULL, 2)",
            "CREATE INDEX later ON no_key (b, a)"
          ],
          do: q!(c, sql)

      # Things a tenant cannot write through the gateway, or that the copy's session might change on the way.
      root!(
        "SET STATEMENT sql_mode='NO_AUTO_VALUE_ON_ZERO', check_constraint_checks=0 FOR " <>
          "INSERT INTO `#{c.name}`.kinds (id, c, dt, da) VALUES (0, -5, '0000-00-00', '2024-00-00')"
      )

      # A key whose parent is gone, as after a load with the checks off.
      root!("SET STATEMENT foreign_key_checks=0 FOR INSERT INTO `#{c.name}`.`a child` VALUES (9, 777)")
      {:ok, _} = MarionetteDB.query(c.db, c.ctx, "INSERT INTO no_key VALUES (5, 5)", [], retry_key: "r1")
      before = state(c)
      assert length(before) == 7

      assert {:ok, %{applied: ["1"]}} = migrate(c, [{"1", "CREATE TABLE fresh (id INT)"}])
      assert Enum.reject(state(c), &(elem(&1, 0) in ["fresh", "marionettedb_migrations"])) == before

      # Keys are enforced, and cascade, between the tables now in place.
      assert {:error, %Error{code: 1452}} =
               MarionetteDB.query(c.db, c.ctx, "INSERT INTO `a child` VALUES (3, 4)")

      q!(c, "DELETE FROM parent WHERE id = 2")
      assert rows(c, "SELECT id FROM `a child` ORDER BY id") == [[2], [9]]
      assert rows(c, "SELECT up FROM parent WHERE id = 499") == [[nil]]
      # The counter did not go back to a number already given out.
      q!(c, "INSERT INTO parent (code) VALUES ('next')")
      assert [[500]] = rows(c, "SELECT MAX(id) FROM parent")
      assert [[1]] = rows(c, "SELECT COUNT(*) FROM kinds WHERE MATCH (t) AGAINST ('words')")

      # A retry key from before the migration still answers.
      {:ok, _} = MarionetteDB.query(c.db, c.ctx, "INSERT INTO no_key VALUES (5, 5)", [], retry_key: "r1")
      assert [[1]] = rows(c, "SELECT COUNT(*) FROM no_key WHERE a = 5")
    end

    test "files may reshape keyed tables, and drop and recreate them", c do
      q!(c, "CREATE TABLE a (id INT PRIMARY KEY, b_id INT)")
      q!(c, "CREATE TABLE b (id INT PRIMARY KEY, a_id INT, FOREIGN KEY (a_id) REFERENCES a (id))")
      # A cycle between the two tables.
      q!(c, "ALTER TABLE a ADD CONSTRAINT cyc FOREIGN KEY (b_id) REFERENCES b (id)")
      q!(c, "INSERT INTO a VALUES (1, NULL)")
      q!(c, "INSERT INTO b VALUES (1, 1)")
      q!(c, "UPDATE a SET b_id = 1")

      assert {:ok, _} =
               migrate(c, [
                 {"1",
                  "ALTER TABLE a DROP FOREIGN KEY cyc; DROP TABLE b; CREATE TABLE b (id INT PRIMARY KEY, new INT);" <>
                    "INSERT INTO b VALUES (1, 1); ALTER TABLE a ADD CONSTRAINT cyc FOREIGN KEY (b_id) REFERENCES b (id);" <>
                    "RENAME TABLE a TO aa"}
               ])

      assert rows(c, "SELECT * FROM b") == [[1, 1]]
      assert rows(c, "SELECT * FROM aa") == [[1, 1]]
      assert {:error, %Error{code: 1451}} = MarionetteDB.query(c.db, c.ctx, "DELETE FROM b")
    end

    test "shapes that cannot be carried are refused, and nothing changes", c do
      q!(c, "CREATE TABLE t (id INT PRIMARY KEY)")

      for {make, drop, named} <- [
            {"CREATE VIEW `#{c.name}`.v AS SELECT 1 AS x", "DROP VIEW `#{c.name}`.v", "v"},
            {"CREATE SEQUENCE `#{c.name}`.s", "DROP SEQUENCE `#{c.name}`.s", "s"},
            {"CREATE TABLE `#{c.name}`.ver (x INT) WITH SYSTEM VERSIONING", "DROP TABLE `#{c.name}`.ver",
             "ver"}
          ] do
        root!(make)
        assert {:error, %Error{category: :unsupported_sql, message: message}} = migrate(c, [@init])
        assert message =~ ~r/\A#{named} cannot be carried/
        root!(drop)
        assert leftovers(c.name) == []
      end

      # Made by an operator too. The server itself refuses to move a table that has one.
      root!("CREATE TRIGGER `#{c.name}`.tr BEFORE INSERT ON `#{c.name}`.t FOR EACH ROW SET NEW.id = NEW.id")
      before = state(c)
      assert {:error, %Error{message: message}} = migrate(c, [@init])
      assert message =~ "nothing was changed"
      refute message =~ "vdb"
      assert state(c) == before
      root!("DROP TRIGGER `#{c.name}`.tr")

      q!(c, "CREATE TABLE only_gen (seven INT AS (7) STORED)")
      assert {:ok, _} = migrate(c, [@init])
      q!(c, "INSERT INTO only_gen VALUES ()")
      assert {:error, %Error{category: :unsupported_sql}} = migrate(c, [@init, {"n", "SELECT 1"}])
      assert leftovers(c.name) == []
    end

    test "a table of many rows", c do
      q!(c, "CREATE TABLE big (id INT PRIMARY KEY AUTO_INCREMENT, pad VARCHAR(500))")

      q!(
        c,
        "INSERT INTO big (pad) WITH RECURSIVE r AS (SELECT 1 n UNION ALL SELECT n + 1 FROM r WHERE n < 50000) SELECT REPEAT('x', 300) FROM r"
      )

      assert {:ok, _} = migrate(c, [{"1", "ALTER TABLE big ADD x INT DEFAULT 4"}])
      assert [[50_000, 50_000, 200_000]] = rows(c, "SELECT COUNT(*), MAX(id), CAST(SUM(x) AS INT) FROM big")
    end
  end

  describe "isolation" do
    test "a file reaches only the copy, whatever it names", c do
      {:ok, victim} = MarionetteDB.open(c.ctx, "victim", create: true)
      {:ok, _} = MarionetteDB.query(victim, c.ctx, "CREATE TABLE secret (x INT)")
      victim_name = record(VDB.Test, victim).physical_name
      q!(c, "CREATE TABLE mine (x INT)")
      before = state(c)

      for {sql, code} <- [
            {"SELECT * FROM `#{victim_name}`.secret", 1142},
            {"INSERT INTO `#{victim_name}`.secret VALUES (1)", 1142},
            {"DROP TABLE `#{victim_name}`.secret", 1142},
            # Not even its own database as it is now.
            {"SELECT * FROM `#{c.name}`.mine", 1142},
            {"DELETE FROM `#{c.name}`.mine", 1142},
            {"DROP TABLE `#{c.name}`.mine", 1142},
            {"RENAME TABLE mine TO `#{c.name}`.stolen", 1142},
            {"CREATE TABLE `#{c.name}`.planted (x INT)", 1142},
            {"SELECT * FROM mysql.global_priv", 1142}
          ] do
        assert {:error, %Error{} = error} = migrate(c, [{"1", sql}])
        assert error.category in [:forbidden, :unsupported_sql], "#{sql}: #{inspect(error)}"
        if error.category == :forbidden, do: assert(error.code == code)
      end

      assert state(c) == before
      assert {:ok, %{rows: []}} = MarionetteDB.query(victim, c.ctx, "SELECT * FROM secret")
    end

    test "the account that runs files can do nothing else, and is gone afterwards", c do
      {:ok, _} = migrate(c, [{"1", numbers()}])
      task = Task.async(fn -> migrate(c, [{"1", numbers()}, {"2", slow(4)}]) end)
      [_, account, _] = wait_for(fn -> running_file(c.name) end)

      assert [[usage], [grant]] = root!("SHOW GRANTS FOR '#{account}'@'%'").rows
      assert usage =~ "GRANT USAGE ON *.* TO"
      assert usage =~ "REQUIRE SSL"
      assert usage =~ "MAX_USER_CONNECTIONS 2"
      assert grant =~ "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, INDEX, ALTER ON `#{account}`.* TO"

      assert {:ok, _} = Task.await(task, 60_000)
      assert leftovers(c.name) == []
    end

    test "the database's own accounts are exactly as before, active or locked", c do
      before = grants(c.name)
      {:ok, _} = migrate(c, [@init])
      assert grants(c.name) == before
      {:error, _} = migrate(c, [@init, {"z", "SELECT * FROM nowhere"}])
      assert grants(c.name) == before
      assert :ok = verify(c)

      # Suspended while a migration runs: it stays locked, and the migration does not take effect.
      {:ok, _} = migrate(c, [@init, {"n1", numbers()}])
      unchanged = state(c)
      task = Task.async(fn -> migrate(c, [@init, {"n1", numbers()}, {"n2", slow(2)}]) end)
      wait_for(fn -> running_file(c.name) end)
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      locked = grants(c.name)
      assert {:error, %Error{category: :conflict, message: message}} = Task.await(task, 60_000)
      assert message =~ "suspended"
      assert grants(c.name) == locked
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db)
      assert {:error, {:engine, 4151, _}} = direct(VDB.Test, c.db, :read)
      assert state(c) == unchanged
      assert leftovers(c.name) == []

      {:ok, _} = Admin.resume(c.admin, c.db.id)
      assert grants(c.name) == before
      assert :ok = verify(c)
    end

    defp verify(c) do
      instance = Instance.fetch!(VDB.Test)
      record = record(VDB.Test, c.db)

      secrets =
        Map.new([:write, :read], fn access -> {access, elem(Instance.secret(instance, record, access), 1)} end)

      instance.adapter.verify(instance.host, c.name, secrets)
    end

    test "the library's tables are hidden from the tenant and from its limits", c do
      {:ok, _} = migrate(c, [@init])
      assert {:ok, %{tables: tables}} = MarionetteDB.describe(c.db, c.ctx)
      assert Enum.map(tables, & &1.name) == ["notes"]

      for sql <- ["SELECT * FROM marionettedb_migrations", "DROP TABLE `MARIONETTEDB_MIGRATIONS`"],
          do: assert({:error, %Error{category: :unsupported_sql}} = MarionetteDB.query(c.db, c.ctx, sql))

      assert {:ok, %{table_count: 1}} = Admin.stats(c.admin, c.db.id)
      {:ok, export} = Admin.export(c.admin, c.db.id, :local)
      refute inspect(export) =~ "marionettedb_migrations"
      dumps = Path.wildcard(Path.join(export_dir(), "**/*")) |> Enum.filter(&File.regular?/1)
      refute Enum.any?(dumps, &(File.read!(&1) =~ "marionettedb_migrations"))
    end
  end

  describe "limits" do
    test "the table limit holds for the result, not for steps on the way" do
      ctx = Context.new(VDB.Quota, tenant_id: unique("tenant"))
      {:ok, db} = MarionetteDB.open(ctx, "q", create: true)
      one = {"1", "CREATE TABLE a (i INT); CREATE TABLE b (i INT)"}
      assert {:ok, _} = MarionetteDB.migrate(db, ctx, [one])

      assert {:error, %Error{category: :quota_exceeded}} =
               MarionetteDB.migrate(db, ctx, [one, {"2", "CREATE TABLE c (i INT); CREATE TABLE d (i INT)"}])

      assert {:ok, _} =
               MarionetteDB.migrate(db, ctx, [
                 one,
                 {"2", "CREATE TABLE c (i INT); CREATE TABLE d (i INT); DROP TABLE a"}
               ])

      assert {:ok, %{tables: [_, _, _]}} = MarionetteDB.describe(db, ctx)
    end
  end

  describe "the write hold" do
    # Writers on two nodes insert numbers for as long as `fun` runs. Returns what
    # each was told, as {number, :ok | category}.
    defp with_writers(c, opts, fun) do
      stop = :atomics.new(1, [])

      writers =
        for {ctx, w} <- Enum.with_index([c.ctx, c.other, c.ctx, c.other]) do
          Task.async(fn -> write(c.db, ctx, w, stop, 0, opts, []) end)
        end

      Process.sleep(100)
      result = fun.()
      Process.sleep(100)
      :atomics.put(stop, 1, 1)
      {result, writers |> Task.await_many(60_000) |> List.flatten()}
    end

    defp write(db, ctx, w, stop, n, opts, acc) do
      if :atomics.get(stop, 1) == 1 do
        acc
      else
        id = w * 1_000_000 + n
        insert = {"INSERT INTO log (n) VALUES (?)", [id]}

        answer =
          case rem(n, 3) do
            0 -> MarionetteDB.query(db, ctx, elem(insert, 0), [id], opts)
            1 -> MarionetteDB.transaction(db, ctx, [insert, {"UPDATE total SET n = n + 1", []}], opts)
            2 -> MarionetteDB.query(db, ctx, elem(insert, 0), [id], [retry_key: "w#{id}"] ++ opts)
          end

        told =
          case answer do
            {:ok, _} -> :ok
            {:error, error} -> error.category
          end

        write(db, ctx, w, stop, n + 1, opts, [{id, rem(n, 3), told} | acc])
      end
    end

    defp check_writes(c, told) do
      written = c |> found() |> Enum.frequencies()
      accepted = for {id, _, :ok} <- told, do: id
      refused = for {id, _, :busy} <- told, do: id
      assert accepted != []

      assert Enum.all?(told, fn {_, _, answer} -> answer in [:ok, :busy] end),
             inspect(Enum.uniq_by(told, &elem(&1, 2)))

      assert Enum.reject(accepted, &(written[&1] == 1)) == [], "writes lost or repeated"
      assert Enum.filter(refused, &is_map_key(written, &1)) == [], "a refused write was applied"
      assert map_size(written) == length(accepted)
      in_transactions = Enum.count(told, fn {_, kind, answer} -> kind == 1 and answer == :ok end)
      assert root!("SELECT n FROM `#{c.name}`.total").rows == [[in_transactions]]
      length(accepted)
    end

    defp found(c), do: root!("SELECT n FROM `#{c.name}`.log").rows |> List.flatten()

    for connections <- [1, 6] do
      test "no write is lost or repeated over repeated migrations, with #{connections} write connection(s)",
           c do
        {:ok, _} = Admin.set_limits(c.admin, c.db.id, max_write_connections: unquote(connections))
        q!(c, "CREATE TABLE log (id INT PRIMARY KEY AUTO_INCREMENT, n INT NOT NULL)")
        q!(c, "CREATE TABLE total (n INT)")
        q!(c, "INSERT INTO total VALUES (0)")

        {results, told} =
          with_writers(c, [], fn ->
            Enum.scan(1..15, [], fn n, files ->
              files ++ [{"m#{100 + n}", "ALTER TABLE log ADD c#{n} INT"}]
            end)
            |> Enum.with_index()
            |> Enum.map(fn {files, i} ->
              Process.sleep(20)
              MarionetteDB.migrate(c.db, if(rem(i, 2) == 0, do: c.ctx, else: c.other), files)
            end)
          end)

        assert Enum.all?(results, &match?({:ok, %{applied: [_]}}, &1)), inspect(results)
        assert check_writes(c, told) > 30
        assert length(names(c)) == 15
        assert leftovers(c.name) == []
      end
    end

    test "writers on every node wait for it, or are told the database is busy", c do
      {:ok, _} = migrate(c, [@init, {"n1", numbers()}])
      task = Task.async(fn -> migrate(c, [@init, {"n1", numbers()}, {"n2", slow(5)}]) end)
      wait_for(fn -> running_file(c.name) end)

      for ctx <- [c.ctx, c.other] do
        assert {:error, %Error{category: :busy}} = MarionetteDB.query(c.db, ctx, "DELETE FROM notes")
        # The read-only account is not held, and sees the database as it was.
        assert {:ok, %{rows: [[1]]}} =
                 MarionetteDB.query(c.db, ctx, "SELECT COUNT(*) FROM notes", [], access: :read)
      end

      # The other databases on the server are not held.
      {:ok, neighbour} = MarionetteDB.open(c.ctx, "neighbour", create: true)
      assert {:ok, _} = MarionetteDB.query(neighbour, c.ctx, "CREATE TABLE n (i INT)")
      assert {:ok, _} = Task.await(task, 60_000)
      assert {:ok, _} = MarionetteDB.query(c.db, c.other, "DELETE FROM notes")
    end

    test "it waits for a write that is running, which is kept", c do
      {:ok, _} = migrate(c, [@init, {"n1", numbers()}])
      writer = Task.async(fn -> MarionetteDB.query(c.db, c.other, slow(1)) end)

      wait_for(fn ->
        one!(
          "SELECT COUNT(*) FROM information_schema.processlist WHERE USER = '#{c.name}' AND INFO LIKE '%SHA2%'"
        ) == 1
      end)

      assert {:ok, _} = migrate(c, [@init, {"n1", numbers()}, {"n2", "ALTER TABLE slow_log ADD INDEX (x)"}])
      assert {:ok, %{affected_rows: 1}} = Task.await(writer, 60_000)
      assert [[1]] = rows(c, "SELECT COUNT(*) FROM slow_log")

      # One that does not end in time makes the migration give up, not the writer.
      writer = Task.async(fn -> MarionetteDB.query(c.db, c.other, slow(3)) end)

      wait_for(fn ->
        one!(
          "SELECT COUNT(*) FROM information_schema.processlist WHERE USER = '#{c.name}' AND INFO LIKE '%SHA2%'"
        ) == 1
      end)

      assert {:error, %Error{category: category}} =
               migrate(
                 c,
                 [@init, {"n1", numbers()}, {"n2", "ALTER TABLE slow_log ADD INDEX (x)"}, {"n3", "SELECT 1"}],
                 timeout: 300
               )

      assert category in [:busy, :timeout]
      assert {:ok, _} = Task.await(writer, 60_000)
    end

    test "two migrations at once: one runs, and the others are refused or find nothing to do", c do
      files = [@init, {"2", "CREATE TABLE two (id INT); INSERT INTO two VALUES (1)"}]

      answers =
        for(
          i <- 1..8,
          do:
            Task.async(fn ->
              MarionetteDB.migrate(c.db, if(rem(i, 2) == 0, do: c.ctx, else: c.other), files)
            end)
        )
        |> Task.await_many(60_000)

      # One applies both files. Another is refused if it came while that one ran,
      # and has nothing to do if it came after.
      assert [2] = for({:ok, %{applied: [_ | _] = a}} <- answers, do: length(a))

      assert Enum.all?(answers, fn
               {:ok, %{applied: applied}} -> length(applied) in [0, 2]
               {:error, %Error{category: :conflict, details: nil}} -> true
               _ -> false
             end)

      assert rows(c, "SELECT * FROM two") == [[1]]
      assert {:ok, %{applied: []}} = migrate(c, files)

      # Two that disagree: exactly one takes effect.
      a = files ++ [{"z", "CREATE TABLE a (id INT)"}]
      b = files ++ [{"z", "CREATE TABLE b (id INT)"}]
      [x, y] = [a, b] |> Enum.map(&Task.async(fn -> migrate(c, &1) end)) |> Task.await_many(60_000)

      assert [{:error, %Error{category: :conflict}}, {:ok, _}] = Enum.sort([x, y])
    end

    test "readers never see a half-way state, and a long one delays the swap", c do
      q!(c, "CREATE TABLE a (v INT)")
      q!(c, "CREATE TABLE b (v INT)")
      q!(c, "INSERT INTO a VALUES (0)")
      q!(c, "INSERT INTO b VALUES (0)")
      stop = :atomics.new(1, [])

      readers =
        for ctx <- [c.ctx, c.other, c.ctx] do
          Task.async(fn ->
            Stream.repeatedly(fn ->
              MarionetteDB.query(c.db, ctx, "SELECT a.v, b.v FROM a, b", [], access: :read)
            end)
            |> Enum.take_while(fn _ -> :atomics.get(stop, 1) == 0 end)
          end)
        end

      Enum.scan(1..12, [], fn n, files ->
        files ++ [{"m#{100 + n}", "UPDATE a SET v = #{n}; UPDATE b SET v = #{n}"}]
      end)
      |> Enum.each(&assert {:ok, _} = migrate(c, &1))

      :atomics.put(stop, 1, 1)
      seen = readers |> Task.await_many(60_000) |> List.flatten()
      assert length(seen) > 50

      for answer <- seen do
        case answer do
          {:ok, %{rows: [[x, x]]}} -> :ok
          {:error, %Error{category: :conflict}} -> :ok
          other -> flunk("a reader saw #{inspect(other)}")
        end
      end

      # A reader that keeps a table open past the time limit.
      {:ok, conn} = direct(VDB.Test, c.db, :read)
      {:ok, _} = Conn.command(conn, "START TRANSACTION")
      {:ok, _} = Conn.command(conn, "SELECT * FROM a")

      files =
        for(n <- 1..12, do: {"m#{100 + n}", "UPDATE a SET v = #{n}; UPDATE b SET v = #{n}"}) ++
          [{"z", "DROP TABLE b"}]

      assert {:error, %Error{category: :busy, message: message}} = migrate(c, files, timeout: 1_200)
      assert message =~ "long read"
      assert leftovers(c.name) == []
      assert [[12]] = rows(c, "SELECT v FROM b")

      # And one that ends in time.
      task = Task.async(fn -> migrate(c, files) end)

      wait_for(fn ->
        one!(
          "SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE '%RENAME TABLE `#{c.name}%' AND INFO NOT LIKE 'SELECT%'"
        ) == 1
      end)

      Conn.close(conn)
      assert {:ok, %{applied: ["z"]}} = Task.await(task, 60_000)
    end

    # Found while reviewing the design: the new tables looked empty to such a snapshot.
    test "a snapshot from any moment of a migration never reads a new table as empty", c do
      q!(c, "CREATE TABLE big (id INT PRIMARY KEY AUTO_INCREMENT, pad VARCHAR(500))")

      q!(
        c,
        "INSERT INTO big (pad) WITH RECURSIVE r AS (SELECT 1 n UNION ALL SELECT n + 1 FROM r WHERE n < 60000) SELECT REPEAT('x', 400) FROM r"
      )

      first = {"1", numbers()}
      {:ok, _} = migrate(c, [first])

      task =
        Task.async(fn ->
          migrate(c, [first, {"2", "CREATE TABLE made (x BIGINT); INSERT INTO made VALUES (1);" <> slow(1)}])
        end)

      snapshots =
        Stream.repeatedly(fn ->
          {:ok, conn} = Conn.connect(Instance.fetch!(VDB.Test).host, "root", "test-root", c.name)
          {:ok, _} = Conn.command(conn, "START TRANSACTION WITH CONSISTENT SNAPSHOT")
          conn
        end)
        |> Enum.take_while(fn conn ->
          running = Task.yield(task, 15) == nil
          unless running, do: Conn.close(conn)
          running
        end)

      assert length(snapshots) > 20

      answers =
        for conn <- snapshots do
          rows = for t <- ["big", "made"], do: Conn.command(conn, "SELECT COUNT(*) FROM `#{t}`")
          Conn.close(conn)

          for {answer, expected} <- Enum.zip(rows, [60_000, 1]) do
            case answer do
              {:ok, %{rows: [[^expected]]}} -> :right
              {:error, {:engine, 1412, _}} -> :refused
              other -> flunk("read through an old snapshot: #{inspect(other)}")
            end
          end
        end

      assert [:refused, :refused] in answers
    end

    test "a writer that does not take part is noticed, and its write survives", c do
      {:ok, _} = migrate(c, [@init, {"n1", numbers()}])
      # The server keeps these times to the second.
      Process.sleep(1_100)

      for sql <- ["INSERT INTO notes (body) VALUES ('old release')", "CREATE TABLE late (id INT)"] do
        task = Task.async(fn -> migrate(c, [@init, {"n1", numbers()}, {"n2", slow(2)}]) end)
        wait_for(fn -> running_file(c.name) end)
        # What an older release does: log in and write.
        assert {:ok, _} = direct_sql(VDB.Test, c.db, sql)
        assert {:error, %Error{category: :conflict, message: message}} = Task.await(task, 60_000)
        assert message =~ "does not wait for migrations"
      end

      assert [[1]] = rows(c, "SELECT COUNT(*) FROM notes WHERE body = 'old release'")
      assert leftovers(c.name) == []
    end

    test "there are never more than 64 writers, and the 65th waits", c do
      id = Hold.id(c.name)

      conns =
        for _ <- 1..64 do
          {:ok, conn} = Conn.connect(Instance.fetch!(VDB.Test).host, "root", "test-root", nil)
          assert :ok = Hold.enter(conn, c.name)
          conn
        end

      assert {:error, %Error{category: :busy}} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
      Conn.close(hd(conns))
      assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, "SELECT 1")
      Enum.each(tl(conns), &Conn.close/1)
      assert holder(c.name) == nil
      assert id =~ ~r/\A[0-9a-f]{16}\z/
    end
  end

  describe "leftovers" do
    # What a server that lost power would be left with.
    defp plant(name) do
      scratch = "vdb--#{Hold.id(name)}#{Base.encode16(:crypto.strong_rand_bytes(4), case: :lower)}"

      for kind <- ["c", "o"] do
        root!("CREATE DATABASE `#{scratch}#{kind}`")
        root!("CREATE TABLE `#{scratch}#{kind}`.t (x INT)")
      end

      root!("CREATE USER '#{scratch}c'@'%' IDENTIFIED BY 'x'")
      root!("GRANT SELECT ON `#{scratch}c`.* TO '#{scratch}c'@'%'")
      scratch
    end

    test "are removed by the reconciler, unless a migration is running", c do
      {:ok, _} = migrate(c, [{"1", numbers()}])
      plant(c.name)
      {:ok, findings} = Reconciler.run(Instance.fetch!(VDB.Test))
      id = c.db.id

      assert [%{database_id: ^id, action: :repaired}] =
               Enum.filter(findings, &(&1.database_id == id))

      assert leftovers(c.name) == []

      task = Task.async(fn -> migrate(c, [{"1", numbers()}, {"2", slow(3)}]) end)
      wait_for(fn -> running_file(c.name) end)
      {:ok, findings} = Reconciler.run(Instance.fetch!(VDB.Node2))
      assert Enum.filter(findings, &(&1.database_id == c.db.id or &1.kind == :migration_leftover)) == []
      assert {:ok, %{applied: ["2"]}} = Task.await(task, 60_000)
      {:ok, findings} = Reconciler.run(Instance.fetch!(VDB.Test))
      assert Enum.filter(findings, &(&1.database_id == c.db.id or &1.kind == :migration_leftover)) == []
    end

    test "are removed by the next migration, and by a purge, which takes the copied data too", c do
      plant(c.name)
      {:ok, _} = migrate(c, [@init])
      assert leftovers(c.name) == []

      plant(c.name)
      {:ok, _} = Admin.delete(c.admin, c.db.id, confirmation: "main")
      {:ok, _} = Admin.purge(c.admin, c.db.id)
      assert leftovers(c.name) == []
    end

    test "of another database are never touched", c do
      {:ok, other} = MarionetteDB.open(c.ctx, "other", create: true)
      other_name = record(VDB.Test, other).physical_name
      plant(other_name)
      {:ok, _} = migrate(c, [@init])
      assert length(leftovers(other_name)) == 3
      {:ok, _} = MarionetteDB.migrate(other, c.ctx, [@init])
      assert leftovers(other_name) == []
    end
  end
end
