defmodule MarionetteDB.ExportTest do
  use ExUnit.Case, async: false

  import MarionetteDB.TestSupport
  alias MarionetteDB.{Admin, Context, Error}

  setup do
    ctx = Context.new(VDB.Test, tenant_id: unique("tenant"))
    admin = Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate])
    {:ok, db} = MarionetteDB.open(ctx, "thread", create: true)
    %{ctx: ctx, admin: admin, db: db, name: record(VDB.Test, db).physical_name}
  end

  @types """
  CREATE TABLE everything (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    tiny TINYINT, small SMALLINT UNSIGNED, big BIGINT UNSIGNED,
    price DECIMAL(30,10), ratio DOUBLE, approx FLOAT,
    flags BIT(13), yr YEAR,
    d DATE, t TIME(3), dt DATETIME(6), ts TIMESTAMP(6) NULL,
    title VARCHAR(200), body LONGTEXT, latin VARCHAR(50) CHARACTER SET latin1,
    kind ENUM('a','b','it''s'), tags SET('x','y','z'),
    doc JSON, uid UUID, ip INET6,
    raw VARBINARY(64), blob_data MEDIUMBLOB,
    place POINT, shape GEOMETRY,
    doubled BIGINT AS (small * 2) STORED,
    `odd ``name` VARCHAR(20),
    KEY by_title (title)
  )
  """

  test "an export loads into an empty database and reproduces every value", c do
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, @types)

    {:ok, _} =
      MarionetteDB.query(
        c.db,
        c.ctx,
        "CREATE TABLE child (id INT PRIMARY KEY, parent BIGINT, FOREIGN KEY (parent) REFERENCES everything (id))"
      )

    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE empty_table (id INT)")
    # A table of generated columns only still has rows.
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE gen_only (seven INT AS (7) VIRTUAL)")
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "INSERT INTO gen_only () VALUES (), (), ()")

    # Awkward values go in as root so the gateway's own limits are not what is being tested.
    root_client!(c.name, ~S"""
    INSERT INTO everything (tiny, small, big, price, ratio, approx, flags, yr, d, t, dt, ts, title, body, latin,
                            kind, tags, doc, uid, ip, raw, blob_data, place, shape, `odd ``name`) VALUES
      (-128, 65535, 18446744073709551615, -12345678901234567890.0123456789, 1.7976931348623157e308, 3.14159,
       b'1010101010101', 2026, '0001-01-01', '-838:59:58.999', '9999-12-31 23:59:59.999999', '2026-01-02 03:04:05.000006',
       'it''s "quoted" \\ back\\slash', CONCAT('line1\nline2\r\n\ttab ', CHAR(0), ' nul ', CHAR(26), ' ctrl-z — ünïcödé 🎉'),
       CONVERT('café' USING latin1), 'it''s', 'x,z', '{"a": [1, 2, {"b": null}], "s": "q\\"uote"}',
       '123e4567-e89b-12d3-a456-426614174000', '2001:db8::ff00:42:8329',
       X'00FF27225C0A', REPEAT(X'DEADBEEF00', 60000),
       ST_GeomFromText('POINT(-122.4 37.8)', 4326), ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 'odd'),
      (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       NULL, NULL, NULL, NULL, NULL, NULL, NULL),
      (0, 0, 0, 0.0000000001, -4.9e-324, -1.5e-10, b'0', 1901, '2026-12-06', '00:00:00.000', '1000-01-01 00:00:00',
       '1970-01-01 00:00:01', '', '', '', 'a', '', '[]', '00000000-0000-0000-0000-000000000000', '::', X'', X'',
       ST_GeomFromText('POINT(0 0)'), ST_GeomFromText('LINESTRING(0 0,1 1)'), '');
    INSERT INTO everything (title, body) SELECT CONCAT('row ', seq), REPEAT(CONCAT('x', seq, ' '), 300) FROM seq_1_to_3000;
    INSERT INTO child VALUES (1, 1), (2, 3);
    """)

    assert {:ok, %{location: path, tables: 4, rows: 3008, max_statement_bytes: largest}} =
             Admin.export(c.admin, c.db.id, :local)

    # The 300,000-byte blob is written in hex, so one statement is at least twice that.
    assert largest > 600_000

    assert Path.dirname(path) == export_dir() and
             Path.basename(path) =~ ~r/\A#{c.db.id}-\d{8}T\d{6}Z-[0-9a-f]{6}\.sql\z/

    assert File.stat!(path).mode |> Bitwise.band(0o777) == 0o600
    dump = File.read!(path)
    refute dump =~ c.name, "the dump names no database, so it loads anywhere"
    refute File.exists?(path <> ".partial")

    # Load it as an operator would, with the stock client, into a database with another name.
    target = "restore_" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)
    root!("CREATE DATABASE #{target}")
    on_exit(fn -> root!("DROP DATABASE IF EXISTS #{target}") end)

    {out, 0} =
      System.shell(
        "docker exec -i #{container()} mariadb -h127.0.0.1 -uroot -ptest-root #{target} < '#{path}' 2>&1"
      )

    assert out == ""

    assert %{rows: [[7], [7], [7]]} = root!("SELECT seven FROM `#{target}`.gen_only")

    for table <- ~w(everything child empty_table) do
      assert root!("CHECKSUM TABLE `#{c.name}`.`#{table}`").rows |> hd() |> List.last() ==
               root!("CHECKSUM TABLE `#{target}`.`#{table}`").rows |> hd() |> List.last(),
             "contents of #{table} differ"
    end

    # A checksum could hide a rendering problem that happens to cancel out; compare bytes column by column too.
    columns =
      ~w(id tiny small big price ratio approx flags yr d t dt ts title body latin kind tags doc uid ip raw blob_data place shape doubled)

    select = Enum.map_join(columns, ", ", &"HEX(`#{&1}`)") <> ", HEX(`odd ``name`)"
    order = " ORDER BY id LIMIT 5"

    assert root!("SELECT #{select} FROM `#{c.name}`.everything" <> order).rows ==
             root!("SELECT #{select} FROM `#{target}`.everything" <> order).rows

    structure = fn schema ->
      root!(
        "SELECT table_name, column_name, column_type, is_nullable, column_key, extra, collation_name " <>
          "FROM information_schema.columns WHERE table_schema = '#{schema}' ORDER BY 1, ordinal_position"
      ).rows
    end

    assert structure.(c.name) == structure.(target)

    assert root!(
             "SELECT auto_increment FROM information_schema.tables WHERE table_schema = '#{target}' AND table_name = 'everything'"
           ).rows ==
             root!(
               "SELECT auto_increment FROM information_schema.tables WHERE table_schema = '#{c.name}' AND table_name = 'everything'"
             ).rows

    assert %{rows: [[1]]} =
             root!(
               "SELECT COUNT(*) FROM information_schema.referential_constraints WHERE constraint_schema = '#{target}'"
             )

    # The database was never suspended.
    assert {:ok, %{state: :ready, note: nil}} = Admin.get(c.admin, c.db.id)
    assert {:ok, %{rows: [[3003]]}} = MarionetteDB.query(c.db, c.ctx, "SELECT COUNT(*) FROM everything")
  end

  test "a suspended database stays suspended, and an empty one exports", c do
    {:ok, _} = Admin.suspend(c.admin, c.db.id)
    assert {:ok, %{tables: 0, rows: 0, location: path}} = Admin.export(c.admin, c.db.id, :local)
    assert File.read!(path) =~ "MarionetteDB export"
    assert {:ok, %{state: :suspended}} = Admin.get(c.admin, c.db.id)
  end

  test "a table the export cannot reproduce fails it instead of being left out", c do
    {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE plain (id INT)")
    # The gateway refuses this statement; it is created behind its back.
    assert {:error, %Error{category: :unsupported_sql}} =
             MarionetteDB.query(c.db, c.ctx, "CREATE TABLE history (id INT) WITH SYSTEM VERSIONING")

    {:ok, _} = direct_sql(VDB.Test, c.db, "CREATE TABLE history (id INT) WITH SYSTEM VERSIONING")

    assert {:error, %Error{category: :unsupported_sql, message: message}} =
             Admin.export(c.admin, c.db.id, :local)

    assert message =~ "history" and message =~ "nothing was exported"
    assert Path.wildcard(Path.join(export_dir(), "#{c.db.id}-*")) == []
  end

  test "an export is one point in time and stops nothing" do
    # Observed through a destination that calls back into the test.
    defmodule Probe do
      @behaviour MarionetteDB.Export
      def open(pid, _), do: {:ok, pid}

      def write(pid, data) do
        send(pid, {:writing, self(), IO.iodata_to_binary(data)})
        receive do: (:go -> :ok), after: (5_000 -> {:error, :no_reply})
      end

      def commit(_), do: {:ok, "probe"}
      def abort(pid), do: send(pid, :aborted) && :ok
    end

    {:ok, _} =
      MarionetteDB.start_link(
        name: VDB.Probe,
        registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
        host: host_opts(),
        master_key: master_key(),
        export_destinations: %{
          probe: {Probe, self()},
          broken: {MarionetteDB.Export.File, dir: "/dev/null/nope"}
        },
        maintenance_interval_ms: nil,
        check_host: false
      )

    ctx = Context.new(VDB.Probe, tenant_id: unique("tenant"))
    admin = Admin.Context.new(VDB.Probe, principal: "ops", capabilities: [:inventory, :operate])
    {:ok, db} = MarionetteDB.open(ctx, "x", create: true)
    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT)")
    {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (111)")

    # Lets the rest of a dump through and returns what was written.
    drain = fn ->
      Stream.repeatedly(fn ->
        receive do
          {:writing, w, data} ->
            send(w, :go)
            data
        after
          300 -> :done
        end
      end)
      |> Enum.take_while(&(&1 != :done))
      |> Enum.join()
    end

    # The export has taken its snapshot by the time it writes the header. A
    # write made now succeeds, and is not in the dump.
    export = Task.async(fn -> Admin.export(admin, db.id, :probe) end)
    assert_receive {:writing, writer, _header}, 5_000
    assert {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (222)")
    send(writer, :go)
    dump = drain.()
    assert {:ok, %{location: "probe", rows: 1}} = Task.await(export, 10_000)
    assert dump =~ "(111)" and not (dump =~ "(222)")

    # An operator's suspension during an export is not undone by it, and two exports can overlap.
    first = Task.async(fn -> Admin.export(admin, db.id, :probe) end)
    assert_receive {:writing, writer, _}, 5_000
    second = Task.async(fn -> Admin.export(admin, db.id, :probe) end)
    assert_receive {:writing, writer2, _}, 5_000
    assert {:ok, %{state: :suspended}} = Admin.suspend(admin, db.id)
    send(writer, :go)
    send(writer2, :go)
    drain.()
    assert {:ok, %{rows: 2}} = Task.await(first, 10_000)
    assert {:ok, %{rows: 2}} = Task.await(second, 10_000)
    assert {:ok, %{state: :suspended}} = Admin.get(admin, db.id)
    assert {:ok, %{state: :ready}} = Admin.resume(admin, db.id)

    # A column added in place after the table's definition was written does not
    # disturb the snapshot read. The export must notice it all the same, or the
    # dump's rows would not fit its CREATE TABLE.
    for change <- ["ALTER TABLE t ADD COLUMN extra INT DEFAULT 9", "ALTER TABLE t DROP COLUMN extra"] do
      export = Task.async(fn -> Admin.export(admin, db.id, :probe) end)
      assert_receive {:writing, writer, _header}, 5_000
      send(writer, :go)
      assert_receive {:writing, writer, definition}, 5_000
      assert definition =~ "CREATE TABLE"
      assert {:ok, _} = MarionetteDB.query(db, ctx, change)
      send(writer, :go)
      drain.()
      assert {:error, %Error{category: :conflict}} = Task.await(export, 10_000), change
      assert_receive :aborted
    end

    # A table emptied, rebuilt or dropped under the export fails it cleanly:
    # the dump is never a mix of the snapshot and something newer.
    for change <- ["TRUNCATE TABLE t", "ALTER TABLE t FORCE", "DROP TABLE t"] do
      {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE IF NOT EXISTS t (id INT)")
      {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO t VALUES (333)")
      export = Task.async(fn -> Admin.export(admin, db.id, :probe) end)
      assert_receive {:writing, writer, _}, 5_000
      assert {:ok, _} = MarionetteDB.query(db, ctx, change)
      send(writer, :go)
      drain.()
      assert {:error, %Error{category: :conflict, message: message}} = Task.await(export, 10_000), change
      assert message =~ "run it again"
      assert_receive :aborted
    end

    {:ok, _} = MarionetteDB.query(db, ctx, "CREATE TABLE t (id INT)")

    # A destination that fails: the partial export is discarded.
    export = Task.async(fn -> Admin.export(admin, db.id, :probe) end)
    assert_receive {:writing, writer, _}, 5_000
    Process.exit(writer, :kill)
    assert {:error, %Error{}} = Task.await(export, 10_000)
    assert_receive :aborted
    assert {:ok, %{state: :ready}} = Admin.get(admin, db.id)

    assert {:error, %Error{category: :unavailable}} = Admin.export(admin, db.id, :broken)
    assert {:error, %Error{category: :not_found}} = Admin.export(admin, db.id, :unconfigured)
    assert {:error, %Error{category: :not_found}} = Admin.export(admin, "missing", :probe)
  end

  describe "an export under a migration or under writes" do
    alias MarionetteDB.Adapter.MariaDB
    alias MarionetteDB.{Instance, Migrations}

    @rev1 {"0001_init.sql",
           "CREATE TABLE notes (id INT PRIMARY KEY AUTO_INCREMENT, body VARCHAR(99)); INSERT INTO notes (body) VALUES ('first');"}

    # A migration run on the adapter that stops once the copy is rebuilt, just
    # before the swap, until it is sent :swap.
    defp paused_migration(name, files) do
      node = Instance.fetch!(VDB.Test)
      {:ok, files} = Migrations.parse(files, node.policy)
      limits = %{timeout_ms: 60_000, cancel_grace_ms: 300, max_rows: 100, max_result_bytes: 4096}

      options = %{
        deadline: System.monotonic_time(:millisecond) + 60_000,
        max_tables: nil,
        limits: limits,
        keep_ms: 0,
        lock: nil
      }

      test = self()

      Task.async(fn ->
        ready = fn ->
          send(test, {:ready, self()})
          receive do: (:swap -> :ok)
        end

        MariaDB.migrate(node.host, name, &Migrations.pending(&1, files), ready, options, fn _ -> :ok end)
      end)
    end

    # An export run on the adapter that stops at the first write starting with
    # `at`, until it is sent :go. By default that is the header: by then it has
    # taken its snapshot and listed the tables. Returns the export's answer and
    # what it wrote.
    defp paused_export(name, at \\ "-- MarionetteDB") do
      host = Instance.fetch!(VDB.Test).host
      test = self()

      Task.async(fn ->
        write = fn data ->
          if Process.get(:paused) == nil and String.starts_with?(IO.iodata_to_binary(data), at) do
            Process.put(:paused, true)
            send(test, {if(Process.get(:dump), do: :paused, else: :header), self()})
            receive do: (:go -> :ok)
          end

          Process.put(:dump, [Process.get(:dump, []), data])
          :ok
        end

        result = MariaDB.export(host, name, write, fn _ -> :ok end)
        {result, IO.iodata_to_binary(Process.get(:dump, []))}
      end)
    end

    # Waits until a RENAME on this database waits for a lock.
    defp rename_waiting(name, attempts \\ 1_000) do
      %{rows: [[waiting]]} =
        root!(
          "SELECT COUNT(*) FROM information_schema.processlist WHERE info LIKE '%RENAME TABLE%#{name}%' " <>
            "AND state = 'Waiting for table metadata lock' AND id <> CONNECTION_ID()"
        )

      cond do
        waiting > 0 -> :ok
        attempts == 0 -> flunk("no RENAME is waiting")
        true -> Process.sleep(10) && rename_waiting(name, attempts - 1)
      end
    end

    defp conflict?({:error, %{error: {:schema_changed, _}}}), do: true
    defp conflict?({:error, %{error: {:engine, 1412, _}}}), do: true
    defp conflict?(_), do: false

    # Found by an audit: an export that took its snapshot after the copy was
    # rebuilt and before the swap listed the old tables and read the new ones,
    # and answered :ok without the table the migration added.
    for {shape, sql} <- [
          {"adds a table and alters one",
           "ALTER TABLE notes ADD COLUMN tag VARCHAR(20); CREATE TABLE tags (id INT PRIMARY KEY, name VARCHAR(20)); INSERT INTO tags VALUES (1, 'x');"},
          {"only adds a table",
           "CREATE TABLE tags (id INT PRIMARY KEY, name VARCHAR(20)); INSERT INTO tags VALUES (1, 'x');"},
          {"only alters a table", "ALTER TABLE notes ADD COLUMN tag VARCHAR(20) DEFAULT 'new';"},
          {"only changes rows", "UPDATE notes SET body = 'changed';"}
        ] do
      test "a swap between the rebuild and the export's first read fails it, when the migration #{shape}",
           c do
        rev2 = {"0002_next.sql", unquote(sql)}
        assert {:ok, %{applied: ["0001_init.sql"]}} = MarionetteDB.migrate(c.db, c.ctx, [@rev1])
        assert {:ok, %{tables: 1, rows: 1}} = Admin.export(c.admin, c.db.id, :local)

        migration = paused_migration(c.name, [@rev1, rev2])
        assert_receive {:ready, migrator}, 30_000
        export = paused_export(c.name)
        assert_receive {:header, exporter}, 10_000

        send(migrator, :swap)
        assert {:ok, ["0002_next.sql"], _} = Task.await(migration, 30_000)
        send(exporter, :go)
        {result, dump} = Task.await(export, 30_000)

        assert conflict?(result), "a torn export: #{inspect(result)}\n#{dump}"

        # An export after the migration is whole.
        assert {:ok, %{location: path}} = Admin.export(c.admin, c.db.id, :local)
        after_swap = File.read!(path)
        assert after_swap =~ "CREATE TABLE `notes`"
        assert after_swap =~ "CREATE TABLE `tags`" == (unquote(sql) =~ "CREATE TABLE tags")
        assert after_swap =~ "`tag`" == (unquote(sql) =~ "ADD COLUMN tag")
        assert after_swap =~ "'changed'" == (unquote(sql) =~ "UPDATE notes")
        refute after_swap =~ Migrations.table()
      end
    end

    # The first migration creates the record, so there is none to compare.
    test "the first migration of all, landing before the first read, fails it", c do
      for sql <- [
            "CREATE TABLE notes (id INT PRIMARY KEY, body VARCHAR(99))",
            "INSERT INTO notes VALUES (1, 'first')"
          ],
          do: {:ok, _} = MarionetteDB.query(c.db, c.ctx, sql)

      migration = paused_migration(c.name, [{"0001_first.sql", "UPDATE notes SET body = 'changed';"}])
      assert_receive {:ready, migrator}, 30_000
      export = paused_export(c.name, "CREATE TABLE `notes`")
      assert_receive {:paused, exporter}, 10_000
      send(migrator, :swap)
      assert {:ok, ["0001_first.sql"], _} = Task.await(migration, 30_000)
      send(exporter, :go)
      {result, dump} = Task.await(export, 30_000)
      assert conflict?(result), "a torn export: #{inspect(result)}\n#{dump}"
    end

    # Found by a review: the swap's RENAME takes its locks by name, byte by byte.
    # It held the record, which the export read last, and waited for a table the
    # export had read; the server ended the export as a deadlock's victim. The
    # tables here sort before the record, after it, on both sides of it, and in
    # another order by collation than by byte.
    for tables <- [~w(alpha), ~w(notes), ~w(alpha notes), ~w(items item_tags)], migrated? <- [true, false] do
      test "a migration that queues behind it leaves it whole: #{Enum.join(tables, ", ")}, " <>
             if(migrated?, do: "migrated before", else: "never migrated"),
           c do
        tables = unquote(tables)

        create =
          for t <- tables,
              do:
                "CREATE TABLE #{t} (id INT PRIMARY KEY, body VARCHAR(99)); INSERT INTO #{t} VALUES (1, 'first');"

        change = Enum.map_join(tables, " ", &"UPDATE #{&1} SET body = 'changed';")
        init = {"0001_init.sql", Enum.join(create, " ")}

        files =
          if unquote(migrated?) do
            assert {:ok, _} = MarionetteDB.migrate(c.db, c.ctx, [init])
            [init, {"0002_next.sql", change}]
          else
            root_client!(c.name, elem(init, 1))
            [{"0001_first.sql", change}]
          end

        export = paused_export(c.name, "INSERT INTO")
        assert_receive {:paused, exporter}, 10_000
        migration = Task.async(fn -> MarionetteDB.migrate(c.db, c.ctx, files) end)
        rename_waiting(c.name)
        send(exporter, :go)
        {result, dump} = Task.await(export, 30_000)
        assert {:ok, %{tables: n, rows: n}} = result
        assert n == length(tables)
        for t <- tables, do: assert(dump =~ "INSERT INTO `#{t}` (`id`, `body`) VALUES\n(1,'first');")
        refute dump =~ "changed"
        assert {:ok, %{applied: [_]}} = Task.await(migration, 60_000)
      end
    end

    test "Admin.export answers :ok with a migration queued behind it", c do
      defmodule Paused do
        @behaviour MarionetteDB.Export
        def open(pid, _), do: {:ok, pid}

        def write(pid, data) do
          if String.starts_with?(IO.iodata_to_binary(data), "INSERT INTO") do
            send(pid, {:paused, self()})
            receive do: (:go -> :ok)
          end

          :ok
        end

        def commit(_), do: {:ok, "paused"}
        def abort(_), do: :ok
      end

      {:ok, _} =
        start_supervised(
          {MarionetteDB,
           name: VDB.PausedExport,
           registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
           host: host_opts(),
           master_key: master_key(),
           export_destinations: %{paused: {Paused, self()}},
           maintenance_interval_ms: nil}
        )

      assert {:ok, _} = MarionetteDB.migrate(c.db, c.ctx, [@rev1])
      admin = Admin.Context.new(VDB.PausedExport, principal: "ops", capabilities: [:inventory, :operate])
      export = Task.async(fn -> Admin.export(admin, c.db.id, :paused) end)
      assert_receive {:paused, exporter}, 10_000
      files = [@rev1, {"0002_next.sql", "UPDATE notes SET body = 'changed';"}]
      migration = Task.async(fn -> MarionetteDB.migrate(c.db, c.ctx, files) end)
      rename_waiting(c.name)
      send(exporter, :go)
      assert {:ok, %{location: "paused", tables: 1, rows: 1}} = Task.await(export, 30_000)
      assert {:ok, %{applied: ["0002_next.sql"]}} = Task.await(migration, 60_000)
    end

    # Found by a review: information_schema leaves out a table that a waiting
    # RENAME holds, once the export holds a table itself. The export took that for
    # a table of generated columns and wrote its rows as empty tuples.
    test "a table held by a waiting RENAME is written whole", c do
      alias MarionetteDB.Adapter.MariaDB.Conn

      # By the tenant: the export has read `accounts` and comes to `user_roles`,
      # which the RENAME holds while it waits for a reader of `zzz`.
      root_client!(c.name, """
      CREATE TABLE accounts (id INT PRIMARY KEY);
      CREATE TABLE user_roles (id INT PRIMARY KEY, role VARCHAR(20));
      CREATE TABLE users (id INT PRIMARY KEY);
      CREATE TABLE zzz (id INT PRIMARY KEY);
      INSERT INTO user_roles VALUES (1, 'admin'), (2, 'guest');
      """)

      {:ok, reader} = direct(VDB.Test, c.db, :read)
      {:ok, _} = Conn.command(reader, "START TRANSACTION")
      {:ok, _} = Conn.command(reader, "SELECT * FROM zzz")
      export = paused_export(c.name, "CREATE TABLE `user_roles`")
      assert_receive {:paused, exporter}, 10_000

      rename =
        Task.async(fn ->
          sql =
            "RENAME TABLE `#{c.name}`.user_roles TO `#{c.name}`.other, `#{c.name}`.zzz TO `#{c.name}`.zzz2"

          direct_sql(VDB.Test, c.db, "SET STATEMENT lock_wait_timeout = 2 FOR " <> sql)
        end)

      rename_waiting(c.name)
      send(exporter, :go)
      {result, dump} = Task.await(export, 30_000)
      assert {:error, {:engine, 1205, _}} = Task.await(rename, 30_000)
      Conn.close(reader)
      assert {:ok, %{tables: 4, rows: 2}} = result
      assert dump =~ "INSERT INTO `user_roles` (`id`, `role`) VALUES\n(1,'admin'),\n(2,'guest');"
    end

    test "a table held by a migration's waiting swap is written whole", c do
      alias MarionetteDB.Adapter.MariaDB.Conn

      init =
        {"0001_init.sql",
         "CREATE TABLE items (id INT PRIMARY KEY, v INT); CREATE TABLE item_tags (id INT PRIMARY KEY, tag VARCHAR(20)); " <>
           "CREATE TABLE item_zzz (id INT PRIMARY KEY); INSERT INTO items VALUES (1, 1); " <>
           "INSERT INTO item_tags VALUES (1, 'red'), (2, 'green');"}

      assert {:ok, _} = MarionetteDB.migrate(c.db, c.ctx, [init])
      {:ok, reader} = direct(VDB.Test, c.db, :read)
      {:ok, _} = Conn.command(reader, "START TRANSACTION")
      {:ok, _} = Conn.command(reader, "SELECT * FROM item_zzz")
      export = paused_export(c.name, "CREATE TABLE `item_tags`")
      assert_receive {:paused, exporter}, 10_000
      files = [init, {"0002_next.sql", "UPDATE items SET v = v + 100;"}]
      migration = Task.async(fn -> MarionetteDB.migrate(c.db, c.ctx, files) end)
      rename_waiting(c.name)
      send(exporter, :go)
      {result, dump} = Task.await(export, 30_000)
      Conn.close(reader)
      assert {:ok, %{tables: 3, rows: 3}} = result
      assert dump =~ "INSERT INTO `item_tags` (`id`, `tag`) VALUES\n(1,'red'),\n(2,'green');"
      assert dump =~ "INSERT INTO `items` (`id`, `v`) VALUES\n(1,1);"
      assert {:ok, %{applied: ["0002_next.sql"]}} = Task.await(migration, 60_000)
    end

    test "writes that change no definition do not disturb it", c do
      for sql <- [
            "CREATE TABLE a (id INT PRIMARY KEY AUTO_INCREMENT, v INT)",
            "CREATE TABLE b (id INT PRIMARY KEY, v INT)",
            "INSERT INTO a (v) VALUES (1), (2)",
            "INSERT INTO b VALUES (1, 1)"
          ],
          do: {:ok, _} = MarionetteDB.query(c.db, c.ctx, sql)

      export = paused_export(c.name)
      assert_receive {:header, exporter}, 10_000

      # Inserts that move a counter, an update, a delete, and the first write with a
      # retry key, which creates the library's own table.
      for {sql, opts} <- [
            {"INSERT INTO a (v) VALUES (3)", []},
            {"UPDATE b SET v = 2", []},
            {"DELETE FROM a WHERE v = 1", []},
            {"INSERT INTO b VALUES (2, 2)", [retry_key: "first-key"]}
          ],
          do: assert({:ok, _} = MarionetteDB.query(c.db, c.ctx, sql, [], opts))

      send(exporter, :go)
      {result, dump} = Task.await(export, 30_000)
      assert {:ok, %{tables: 2, rows: 3}} = result
      # The snapshot from before the writes.
      assert dump =~ "(1,1)" and dump =~ "(2,2)" and not (dump =~ "(3,3)")
      refute dump =~ "marionettedb_"
    end

    # Found by a review: the counter was taken out of the whole definition, so a
    # name or a comment holding the same text could change unseen.
    test "only the table's own counter may move while it runs", c do
      fresh = fn ->
        for sql <- [
              "DROP TABLE IF EXISTS t",
              "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, `n AUTO_INCREMENT=17` INT " <>
                "COMMENT 'was AUTO_INCREMENT=17') COMMENT='next AUTO_INCREMENT=17'",
              "INSERT INTO t (`n AUTO_INCREMENT=17`) VALUES (1)"
            ],
            do: {:ok, _} = MarionetteDB.query(c.db, c.ctx, sql)
      end

      fresh.()
      export = paused_export(c.name)
      assert_receive {:header, exporter}, 10_000
      {:ok, _} = MarionetteDB.query(c.db, c.ctx, "INSERT INTO t (`n AUTO_INCREMENT=17`) VALUES (2), (3)")
      send(exporter, :go)
      {result, dump} = Task.await(export, 30_000)
      assert {:ok, %{tables: 1, rows: 1}} = result
      assert dump =~ "AUTO_INCREMENT=2 "
      assert dump =~ "`n AUTO_INCREMENT=17`" and dump =~ "'was AUTO_INCREMENT=17'"

      for change <- [
            "ALTER TABLE t RENAME COLUMN `n AUTO_INCREMENT=17` TO `n AUTO_INCREMENT=18`",
            "ALTER TABLE t MODIFY `n AUTO_INCREMENT=17` INT COMMENT 'was AUTO_INCREMENT=18'",
            "ALTER TABLE t COMMENT = 'next AUTO_INCREMENT=18'"
          ] do
        fresh.()
        export = paused_export(c.name)
        assert_receive {:header, exporter}, 10_000
        assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, change)
        send(exporter, :go)
        {result, dump} = Task.await(export, 30_000)
        assert conflict?(result), "#{change}: #{inspect(result)}\n#{dump}"
      end
    end

    test "a table created or renamed by the tenant while it runs fails it", c do
      for change <- ["CREATE TABLE later (id INT)", "RENAME TABLE b TO bb"] do
        {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE IF NOT EXISTS a (id INT)")
        {:ok, _} = MarionetteDB.query(c.db, c.ctx, "CREATE TABLE IF NOT EXISTS b (id INT)")
        export = paused_export(c.name)
        assert_receive {:header, exporter}, 10_000
        assert {:ok, _} = MarionetteDB.query(c.db, c.ctx, change)
        send(exporter, :go)
        {result, _} = Task.await(export, 30_000)
        assert conflict?(result) or match?({:error, %{error: {:engine, 1146, _}}}, result), change
        {:ok, _} = MarionetteDB.query(c.db, c.ctx, "DROP TABLE IF EXISTS later, bb")
      end
    end
  end
end
