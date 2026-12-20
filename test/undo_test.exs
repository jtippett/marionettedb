defmodule MarionetteDB.UndoTest do
  @moduledoc "The kept copy of a migration against a real server: what it holds, who reaches it, and how it ends."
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
      other: Context.new(VDB.Node2, tenant_id: tenant),
      name: record(VDB.Test, db).physical_name,
      admin:
        Admin.Context.new(VDB.Test, principal: "ops", capabilities: [:inventory, :operate, :read_content])
    }
  end

  @init {"1",
         "CREATE TABLE notes (id INT PRIMARY KEY, body VARCHAR(99), secret VARCHAR(99)); " <>
           "CREATE TABLE tags (id INT PRIMARY KEY, note_id INT NOT NULL, " <>
           "CONSTRAINT tag_note FOREIGN KEY (note_id) REFERENCES notes (id)); " <>
           "INSERT INTO notes VALUES (1, 'one', 'kept safe'); INSERT INTO tags VALUES (1, 1)"}
  # Destroys a column and a table.
  @drop {"2",
         "ALTER TABLE notes DROP COLUMN secret; DROP TABLE tags; CREATE TABLE added (id INT PRIMARY KEY)"}

  defp q(c, sql, params \\ []), do: MarionetteDB.query(c.db, c.ctx, sql, params)

  defp rows(c, sql) do
    {:ok, result} = q(c, sql)
    result.rows
  end

  defp migrate(c, files), do: MarionetteDB.migrate(c.db, c.ctx, files)

  defp names(c) do
    {:ok, applied} = MarionetteDB.migrations(c.db, c.ctx)
    Enum.map(applied, & &1.name)
  end

  defp tables(c) do
    {:ok, %{tables: tables}} = MarionetteDB.describe(c.db, c.ctx)
    tables |> Enum.map(& &1.name) |> Enum.sort()
  end

  defp kept_copy(c) do
    {:ok, kept} = Admin.kept_copy(c.admin, c.db.id)
    kept
  end

  defp undo(c), do: Admin.undo_migration(c.admin, c.db.id)

  # The marker's time, moved into the past.
  defp age(c, interval),
    do: root!("UPDATE `#{kept(c.name)}`.marionettedb_kept SET made_at = made_at - INTERVAL #{interval}")

  defp findings(c, node \\ VDB.Test) do
    {:ok, findings} = Reconciler.run(Instance.fetch!(node))
    for %{database_id: id} = finding <- findings, id == c.db.id, do: {finding.kind, finding.action}
  end

  describe "a migration" do
    test "keeps the tables it replaced, and says so", c do
      assert kept_copy(c) == nil
      {:ok, _} = migrate(c, [@init])

      # Before the first migration there was nothing: that is kept too.
      assert %{migrations: [], precedes: "1"} = kept_copy(c)

      before = DateTime.utc_now() |> DateTime.to_naive()
      {:ok, _} = migrate(c, [@init, @drop])
      kept = kept_copy(c)

      assert kept.migrations == ["1"]
      assert kept.precedes == "2"
      assert kept.size_bytes > 0
      assert kept.physical_name == kept(c.name)
      assert kept.physical_name =~ ~r/\Avdb--#{Hold.id(c.name)}[0-9a-f]{8}k\z/
      assert abs(NaiveDateTime.diff(kept.made_at, before, :second)) < 30

      # What the migration destroyed is there, and nothing else is left behind.
      assert root!("SELECT secret FROM `#{kept.physical_name}`.notes").rows == [["kept safe"]]
      assert root!("SELECT note_id FROM `#{kept.physical_name}`.tags").rows == [[1]]
      assert scratch(c.name) == [kept.physical_name]
    end

    test "replaces the copy of the one before: there is never more than one", c do
      {:ok, _} = migrate(c, [@init])
      first = kept(c.name)
      {:ok, _} = migrate(c, [@init, @drop])
      second = kept(c.name)
      assert first != second
      assert scratch(c.name) == [second]

      third = {"3", "CREATE TABLE more (id INT PRIMARY KEY)"}
      {:ok, _} = migrate(c, [@init, @drop, third])
      assert scratch(c.name) == [kept(c.name)]
      assert %{migrations: ["1", "2"], precedes: "3"} = kept_copy(c)

      # Only the last one can be taken back.
      assert {:ok, %{migrations: ["1", "2"]}} = undo(c)
      assert tables(c) == ["added", "notes"]
    end

    test "that fails keeps the copy of the one before", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      kept = kept(c.name)

      assert {:error, %Error{details: %{reason: :failed}}} =
               migrate(c, [@init, @drop, {"3", "CREATE TABLE notes (id INT PRIMARY KEY)"}])

      assert scratch(c.name) == [kept]
      assert {:ok, %{migrations: ["1"]}} = undo(c)
    end

    test "keeps nothing when the policy says so" do
      policy = [migration_keep_ms: 0]

      {:ok, _} =
        MarionetteDB.start_link(
          name: VDB.KeepNone,
          registry: {MarionetteDB.Registry.Ecto, MarionetteDB.TestRepo},
          host: host_opts(),
          master_key: master_key(),
          policy: policy,
          maintenance_interval_ms: nil,
          check_host: false
        )

      ctx = Context.new(VDB.KeepNone, tenant_id: unique("tenant"))
      {:ok, db} = MarionetteDB.open(ctx, "main", create: true)
      {:ok, _} = MarionetteDB.migrate(db, ctx, [@init])
      assert scratch(record(VDB.KeepNone, db).physical_name) == []

      assert_raise ArgumentError, fn -> MarionetteDB.Policy.new(migration_keep_ms: -1) end
    end
  end

  describe "undo_migration/2" do
    test "puts back what the migration destroyed, with the record to match, and can be undone once", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = q(c, "INSERT INTO notes VALUES (2, 'two', 'also safe')")
      {:ok, _} = migrate(c, [@init, @drop])
      {:ok, _} = q(c, "INSERT INTO notes VALUES (3, 'since')")
      {:ok, _} = q(c, "INSERT INTO added VALUES (1)")
      migrated = kept(c.name)

      assert {:ok, %{migrations: ["1"]}} = undo(c)

      # The column, the table and the foreign key are back, and the record says so.
      assert rows(c, "SELECT id, secret FROM notes ORDER BY id") == [[1, "kept safe"], [2, "also safe"]]
      assert rows(c, "SELECT note_id FROM tags") == [[1]]
      assert tables(c) == ["notes", "tags"]
      assert names(c) == ["1"]
      assert {:error, %Error{code: 1452}} = q(c, "INSERT INTO tags VALUES (2, 99)")
      assert {:ok, _} = q(c, "INSERT INTO tags VALUES (2, 2)")

      # The tables that left are the kept copy now: one copy, a new one.
      kept = kept_copy(c)
      assert kept.migrations == ["1", "2"]
      assert kept.precedes == nil
      assert kept.physical_name != migrated
      assert scratch(c.name) == [kept.physical_name]
      assert root!("SELECT id FROM `#{kept.physical_name}`.notes ORDER BY id").rows == [[1], [2], [3]]

      # Undoing the undo returns to the migrated state, with the writes made in it.
      assert {:ok, %{migrations: ["1", "2"]}} = undo(c)
      assert rows(c, "SELECT * FROM notes ORDER BY id") == [[1, "one"], [2, "two"], [3, "since"]]
      assert rows(c, "SELECT * FROM added") == [[1]]
      assert tables(c) == ["added", "notes"]
      assert names(c) == ["1", "2"]
      assert %{migrations: ["1"], precedes: "2"} = kept_copy(c)
      assert root!("SELECT note_id FROM `#{kept(c.name)}`.tags ORDER BY id").rows == [[1], [2]]
      assert scratch(c.name) == [kept(c.name)]
    end

    test "leaves the files it took back to be applied again", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      {:ok, _} = undo(c)
      assert {:ok, %{applied: ["2"]}} = migrate(c, [@init, @drop])
      assert tables(c) == ["added", "notes"]
      assert %{migrations: ["1"], precedes: "2"} = kept_copy(c)
    end

    test "back to before the first migration leaves no tables", c do
      {:ok, _} = migrate(c, [@init])
      assert {:ok, %{migrations: []}} = undo(c)
      assert tables(c) == []
      assert names(c) == []
      assert {:ok, %{migrations: ["1"]}} = undo(c)
      assert rows(c, "SELECT id FROM notes") == [[1]]
    end

    test "says when there is nothing to put back, and needs the capability", c do
      assert {:error, %Error{category: :not_found}} = undo(c)
      {:ok, _} = migrate(c, [@init])
      viewer = Admin.Context.new(VDB.Test, principal: "viewer", capabilities: [:inventory])
      assert {:error, %Error{category: :forbidden}} = Admin.undo_migration(viewer, c.db.id)
      assert {:ok, kept} = Admin.kept_copy(viewer, c.db.id)
      refute is_map_key(kept, :physical_name)
      assert tables(c) == ["notes", "tags"]
    end

    test "runs under the migration lock: refused while another holds it, allowed under one's own", c do
      {:ok, _} = migrate(c, [@init])
      test = self()

      holder =
        spawn(fn ->
          MarionetteDB.with_migration_lock(c.db, c.other, fn ->
            send(test, :held)
            receive do: (:stop -> :ok)
          end)

          send(test, :released)
        end)

      assert_receive :held, 5_000
      assert {:error, %Error{category: :conflict}} = undo(c)
      assert tables(c) == ["notes", "tags"]
      send(holder, :stop)
      assert_receive :released, 5_000

      assert {:ok, {:ok, %{migrations: []}}} =
               MarionetteDB.with_migration_lock(c.db, c.ctx, fn -> undo(c) end)

      assert tables(c) == []
    end

    test "waits for a write that is running, which lands in the tables that leave", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      {:ok, conn} = direct(VDB.Test, c.db)
      :ok = Hold.enter(conn, c.name)
      {:ok, _} = Conn.command(conn, "START TRANSACTION")
      {:ok, _} = Conn.command(conn, "INSERT INTO notes VALUES (7, 'in flight')")

      task = Task.async(fn -> undo(c) end)
      wait_for(fn -> holder(c.name) end)
      Process.sleep(200)
      assert Task.yield(task, 0) == nil
      # New writers are held off meanwhile.
      assert {:error, %Error{category: :busy}} = q(c, "INSERT INTO notes VALUES (8, 'late')")
      {:ok, _} = Conn.command(conn, "COMMIT")
      Conn.close(conn)

      assert {:ok, %{migrations: ["1"]}} = Task.await(task, 60_000)
      assert rows(c, "SELECT id FROM notes") == [[1]]
      assert root!("SELECT id FROM `#{kept(c.name)}`.notes ORDER BY id").rows == [[1], [7]]
      assert {:ok, _} = q(c, "INSERT INTO notes VALUES (8, 'after', 's')")
    end

    test "a read transaction that began before it does not read both states", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      {:ok, reader} = direct(VDB.Test, c.db, :read)
      {:ok, _} = Conn.command(reader, "START TRANSACTION WITH CONSISTENT SNAPSHOT")

      assert {:ok, _} = undo(c)
      assert {:error, {:engine, 1412, _}} = Conn.command(reader, "SELECT * FROM notes")
      Conn.close(reader)
    end

    test "works on a suspended database, and is refused for one being deleted", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      {:ok, _} = Admin.suspend(c.admin, c.db.id)
      assert scratch(c.name) == [kept(c.name)]
      assert {:ok, %{migrations: ["1"]}} = undo(c)
      {:ok, _} = Admin.resume(c.admin, c.db.id)
      assert tables(c) == ["notes", "tags"]

      {:ok, _} = Admin.delete(c.admin, c.db.id, confirmation: "main")
      kept = kept(c.name)
      assert kept != nil
      assert {:error, %Error{category: :conflict}} = undo(c)
      assert scratch(c.name) == [kept]
    end
  end

  describe "the tenant" do
    test "cannot read or name the kept copy", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      kept = kept(c.name)

      for access <- [:write, :read] do
        assert {:error, %Error{category: :forbidden}} =
                 MarionetteDB.query(c.db, c.ctx, "SELECT * FROM `#{kept}`.notes", [], access: access)

        # Straight to the server, with no filter in the way: the grants alone refuse.
        assert {:error, {:engine, code, _}} =
                 direct_sql(VDB.Test, c.db, "SELECT secret FROM `#{kept}`.notes", access)

        assert code in [1044, 1142]
        assert {:error, {:engine, _, _}} = direct_sql(VDB.Test, c.db, "USE `#{kept}`", access)
        {:ok, %{rows: listed}} = direct_sql(VDB.Test, c.db, "SHOW DATABASES", access)
        refute kept in List.flatten(listed)
      end

      for sql <- [
            "DROP DATABASE `#{kept}`",
            "CREATE TABLE `#{kept}`.mine (id INT PRIMARY KEY)",
            "RENAME TABLE `#{kept}`.notes TO notes_back",
            "INSERT INTO notes SELECT id, body FROM `#{kept}`.notes"
          ] do
        assert {:error, {:engine, _, _}} = direct_sql(VDB.Test, c.db, sql)
      end

      for table <- ~w(marionettedb_kept marionettedb_kept_next MARIONETTEDB_KEPT) do
        assert {:error, %Error{category: :unsupported_sql}} =
                 q(c, "CREATE TABLE #{table} (id INT PRIMARY KEY)")

        assert {:error, %Error{category: :unsupported_sql}} = q(c, "SELECT * FROM `#{table}`")
      end

      assert root!("SELECT secret FROM `#{kept}`.notes").rows == [["kept safe"]]
    end

    test "is not charged for it: sizes and limits count only its own database", _c do
      ctx = Context.new(VDB.Quota, tenant_id: unique("tenant"))
      admin = Admin.Context.new(VDB.Quota, principal: "ops", capabilities: [:inventory, :operate])
      {:ok, db} = MarionetteDB.open(ctx, "main", create: true)
      name = record(VDB.Quota, db).physical_name

      {:ok, _} =
        MarionetteDB.migrate(db, ctx, [{"1", "CREATE TABLE big (id INT PRIMARY KEY, body VARCHAR(2000))"}])

      # Well over half of a 2 MiB limit, once the server's own overhead is counted.
      for chunk <- Enum.chunk_every(1..400, 100) do
        values = Enum.map_join(chunk, ", ", &"(#{&1}, REPEAT('x', 2000))")
        {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO big VALUES #{values}")
      end

      {:ok, _} =
        MarionetteDB.migrate(db, ctx, [
          {"1", "CREATE TABLE big (id INT PRIMARY KEY, body VARCHAR(2000))"},
          {"2", "ALTER TABLE big ADD COLUMN more INT"}
        ])

      root!("ANALYZE TABLE `#{name}`.big")
      root!("ANALYZE TABLE `#{kept(name)}`.big")
      {:ok, stats} = Admin.stats(admin, db.id)
      {:ok, kept} = Admin.kept_copy(admin, db.id)
      {:ok, info} = Admin.get(admin, db.id)

      # Together the two are over the limit; the database alone is not, and is not restricted.
      assert kept.size_bytes > 500_000
      assert stats.size_bytes + kept.size_bytes > 2 * 1_048_576
      assert stats.size_bytes < 2 * 1_048_576
      assert stats.table_count == 1
      assert info.over_quota == []
      assert {:ok, _} = MarionetteDB.query(db, ctx, "INSERT INTO big (id, body) VALUES (9999, 'still room')")
    end
  end

  describe "the reconciler" do
    test "leaves a kept copy alone inside its period, and removes it after", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      kept = kept(c.name)

      age(c, "6 DAY")
      assert findings(c) == []
      assert findings(c, VDB.Node2) == []
      assert kept(c.name) == kept

      age(c, "2 DAY")
      assert findings(c) == [{:kept_copy_expired, :repaired}]
      assert scratch(c.name) == []
      assert kept_copy(c) == nil
      assert {:error, %Error{category: :not_found}} = undo(c)
      assert tables(c) == ["added", "notes"]
      assert findings(c) == []
    end

    test "runs from the background worker", c do
      {:ok, _} = migrate(c, [@init])
      age(c, "8 DAY")

      {:ok, worker} =
        MarionetteDB.Maintenance.start_link(
          name: :"maintenance-#{System.unique_integer([:positive])}",
          instance: VDB.Test,
          interval_ms: 50,
          reconcile_interval_ms: 50
        )

      wait_for(fn -> scratch(c.name) == [] end, 3_000)
      GenServer.stop(worker)
    end

    # What a server stopped between the swap and the clearing up would hold:
    # the new kept copy, the one before it, and the emptied copy database.
    test "resolves a crash between the swap and the clearing up", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      kept = kept(c.name)
      id = Hold.id(c.name)

      before = "vdb--#{id}00000001k"
      root!("CREATE DATABASE `#{before}`")
      root!("CREATE TABLE `#{before}`.notes (id INT PRIMARY KEY)")

      root!(
        "CREATE TABLE `#{before}`.marionettedb_kept (id TINYINT PRIMARY KEY, made_at DATETIME(6) NOT NULL)"
      )

      root!("INSERT INTO `#{before}`.marionettedb_kept VALUES (1, UTC_TIMESTAMP(6) - INTERVAL 1 HOUR)")
      root!("CREATE DATABASE `vdb--#{id}00000002c`")

      assert kept(c.name) == kept
      assert kept_copy(c).physical_name == kept
      assert findings(c) == [{:migration_leftover, :repaired}]
      assert scratch(c.name) == [kept]
      assert {:ok, %{migrations: ["1"]}} = undo(c)
      assert rows(c, "SELECT secret FROM notes") == [["kept safe"]]
    end

    # And one stopped before the swap: the place for the old tables is there,
    # with its marker not yet named, and must never be taken for a kept copy.
    test "never takes the leftovers of a migration that did not swap for a kept copy", c do
      {:ok, _} = migrate(c, [@init])
      kept = kept(c.name)
      id = Hold.id(c.name)

      unswapped = "vdb--#{id}00000003k"
      root!("CREATE DATABASE `#{unswapped}`")

      root!(
        "CREATE TABLE `#{unswapped}`.marionettedb_kept_next (id TINYINT PRIMARY KEY, made_at DATETIME(6) NOT NULL)"
      )

      root!(
        "INSERT INTO `#{unswapped}`.marionettedb_kept_next VALUES (1, UTC_TIMESTAMP(6) + INTERVAL 1 HOUR)"
      )

      assert kept_copy(c).physical_name == kept
      # An undo clears it away before it looks for the copy to put back.
      assert {:ok, %{migrations: []}} = undo(c)
      refute unswapped in scratch(c.name)
      assert tables(c) == []
    end
  end

  describe "the rest of a database's life" do
    test "a purge removes the kept copy, and an export leaves it out", c do
      {:ok, _} = migrate(c, [@init])
      {:ok, _} = migrate(c, [@init, @drop])
      kept = kept(c.name)

      {:ok, %{location: location, tables: 2}} = Admin.export(c.admin, c.db.id, :local)
      dump = File.read!(location)
      assert dump =~ "added"
      refute dump =~ "secret"
      refute dump =~ "tags"
      refute dump =~ "marionettedb_kept"
      refute dump =~ kept

      {:ok, _} = Admin.delete(c.admin, c.db.id, confirmation: "main")
      assert scratch(c.name) == [kept]
      {:ok, _} = Admin.purge(c.admin, c.db.id)
      assert scratch(c.name) == []
      assert findings(c) == []
    end
  end
end
