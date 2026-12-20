defmodule MarionetteDB.MigrationsTest do
  @moduledoc "The rules for migration files, without a server."
  use ExUnit.Case, async: true

  alias MarionetteDB.{Error, Filter, Migrations, Policy}

  describe "splitting a file" do
    for {name, sql, expected} <- [
          {"statements", "SELECT 1; SELECT 2;\n", ["SELECT 1", "SELECT 2"]},
          {"no final semicolon", "SELECT 1;SELECT 2", ["SELECT 1", "SELECT 2"]},
          {"nothing", " \n\t;; ; ", []},
          {"only comments", "-- a;b\n# c;d\n/* e;f */;", []},
          {"quotes", ~S|INSERT INTO t VALUES (';', ";", 'a\';b', 'a'';b'); SELECT `a;b`|,
           [~S|INSERT INTO t VALUES (';', ";", 'a\';b', 'a'';b')|, "SELECT `a;b`"]},
          {"a backslash is ordinary in an identifier", ~S|SELECT `a\`; SELECT 2|,
           [~S|SELECT `a\`|, "SELECT 2"]},
          {"comments with separators", "SELECT 1 -- x;y\n + 2; SELECT /* ; */ 3 # ;\n",
           ["SELECT 1 -- x;y\n + 2", "SELECT /* ; */ 3 # ;"]},
          {"two dashes without a space are not a comment", "SELECT 1--1; SELECT 2",
           ["SELECT 1--1", "SELECT 2"]},
          {"text beyond ASCII", "INSERT INTO t VALUES ('é;→'); SELECT 'ü'",
           ["INSERT INTO t VALUES ('é;→')", "SELECT 'ü'"]}
        ] do
      test name do
        assert Filter.split(unquote(sql)) == unquote(expected)
      end
    end

    test "never hides anything from the filter" do
      for sql <- [
            "SELECT 'open; SELECT 1",
            "SELECT 1; /* open; DROP TABLE x",
            "/*! DROP TABLE x */",
            "/*M! DROP TABLE x */;",
            "SELECT `open; SELECT 1",
            "/*/ SELECT 1"
          ] do
        assert Enum.any?(Filter.split(sql), &match?({:error, _}, Filter.classify(&1))), sql
      end
    end
  end

  defp parse(files, policy \\ []), do: Migrations.parse(files, Policy.new(policy))

  describe "a set of files" do
    test "is sorted by the bytes of the names, and hashed as given" do
      assert {:ok, [%{name: "10.sql"}, %{name: "2.sql"}, %{name: "B.sql"}, %{name: "a.sql"}] = files} =
               parse([
                 {"a.sql", "SELECT 1"},
                 {"2.sql", ""},
                 {"B.sql", "-- none"},
                 {"10.sql", "SELECT 1;\r\n"}
               ])

      assert hd(files).hash == :crypto.hash(:sha256, "SELECT 1;\r\n")
    end

    test "is refused when it is not one" do
      for bad <- [:x, [1], [{"a", 1}], [{1, "a"}], [{"a", "b", "c"}], %{"a" => "b"}] do
        assert {:error, %Error{category: :invalid_sql}} = parse(bad)
      end

      for name <- ["", "a b", "é", "/a", "-a", "a\n", "a\0", String.duplicate("a", 201)] do
        assert {:error, %Error{category: :invalid_sql}} = parse([{name, "SELECT 1"}]), inspect(name)
      end

      assert {:error, %Error{category: :invalid_sql, details: %{reason: :duplicate, file: "a"}}} =
               parse([{"a", "SELECT 1"}, {"b", "SELECT 1"}, {"a", "SELECT 1"}])

      assert {:error, %Error{category: :quota_exceeded}} = parse([{"a", "SELECT 11"}], max_migration_bytes: 8)
      assert {:error, %Error{category: :quota_exceeded}} = parse(for n <- 1..1001, do: {"#{n}", ""})
    end

    test "is refused with the file and statement at fault" do
      for sql <- [
            "CREATE VIEW v AS SELECT 1",
            "CREATE TRIGGER t BEFORE INSERT ON x FOR EACH ROW SET @a = 1",
            "CREATE PROCEDURE p() SELECT 1",
            "CREATE SEQUENCE s",
            "START TRANSACTION",
            "COMMIT",
            "USE other",
            "SET foreign_key_checks = 0",
            "SELECT * FROM marionettedb_migrations",
            "DROP TABLE `MarionetteDB_Migrations`",
            "ALTER DATABASE CHARACTER SET latin1",
            "DELIMITER //",
            "SELECT RELEASE_ALL_LOCKS()",
            "SELECT 'open"
          ] do
        assert {:error, %Error{category: :unsupported_sql, message: message, details: details}} =
                 parse([{"m/1.sql", "SELECT 1; " <> sql}])

        assert message =~ "m/1.sql, statement 2: "
        assert details == %{reason: :statement, file: "m/1.sql"}
      end

      assert {:error, %Error{category: :unsupported_sql}} =
               parse([{"a", "SELECT 12345678"}], max_sql_bytes: 10)
    end
  end

  describe "comparing with what is applied" do
    defp pending(applied, files) do
      # Each file is a comment, so that only its name and bytes matter.
      {:ok, files} = parse(for {name, text} <- files, do: {name, "-- " <> text})
      applied = for {name, text} <- applied, do: {name, :crypto.hash(:sha256, "-- " <> text)}
      with {:ok, pending} <- Migrations.pending(applied, files), do: Enum.map(pending, & &1.name)
    end

    test "only new files are left, in order" do
      assert pending([], [{"2", "b"}, {"1", "a"}]) == ["1", "2"]
      assert pending([{"1", "a"}], [{"3", "c"}, {"1", "a"}, {"2", "b"}]) == ["2", "3"]
      assert pending([{"1", "a"}], [{"1", "a"}]) == []
      assert pending([], []) == []
    end

    test "a changed, missing or early file is refused and named" do
      assert {:error, %Error{category: :conflict, details: %{reason: :changed, file: "1"}} = error} =
               pending([{"1", "a"}], [{"1", "a "}, {"2", "b"}])

      assert error.message ==
               "1 has changed since it was applied. Leave applied migrations as they were and add a new file."

      assert {:error, %Error{category: :conflict, details: %{reason: :missing, file: "1"}}} =
               pending([{"1", "a"}, {"2", "b"}], [{"2", "b"}, {"3", "c"}])

      assert {:error, %Error{category: :conflict, details: %{reason: :missing, file: "1"}}} =
               pending([{"1", "a"}], [])

      assert {:error, %Error{category: :conflict, details: %{reason: :early, file: "2"}} = error} =
               pending([{"1", "a"}, {"3", "c"}], [{"1", "a"}, {"2", "b"}, {"3", "c"}])

      assert error.message ==
               "2 sorts before a migration that has been applied. Name new migrations so they sort last."

      # Two applied files exchanged: both have changed.
      assert {:error, %Error{details: %{reason: :changed}}} =
               pending([{"1", "a"}, {"2", "b"}], [{"1", "b"}, {"2", "a"}])
    end
  end
end
