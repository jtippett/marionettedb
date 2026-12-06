defmodule VirtualDB.FilterTest do
  use ExUnit.Case, async: true
  import VirtualDB.Filter, only: [classify: 1]

  @accept [
    {"SELECT 1", :read},
    {"  select * from memories where id = ? ;", :read},
    {"WITH t AS (SELECT 1) SELECT * FROM t", :read},
    {"(SELECT 1) UNION (SELECT 2)", :read},
    {"/* note */ SELECT 1 -- trailing", :read},
    {"# leading\nSELECT 1", :read},
    {"SELECT 'it''s; a /* string */ with -- stuff and SET and DIRECTORY'", :read},
    {~S|SELECT 'back\'slash; SET x', "dq \" ; XA"|, :read},
    {"SELECT `directory`, `set` FROM `sleep`", :read},
    {"INSERT INTO t (a) VALUES (?) ON DUPLICATE KEY UPDATE a = VALUES(a)", :write},
    {"UPDATE t SET a = 1", :write},
    {"REPLACE INTO t VALUES (1)", :write},
    {"DELETE FROM t", :write},
    {"CREATE TABLE t (id INT PRIMARY KEY) ENGINE=InnoDB", :ddl},
    {"CREATE OR REPLACE TABLE t (id INT)", :ddl},
    {"CREATE UNIQUE INDEX i ON t (a)", :ddl},
    {"ALTER TABLE t ADD COLUMN b TEXT", :ddl},
    {"DROP TABLE IF EXISTS t", :ddl},
    {"DROP INDEX i ON t", :ddl},
    {"TRUNCATE TABLE t", :ddl},
    {"RENAME TABLE a TO b", :ddl},
    {"SHOW TABLES", :read},
    {"SHOW CREATE TABLE t", :read},
    {"DESCRIBE t", :read},
    {"EXPLAIN SELECT 1", :read},
    {"SELECT 'naïve — ünïcode'", :read}
  ]

  @reject [
    "",
    ";",
    "-- only a comment",
    "SELECT 1; SELECT 2",
    "SELECT 1; DROP TABLE t",
    "SET SESSION max_statement_time = 0",
    "SET STATEMENT max_statement_time = 0 FOR SELECT 1",
    "/*!50000 SET SESSION max_statement_time = 0 */",
    "SELECT 1 /*!50000 + SLEEP(9) */",
    "SELECT 1 /*M!100000 x */",
    "SELECT '/*!50000 in a string */'",
    "/* c */ SET @a = 1",
    "XA START 'x'",
    "BEGIN",
    "START TRANSACTION",
    "COMMIT",
    "USE other",
    "CALL p()",
    "DO SLEEP(1)",
    "PREPARE s FROM 'SELECT 1'",
    "EXECUTE IMMEDIATE 'SELECT 1'",
    "HANDLER t OPEN",
    "LOCK TABLES t WRITE",
    "KILL 1",
    "FLUSH TABLES",
    "GRANT SELECT ON *.* TO x",
    "DROP DATABASE x",
    "CREATE DATABASE x",
    "ALTER DATABASE x CHARACTER SET latin1",
    "CREATE USER x",
    "CREATE VIEW v AS SELECT 1",
    "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
    "CREATE TEMPORARY TABLE t (id INT)",
    "CREATE PROCEDURE p() SELECT 1",
    "SHOW GLOBAL STATUS",
    "SHOW VARIABLES",
    "SHOW PROCESSLIST",
    "SHOW CREATE USER x",
    "CREATE TABLE t (id INT) DATA DIRECTORY='/tmp'",
    "CREATE TABLE t (id INT) data/**/directory = '/tmp'",
    "CREATE TABLE t (id INT) INDEX DIRECTORY='/tmp'",
    "SELECT GET_LOCK('a', 1)",
    "SELECT get_lock ('a', 1)",
    "SELECT SLEEP(5)",
    "SELECT BENCHMARK(1000000, MD5('a'))",
    "SELECT 1 INTO OUTFILE '/tmp/x'",
    "SELECT LOAD_FILE('/etc/passwd')",
    "SELECT 'unterminated",
    "SELECT `unterminated",
    "SELECT 1 /* unterminated",
    "SELECT 1--1",
    "SELECT 'a\\",
    "SELECT 1\0",
    <<"SELECT ", 0xFF>>,
    "SELECT 1 \x01",
    "INSERT INTO t (a) VALUES (1) RETURNING id"
  ]

  test "accepts ordinary agent SQL" do
    for {sql, kind} <- @accept, do: assert({sql, classify(sql)} == {sql, {:ok, kind}})
  end

  test "rejects everything outside the supported surface" do
    for sql <- @reject, do: assert(match?({:error, _}, classify(sql)), "accepted: #{inspect(sql)}")
  end
end
