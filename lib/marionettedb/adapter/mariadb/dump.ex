defmodule MarionetteDB.Adapter.MariaDB.Dump do
  @moduledoc false
  # A streaming logical dump of one database: CREATE TABLE statements followed
  # by multi-row INSERTs, written a batch at a time. No external tool, no shell,
  # no credentials on a command line.
  #
  # Values are rendered so that loading the dump reproduces them exactly:
  # numbers and temporal values are rendered by the server as text, binary
  # values are written as hex literals, and floats use the shortest text that
  # reads back to the same value. A value this module does not know how to
  # render fails the export; it is never written approximately. The same goes
  # for anything that is not a plain table: nothing is ever left out silently.
  #
  # The whole dump is read inside one consistent snapshot, so it is a single
  # point in time without stopping the database. The snapshot covers rows, not
  # the schema: the list of tables and their definitions are always read as
  # they are now. So the export notes the schema and the migration record when
  # it starts, and checks both again as it reads: if the tenant created,
  # dropped, renamed or altered a table, or a migration swapped its tables in,
  # while the dump ran, the export fails; it is never written from a mix of old
  # and new.
  #
  # A table the export has read stays locked against schema changes until the
  # snapshot ends, so from then on the export may wait for another session only
  # in the order in which the server takes such locks: by name, byte by byte. A
  # migration's RENAME takes them in that order too, so whichever comes second
  # waits for the other and neither is a deadlock's victim.

  alias MarionetteDB.Adapter.MariaDB.Conn

  @insert_bytes 262_144

  @integer ~w(tinyint smallint mediumint int bigint)
  @server_text_raw ~w(decimal year)
  @server_text_quoted ~w(date time datetime timestamp)
  @float ~w(float double)
  @binary ~w(binary varbinary tinyblob blob mediumblob longblob vector)
  @cast_binary ~w(bit geometry point linestring polygon multipoint multilinestring multipolygon geometrycollection)

  @metadata_limits %{max_rows: 100_000, max_result_bytes: 64 * 1_048_576}

  @header """
  -- MarionetteDB export. Load into an empty database.
  -- Binary values are written in hex, twice their size. To load a dump holding
  -- large values, raise max_allowed_packet on the client and the server.
  SET NAMES utf8mb4;
  SET time_zone = '+00:00';
  SET FOREIGN_KEY_CHECKS = 0;
  SET sql_mode = 'NO_AUTO_VALUE_ON_ZERO';

  """

  def run(conn, name, write) do
    # Session settings of a trusted account: render timestamps in UTC, and let
    # the cursor spill as far as the server-wide temporary-space limit allows.
    with {:ok, _} <- step(Conn.command(conn, "SET SESSION time_zone = '+00:00'"), 0),
         {:ok, _} <- step(Conn.command(conn, "SET SESSION max_tmp_session_space_usage = 0"), 0),
         {:ok, _} <- step(Conn.command(conn, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"), 0),
         {:ok, record} <- migrations(conn),
         {:ok, _} <- step(Conn.command(conn, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"), 0),
         {:ok, schema} <- schema(conn, name),
         {:ok, tables} <- plain_tables(schema),
         :ok <- put(write, @header),
         {before, rest} =
           Enum.split_while(tables, fn {table, _} -> table < MarionetteDB.Migrations.table() end),
         {:ok, totals} <- tables(conn, name, before, write, {0, 0}),
         :ok <- same_migrations(conn, record),
         {:ok, {rows, largest}} <- tables(conn, name, rest, write, totals),
         :ok <- same_tables(conn, tables, record),
         :ok <- put(write, "SET FOREIGN_KEY_CHECKS = 1;\n") do
      {:ok, %{tables: length(tables), rows: rows, max_statement_bytes: largest}}
    end
  end

  # Every table of the tenant, with its type and, for a plain table, its
  # definition, in the order of the server's locks. The library's own tables are
  # bookkeeping, not the tenant's data: the retry-key table may appear under
  # ordinary writes, and the migration record is checked on its own.
  defp schema(conn, name) do
    sql =
      "SELECT table_name, table_type FROM information_schema.tables " <>
        "WHERE table_schema = '#{name}' AND table_name NOT IN (#{MarionetteDB.Migrations.reserved_sql()}) " <>
        "ORDER BY BINARY table_name"

    with {:ok, %{rows: listed}} <- step(Conn.run(conn, sql, [], @metadata_limits), 0) do
      Enum.reduce_while(listed, {:ok, []}, fn
        [table, "BASE TABLE"], {:ok, acc} ->
          case definition(conn, table) do
            {:ok, create} -> {:cont, {:ok, [{table, "BASE TABLE", create} | acc]}}
            {:error, _} = error -> {:halt, error}
          end

        [table, type], {:ok, acc} ->
          {:cont, {:ok, [{table, type, nil} | acc]}}
      end)
      |> case do
        {:ok, acc} -> {:ok, Enum.reverse(acc)}
        error -> error
      end
    end
  end

  defp plain_tables(schema) do
    case Enum.find(schema, fn {_, type, _} -> type != "BASE TABLE" end) do
      nil -> {:ok, Enum.map(schema, fn {table, _, create} -> {table, create} end)}
      {table, type, _} -> {:error, %{error: {:unexportable, table, type}, phase: {:statement, 0}}}
    end
  end

  # Read again after the last row, before the snapshot ends. A table the tenant
  # created, dropped or renamed would leave a dump that matches no moment of the
  # database. So would the first migration of all, which creates the record:
  # there was none to read in its place, but it is here now if a swap came
  # before the export's first read.
  #
  # Names are enough: every listed table has been read and its definition
  # compared, and is still locked. SHOW TABLES reads nothing else, so it waits
  # for no lock and leaves no table out, whatever another session is holding.
  defp same_tables(conn, tables, record) do
    with {:ok, %{rows: rows}} <- step(Conn.run(conn, "SHOW TABLES", [], @metadata_limits), 0) do
      {reserved, now} =
        rows |> List.flatten() |> Enum.split_with(&(&1 in MarionetteDB.Migrations.reserved_tables()))

      cond do
        Enum.sort(now) != Enum.map(tables, &elem(&1, 0)) ->
          schema_changed(:tables)

        record == nil and MarionetteDB.Migrations.table() in reserved ->
          schema_changed(MarionetteDB.Migrations.table())

        true ->
          :ok
      end
    end
  end

  defp schema_changed(what), do: {:error, %{error: {:schema_changed, what}, phase: {:statement, 0}}}

  # A migration swaps in a whole new set of tables with one RENAME. A snapshot
  # taken after the copy was rebuilt but before the swap reads the new tables
  # without error, so a dump that listed its tables before the swap and read
  # them after it would mix the two, and could leave out a table the migration
  # added, or carry a change that touched rows only. Every migration that swaps
  # adds to the record, so a record that differs fails the export.
  #
  # The swap needs every table at once, the record included, so it can only land
  # before the export's first read; after that it waits for the export to finish.
  # The record is noted before the snapshot, as its own statement that leaves no
  # lock, and read again through the snapshot at its own place among the tables.
  # That read sees a swap that came earlier: the record is then the copy's
  # table, whose rows were written before the copy was rebuilt (CopySwap rebuilds
  # every table of the copy, the record included). A snapshot older than that
  # rebuild is refused the read (1412, `:conflict`); a newer one sees the new rows.
  #
  # A database that was never migrated has no record to read or to lock, and a
  # waiting RENAME may already hold its name. same_tables/3 looks for it instead.
  defp same_migrations(_conn, nil), do: :ok

  defp same_migrations(conn, record) do
    case migrations(conn) do
      {:ok, ^record} -> :ok
      {:ok, _} -> schema_changed(MarionetteDB.Migrations.table())
      {:error, _} = error -> error
    end
  end

  defp migrations(conn) do
    sql = "SELECT position, name, sha256 FROM #{ident(MarionetteDB.Migrations.table())} ORDER BY position"

    case Conn.run(conn, sql, [], @metadata_limits) do
      {:ok, %{rows: rows}} -> {:ok, rows}
      # Never migrated.
      {:error, {:engine, 1146, _}} -> {:ok, nil}
      {:error, error} -> {:error, %{error: error, phase: {:statement, 0}}}
    end
  end

  defp tables(_conn, _name, [], _write, totals), do: {:ok, totals}

  defp tables(conn, name, [{table, create} | rest], write, {rows, largest}) do
    with :ok <- put(write, [create, ";\n\n"]),
         :ok <- lock(conn, table),
         {:ok, columns} <- columns(conn, name, table),
         {:ok, {count, bytes}} <- data(conn, table, columns, write),
         :ok <- unchanged(conn, table, create),
         :ok <- put(write, "\n") do
      tables(conn, name, rest, write, {rows + count, max(largest, bytes)})
    end
  end

  # Opens the table inside the snapshot, which keeps its definition from changing
  # until the snapshot ends, and waits for any change under way. Without it,
  # information_schema leaves out a table that another session holds (warning
  # 1684), and answers as if it had no columns.
  defp lock(conn, table) do
    with {:ok, _} <- step(Conn.command(conn, "SELECT 1 FROM #{ident(table)} LIMIT 0"), 0), do: :ok
  end

  defp definition(conn, table) do
    with {:ok, %{rows: [[_, create | _]]}} <- step(Conn.command(conn, "SHOW CREATE TABLE #{ident(table)}"), 0),
         do: {:ok, create}
  end

  # A column added or dropped in place after the definition was noted would
  # leave a dump whose rows do not fit its CREATE TABLE. The definition is read
  # again after the rows, and any difference fails the export. The counter of an
  # AUTO_INCREMENT column moves with ordinary inserts and is ignored.
  defp unchanged(conn, table, create) do
    case definition(conn, table) do
      {:ok, now} ->
        if counterless(now) == counterless(create),
          do: :ok,
          else: schema_changed(table)

      {:error, _} = error ->
        error
    end
  end

  # The counter is taken out of the table options only, after the column list
  # closes and outside any parentheses. The same text in a name, a comment or a
  # default is part of the definition, and a change to it fails the export.
  defp counterless(nil), do: nil
  defp counterless(create), do: counterless(create, 0, false, <<>>)

  defp counterless(<<>>, _depth, _options?, out), do: out

  defp counterless(<<q, rest::binary>>, depth, options?, out) when q in [?`, ?'] do
    {out, rest} = quoted(rest, q, <<out::binary, q>>)
    counterless(rest, depth, options?, out)
  end

  defp counterless(<<" AUTO_INCREMENT=", d, rest::binary>>, 0, true, out) when d in ?0..?9,
    do: counterless(digitless(rest), 0, true, out)

  defp counterless(<<?(, rest::binary>>, depth, options?, out),
    do: counterless(rest, depth + 1, options?, <<out::binary, ?(>>)

  defp counterless(<<?), rest::binary>>, depth, options?, out),
    do: counterless(rest, depth - 1, options? or depth == 1, <<out::binary, ?)>>)

  defp counterless(<<c, rest::binary>>, depth, options?, out),
    do: counterless(rest, depth, options?, <<out::binary, c>>)

  # A quoted name or string, copied whole: a doubled quote stays inside it, and
  # so, in a string, does the character after a backslash.
  defp quoted(<<q, q, rest::binary>>, q, out), do: quoted(rest, q, <<out::binary, q, q>>)
  defp quoted(<<q, rest::binary>>, q, out), do: {<<out::binary, q>>, rest}
  defp quoted(<<?\\, c, rest::binary>>, ?', out), do: quoted(rest, ?', <<out::binary, ?\\, c>>)
  defp quoted(<<c, rest::binary>>, q, out), do: quoted(rest, q, <<out::binary, c>>)
  defp quoted(<<>>, _q, out), do: {out, <<>>}

  defp digitless(<<d, rest::binary>>) when d in ?0..?9, do: digitless(rest)
  defp digitless(rest), do: rest

  defp columns(conn, name, table) do
    sql =
      "SELECT column_name, data_type, generation_expression FROM information_schema.columns " <>
        "WHERE table_schema = '#{name}' AND table_name = ? ORDER BY ordinal_position"

    case Conn.run(conn, sql, [table], @metadata_limits) do
      # Every table has a column: the server has left this one out.
      {:ok, %{rows: []}} ->
        schema_changed(table)

      {:ok, %{rows: rows}} ->
        # Generated columns are computed on load and cannot be inserted.
        {:ok,
         for [column, type, generated] <- rows, generated in [nil, ""] do
           {column, kind(String.downcase(type))}
         end}

      {:error, error} ->
        {:error, %{error: error, phase: {:statement, 0}}}
    end
  end

  defp kind(type) when type in @integer, do: :integer
  defp kind(type) when type in @server_text_raw, do: :server_raw
  defp kind(type) when type in @server_text_quoted, do: :server_quoted
  defp kind(type) when type in @float, do: :float
  defp kind(type) when type in @binary, do: :binary
  defp kind(type) when type in @cast_binary, do: :cast_binary
  defp kind(_), do: :text

  defp data(conn, table, columns, write) do
    # A table of generated columns only still has rows; each is written as an empty tuple.
    {select, kinds} =
      case columns do
        [] ->
          {"1", [:skip]}

        _ ->
          {Enum.map_join(columns, ", ", fn
             {column, kind} when kind in [:server_raw, :server_quoted] -> "CAST(#{ident(column)} AS CHAR)"
             {column, :cast_binary} -> "CAST(#{ident(column)} AS BINARY)"
             {column, _} -> ident(column)
           end), Enum.map(columns, &elem(&1, 1))}
      end

    prefix = [
      "INSERT INTO ",
      ident(table),
      " (",
      Enum.map_join(columns, ", ", &ident(elem(&1, 0))),
      ") VALUES\n"
    ]

    result =
      Conn.stream(conn, "SELECT #{select} FROM #{ident(table)}", [], {0, 0}, fn rows, {count, largest} ->
        with {:ok, tuples} <- render_rows(rows, kinds),
             {:ok, bytes} <- write_inserts(write, prefix, tuples, largest) do
          {:cont, {count + length(rows), bytes}}
        else
          {:error, reason} -> {:halt, reason}
        end
      end)

    case result do
      {:ok, totals} ->
        {:ok, totals}

      {:error, {:halted, %{error: _} = failure}} ->
        {:error, failure}

      {:error, {:halted, reason}} ->
        {:error, %{error: {:unrenderable, table, reason}, phase: {:statement, 0}}}

      {:error, error} ->
        {:error, %{error: error, phase: {:statement, 0}}}
    end
  end

  defp render_rows(rows, kinds) do
    Enum.reduce_while(rows, {:ok, []}, fn row, {:ok, acc} ->
      case render_row(row, kinds, []) do
        {:ok, tuple} -> {:cont, {:ok, [tuple | acc]}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, Enum.reverse(acc)}
      error -> error
    end
  end

  defp render_row([], [], acc),
    do: {:ok, IO.iodata_to_binary(["(", acc |> Enum.reverse() |> Enum.intersperse(","), ")"])}

  defp render_row([_], [:skip], []), do: {:ok, "()"}

  defp render_row([value | values], [kind | kinds], acc) do
    case literal(value, kind) do
      {:ok, text} -> render_row(values, kinds, [text | acc])
      :error -> {:error, kind}
    end
  end

  defp literal(nil, _), do: {:ok, "NULL"}
  defp literal(v, :integer) when is_integer(v), do: {:ok, Integer.to_string(v)}
  defp literal(v, :float) when is_float(v), do: {:ok, Float.to_string(v)}
  defp literal(v, :float) when is_integer(v), do: {:ok, Integer.to_string(v)}

  defp literal(v, :server_raw) when is_binary(v),
    do: if(v =~ ~r/\A-?[0-9]+(\.[0-9]+)?\z/, do: {:ok, v}, else: {:ok, quote_text(v)})

  defp literal(v, :server_quoted) when is_binary(v), do: {:ok, quote_text(v)}
  defp literal(v, kind) when kind in [:binary, :cast_binary] and is_binary(v), do: {:ok, hex(v)}
  defp literal(v, :text) when is_binary(v), do: {:ok, quote_text(v)}
  defp literal(v, :text) when is_integer(v), do: {:ok, Integer.to_string(v)}
  defp literal(_, _), do: :error

  defp hex(<<>>), do: "''"
  defp hex(v), do: ["X'", Base.encode16(v), "'"]

  @doc false
  # Escapes for a server with backslash escapes on, which check_host/1 requires.
  def quote_text(v) do
    escaped =
      for <<c <- v>>, into: <<>> do
        case c do
          ?\\ -> "\\\\"
          ?' -> "\\'"
          0 -> "\\0"
          ?\n -> "\\n"
          ?\r -> "\\r"
          26 -> "\\Z"
          c -> <<c>>
        end
      end

    [?', escaped, ?']
  end

  # Returns the size of the largest statement written so far.
  defp write_inserts(_write, _prefix, [], largest), do: {:ok, largest}

  defp write_inserts(write, prefix, tuples, largest) do
    {batch, rest} = take_bytes(tuples, @insert_bytes, [])
    statement = [prefix, Enum.intersperse(batch, ",\n"), ";\n"]

    with :ok <- put(write, statement) do
      write_inserts(write, prefix, rest, max(largest, IO.iodata_length(statement)))
    end
  end

  # Always at least one row per statement, however large.
  defp take_bytes([tuple | rest], budget, []), do: take_bytes(rest, budget - byte_size(tuple), [tuple])

  defp take_bytes([tuple | rest], budget, acc) when byte_size(tuple) <= budget,
    do: take_bytes(rest, budget - byte_size(tuple), [tuple | acc])

  defp take_bytes(rest, _budget, acc), do: {Enum.reverse(acc), rest}

  defp put(write, data) do
    case write.(data) do
      :ok -> :ok
      {:error, reason} -> {:error, %{error: {:destination, reason}, phase: {:statement, 0}}}
    end
  end

  defp step({:ok, result}, _index), do: {:ok, result}
  defp step({:error, error}, index), do: {:error, %{error: error, phase: {:statement, index}}}

  defp ident(name), do: ["`", String.replace(name, "`", "``"), "`"] |> IO.iodata_to_binary()
end
