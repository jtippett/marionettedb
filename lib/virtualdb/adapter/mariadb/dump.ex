defmodule VirtualDB.Adapter.MariaDB.Dump do
  @moduledoc false
  # A streaming logical dump of one database: CREATE TABLE statements followed
  # by multi-row INSERTs, written a batch at a time. No external tool, no shell,
  # no credentials on a command line.
  #
  # Values are rendered so that loading the dump reproduces them exactly:
  # numbers and temporal values are rendered by the server as text, binary
  # values are written as hex literals, and floats use the shortest text that
  # reads back to the same value. A value this module does not know how to
  # render fails the export; it is never written approximately.

  alias VirtualDB.Adapter.MariaDB.Conn

  @insert_bytes 262_144

  @integer ~w(tinyint smallint mediumint int bigint)
  @server_text_raw ~w(decimal year)
  @server_text_quoted ~w(date time datetime timestamp)
  @float ~w(float double)
  @binary ~w(binary varbinary tinyblob blob mediumblob longblob vector)
  @cast_binary ~w(bit geometry point linestring polygon multipoint multilinestring multipolygon geometrycollection)

  @metadata_limits %{max_rows: 100_000, max_result_bytes: 64 * 1_048_576}

  @header """
  -- VirtualDB export. Load into an empty database.
  SET NAMES utf8mb4;
  SET time_zone = '+00:00';
  SET FOREIGN_KEY_CHECKS = 0;
  SET sql_mode = 'NO_AUTO_VALUE_ON_ZERO';

  """

  def run(conn, name, write) do
    # Session settings of a trusted account: render timestamps in UTC, and let
    # the cursor spill as far as the server-wide temporary-space limit allows.
    _ = Conn.command(conn, "SET SESSION time_zone = '+00:00'")
    _ = Conn.command(conn, "SET SESSION max_tmp_session_space_usage = 0")

    tables_sql =
      "SELECT table_name FROM information_schema.tables " <>
        "WHERE table_schema = '#{name}' AND table_type = 'BASE TABLE' ORDER BY table_name"

    with {:ok, %{rows: tables}} <- step(Conn.command(conn, tables_sql), 0),
         :ok <- put(write, @header),
         {:ok, rows} <- tables(conn, name, List.flatten(tables), write, 0),
         :ok <- put(write, "SET FOREIGN_KEY_CHECKS = 1;\n") do
      {:ok, %{tables: length(tables), rows: rows}}
    end
  end

  defp tables(_conn, _name, [], _write, rows), do: {:ok, rows}

  defp tables(conn, name, [table | rest], write, rows) do
    with {:ok, %{rows: [[_, create | _]]}} <- step(Conn.command(conn, "SHOW CREATE TABLE #{ident(table)}"), 0),
         :ok <- put(write, [create, ";\n\n"]),
         {:ok, columns} <- columns(conn, name, table),
         {:ok, count} <- data(conn, table, columns, write),
         :ok <- put(write, "\n") do
      tables(conn, name, rest, write, rows + count)
    end
  end

  defp columns(conn, name, table) do
    sql =
      "SELECT column_name, data_type, generation_expression FROM information_schema.columns " <>
        "WHERE table_schema = '#{name}' AND table_name = ? ORDER BY ordinal_position"

    with {:ok, %{rows: rows}} <- step(Conn.run(conn, sql, [table], @metadata_limits), 0) do
      # Generated columns are computed on load and cannot be inserted.
      {:ok,
       for [column, type, generated] <- rows, generated in [nil, ""] do
         {column, kind(String.downcase(type))}
       end}
    end
  end

  defp kind(type) when type in @integer, do: :integer
  defp kind(type) when type in @server_text_raw, do: :server_raw
  defp kind(type) when type in @server_text_quoted, do: :server_quoted
  defp kind(type) when type in @float, do: :float
  defp kind(type) when type in @binary, do: :binary
  defp kind(type) when type in @cast_binary, do: :cast_binary
  defp kind(_), do: :text

  defp data(_conn, _table, [], _write), do: {:ok, 0}

  defp data(conn, table, columns, write) do
    select =
      Enum.map_join(columns, ", ", fn
        {column, kind} when kind in [:server_raw, :server_quoted] -> "CAST(#{ident(column)} AS CHAR)"
        {column, :cast_binary} -> "CAST(#{ident(column)} AS BINARY)"
        {column, _} -> ident(column)
      end)

    kinds = Enum.map(columns, &elem(&1, 1))

    prefix = [
      "INSERT INTO ",
      ident(table),
      " (",
      Enum.map_join(columns, ", ", &ident(elem(&1, 0))),
      ") VALUES\n"
    ]

    result =
      Conn.stream(conn, "SELECT #{select} FROM #{ident(table)}", [], 0, fn rows, count ->
        with {:ok, tuples} <- render_rows(rows, kinds),
             :ok <- write_inserts(write, prefix, tuples) do
          {:cont, count + length(rows)}
        else
          {:error, reason} -> {:halt, reason}
        end
      end)

    case result do
      {:ok, count} ->
        {:ok, count}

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

  defp write_inserts(_write, _prefix, []), do: :ok

  defp write_inserts(write, prefix, tuples) do
    {batch, rest} = take_bytes(tuples, @insert_bytes, [])

    with :ok <- put(write, [prefix, Enum.intersperse(batch, ",\n"), ";\n"]) do
      write_inserts(write, prefix, rest)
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
