defmodule MarionetteDB.Schema do
  @moduledoc false
  # The queries behind describe, shared by the tenant and admin paths. Both are
  # scoped to one database: an unscoped information_schema query makes the
  # server look at every database on the host.

  @doc "`scope` is a trusted SQL expression naming the database: `DATABASE()` or a quoted validated name."
  def statements(scope) do
    # The library's own tables are bookkeeping and are not shown.
    hidden = "AND table_name NOT IN (#{MarionetteDB.Migrations.reserved_sql()})"

    [
      {"SELECT table_name, column_name, column_type, is_nullable, column_default, column_key, extra " <>
         "FROM information_schema.columns WHERE table_schema = #{scope} #{hidden} " <>
         "ORDER BY table_name, ordinal_position", []},
      {"SELECT table_name, index_name, non_unique, column_name FROM information_schema.statistics " <>
         "WHERE table_schema = #{scope} #{hidden} ORDER BY table_name, index_name, seq_in_index", []},
      {"SELECT VERSION()", []}
    ]
  end

  def limits(base), do: %{base | max_rows: 50_000, max_result_bytes: 16 * 1_048_576}

  def build([columns, indexes, version]) do
    index_map =
      indexes.rows
      |> Enum.group_by(fn [table, _, _, _] -> table end)
      |> Map.new(fn {table, rows} ->
        {table,
         rows
         |> Enum.chunk_by(fn [_, name, _, _] -> name end)
         |> Enum.map(fn [[_, name, non_unique, _] | _] = group ->
           %{name: name, unique: non_unique == 0, columns: Enum.map(group, &List.last/1)}
         end)}
      end)

    tables =
      columns.rows
      |> Enum.chunk_by(&hd/1)
      |> Enum.map(fn [[table | _] | _] = rows ->
        %{
          name: table,
          columns:
            Enum.map(rows, fn [_, name, type, nullable, default, key, extra] ->
              %{name: name, type: type, nullable: nullable == "YES", default: default, key: key, extra: extra}
            end),
          indexes: Map.get(index_map, table, [])
        }
      end)

    [[version]] = version.rows
    %{dialect: "MariaDB", version: version, tables: tables}
  end
end
