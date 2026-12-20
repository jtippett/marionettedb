defmodule MarionetteDB.Migrations do
  @moduledoc false
  # The rules for migration files: what a valid set is, and how it is compared
  # with what a database has already applied. No input or output happens here.
  #
  # What was applied is recorded by name and SHA-256 in a table inside the
  # tenant's database, written into the copy before the swap, so the record
  # changes together with the schema or not at all.

  alias MarionetteDB.{Error, Filter}

  @table "marionettedb_migrations"
  @max_files 1_000

  @type file :: %{name: String.t(), hash: binary(), statements: [String.t()]}
  @type applied :: {String.t(), binary()}

  @doc "The reserved table, in every tenant database that has been migrated."
  def table, do: @table

  @doc "The table that marks a migration's old tables as a kept copy. Never in a tenant database."
  def kept_table, do: "marionettedb_kept"

  @doc "The marker's name until the swap that makes the copy a kept one."
  def staged_kept_table, do: "marionettedb_kept_next"

  @doc """
  Every table name the library keeps for itself. Tenant SQL may name none of
  them: the first two live inside tenant databases, and the others are moved
  about beside a tenant's tables, so one of the tenant's own with that name
  would be in the way.
  """
  def reserved_tables, do: [MarionetteDB.RetryKey.table(), @table, kept_table(), staged_kept_table()]

  @doc "The same, as a quoted SQL list."
  def reserved_sql, do: Enum.map_join(reserved_tables(), ", ", &"'#{&1}'")

  @doc "Checks the files, sorts them by name and splits each into statements."
  @spec parse(term(), MarionetteDB.Policy.t()) :: {:ok, [file()]} | {:error, Error.t()}
  def parse(files, policy) when is_list(files) do
    cond do
      not Enum.all?(files, &match?({name, sql} when is_binary(name) and is_binary(sql), &1)) ->
        {:error, Error.new(:invalid_sql, "migrations must be a list of {file name, SQL} pairs")}

      length(files) > @max_files ->
        {:error, Error.new(:quota_exceeded, "at most #{@max_files} migration files are allowed")}

      files |> Enum.map(fn {_, sql} -> byte_size(sql) end) |> Enum.sum() > policy.max_migration_bytes ->
        {:error,
         Error.new(:quota_exceeded, "the migration files are larger than #{policy.max_migration_bytes} bytes")}

      true ->
        # Names are compared byte by byte, here and in the recorded order.
        files = Enum.sort_by(files, &elem(&1, 0))

        with :ok <- names(Enum.map(files, &elem(&1, 0))), do: parse_each(files, policy, [])
    end
  end

  def parse(_, _),
    do: {:error, Error.new(:invalid_sql, "migrations must be a list of {file name, SQL} pairs")}

  defp names(names) do
    invalid = Enum.find(names, &(not (&1 =~ ~r/\A[A-Za-z0-9][A-Za-z0-9._\/-]{0,199}\z/)))
    duplicate = List.first(names -- Enum.uniq(names))

    cond do
      invalid ->
        {:error,
         Error.new(
           :invalid_sql,
           "a migration file name must be 1 to 200 letters, digits, '.', '_', '-' or '/', and start with a letter or digit"
         )}

      duplicate ->
        {:error, refusal(:invalid_sql, :duplicate, duplicate, "#{duplicate} is given twice")}

      true ->
        :ok
    end
  end

  defp parse_each([], _policy, acc), do: {:ok, Enum.reverse(acc)}

  defp parse_each([{name, sql} | rest], policy, acc) do
    statements = Filter.split(sql)

    case statements |> Enum.with_index(1) |> Enum.find_value(&refused(&1, policy)) do
      nil ->
        file = %{name: name, hash: :crypto.hash(:sha256, sql), statements: statements}
        parse_each(rest, policy, [file | acc])

      {index, reason} ->
        {:error, refusal(:unsupported_sql, :statement, name, "#{name}, statement #{index}: #{reason}")}
    end
  end

  defp refused({sql, index}, policy) do
    if byte_size(sql) > policy.max_sql_bytes do
      {index, "the statement is larger than #{policy.max_sql_bytes} bytes"}
    else
      case Filter.classify(sql) do
        {:ok, _} -> nil
        {:error, reason} -> {index, reason}
      end
    end
  end

  @doc """
  Compares the files with what is applied and returns those still to run.
  Applied files must all be present and unchanged, and every new file must sort
  after the last applied one.
  """
  @spec pending([applied()], [file()]) :: {:ok, [file()]} | {:error, Error.t()}
  def pending(applied, files) do
    given = Map.new(files, &{&1.name, &1.hash})
    done = MapSet.new(applied, &elem(&1, 0))
    last = applied |> Enum.map(&elem(&1, 0)) |> Enum.max(fn -> "" end)
    new = Enum.reject(files, &MapSet.member?(done, &1.name))

    missing = Enum.find(applied, fn {name, _} -> not is_map_key(given, name) end)
    changed = Enum.find(applied, fn {name, hash} -> is_map_key(given, name) and given[name] != hash end)
    early = Enum.find(new, &(&1.name < last))

    cond do
      changed ->
        {name, _} = changed

        {:error,
         refusal(
           :conflict,
           :changed,
           name,
           "#{name} has changed since it was applied. Leave applied migrations as they were and add a new file."
         )}

      missing ->
        {name, _} = missing

        {:error,
         refusal(
           :conflict,
           :missing,
           name,
           "#{name} has been applied but is missing. Keep every applied migration and add a new file."
         )}

      early ->
        {:error,
         refusal(
           :conflict,
           :early,
           early.name,
           "#{early.name} sorts before a migration that has been applied. Name new migrations so they sort last."
         )}

      true ->
        {:ok, new}
    end
  end

  defp refusal(category, reason, file, message),
    do: %{Error.new(category, message) | details: %{reason: reason, file: file}}
end
