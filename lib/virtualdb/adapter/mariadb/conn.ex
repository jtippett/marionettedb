defmodule VirtualDB.Adapter.MariaDB.Conn do
  @moduledoc """
  The only module that touches `MyXQL.Client`.

  `MyXQL.Client` is not a documented interface, so MyXQL is pinned to an exact
  version and everything VirtualDB needs from it is wrapped here: one
  short-lived connection, prepared statements only, and cursor fetches that stop
  at a row and byte limit.
  """

  import MyXQL.Protocol.Records
  alias MyXQL.Client
  alias MyXQL.Protocol.Flags
  alias VirtualDB.Result

  @type error :: {:engine, code :: integer(), message :: String.t()} | {:network, term()} | :undecodable
  @type t :: %Client{}

  @first_batch 16
  @max_batch 500

  @spec connect(VirtualDB.Host.t(), String.t(), String.t(), String.t() | nil) ::
          {:ok, t()} | {:error, error()}
  def connect(host, username, password, database) do
    opts =
      [
        hostname: host.hostname,
        port: host.port,
        username: username,
        password: password,
        database: database,
        connect_timeout: host.connect_timeout,
        handshake_timeout: host.connect_timeout
      ] ++ if(host.ssl == false, do: [], else: [ssl: host.ssl])

    try do
      case Client.connect(opts) do
        {:ok, client} -> {:ok, client}
        {:error, err_packet(code: code, message: message)} -> {:error, {:engine, code, message}}
        {:error, reason} -> {:error, {:network, reason}}
      end
    rescue
      e -> {:error, {:network, {:driver, e.__struct__}}}
    end
  end

  @spec connection_id(t()) :: non_neg_integer()
  def connection_id(%Client{connection_id: id}), do: id

  @spec close(t()) :: :ok
  def close(client) do
    Client.disconnect(client)
    :ok
  catch
    _, _ -> :ok
  end

  @doc "Runs a trusted, internally built statement over the text protocol. Never used for tenant SQL."
  @spec command(t(), iodata()) :: {:ok, Result.t()} | {:error, error()}
  def command(client, sql) do
    client |> Client.com_query(sql) |> to_result()
  end

  @doc """
  Runs one statement as a prepared statement. A statement that returns rows is
  read through a server cursor, at most `max_rows` rows and about
  `max_result_bytes` bytes.
  """
  @spec run(t(), String.t(), [term()], %{max_rows: pos_integer(), max_result_bytes: pos_integer()}) ::
          {:ok, Result.t()} | {:error, error()}
  def run(client, sql, params, limits) do
    do_run(client, sql, params, limits)
  rescue
    # MyXQL raises on values it has no Elixir form for: geometry without a codec, TIME beyond a day.
    # The connection's protocol state is unknown afterwards; the caller must only close it.
    _ -> {:error, :undecodable}
  end

  defp do_run(client, sql, params, limits) do
    case Client.com_stmt_prepare(client, sql) do
      {:ok, com_stmt_prepare_ok(statement_id: id, num_columns: columns, num_params: expected)} ->
        try do
          cond do
            expected != length(params) ->
              {:error,
               {:engine, 1210,
                "statement has #{expected} placeholders but #{length(params)} parameters were given"}}

            columns > 0 ->
              run_rows(client, id, params, limits)

            true ->
              client |> Client.com_stmt_execute(id, params, :cursor_type_no_cursor) |> to_result()
          end
        after
          Client.com_stmt_close(client, id)
        end

      {:ok, err_packet(code: code, message: message)} ->
        {:error, {:engine, code, message}}

      {:error, reason} ->
        {:error, {:network, reason}}
    end
  end

  @doc """
  Runs one row-returning statement and passes the rows to `fun` in batches,
  never holding more than one batch. `fun` returns `{:cont, acc}` or
  `{:halt, reason}`. Trusted internal use only (export).
  """
  @spec stream(t(), String.t(), [term()], acc, ([[term()]], acc -> {:cont, acc} | {:halt, term()})) ::
          {:ok, acc} | {:error, error() | {:halted, term()}}
        when acc: term()
  def stream(client, sql, params, acc, fun) do
    case Client.com_stmt_prepare(client, sql) do
      {:ok, com_stmt_prepare_ok(statement_id: id)} ->
        try do
          case Client.com_stmt_execute(client, id, params, :cursor_type_read_only) do
            {:ok, resultset(column_defs: defs, rows: rows, status_flags: flags)} ->
              if Flags.has_status_flag?(flags, :server_status_cursor_exists),
                do: stream_fetch(client, id, defs, acc, fun, @first_batch),
                else: stream_batch(rows, acc, fun)

            {:ok, err_packet(code: code, message: message)} ->
              {:error, {:engine, code, message}}

            {:ok, ok_packet()} ->
              {:ok, acc}

            {:error, reason} ->
              {:error, {:network, reason}}
          end
        after
          Client.com_stmt_close(client, id)
        end

      {:ok, err_packet(code: code, message: message)} ->
        {:error, {:engine, code, message}}

      {:error, reason} ->
        {:error, {:network, reason}}
    end
  end

  @stream_batch_bytes 1_048_576

  defp stream_fetch(client, id, defs, acc, fun, batch) do
    case Client.com_stmt_fetch(client, id, defs, batch) do
      {:ok, resultset(rows: rows, status_flags: flags)} ->
        with {:ok, acc} <- stream_batch(rows, acc, fun) do
          if Flags.has_status_flag?(flags, :server_status_last_row_sent) or rows == [] do
            {:ok, acc}
          else
            average = max(div(:erlang.external_size(rows), length(rows)), 1)
            next = div(@stream_batch_bytes, average) |> max(1) |> min(@max_batch)
            stream_fetch(client, id, defs, acc, fun, next)
          end
        end

      {:ok, err_packet(code: code, message: message)} ->
        {:error, {:engine, code, message}}

      {:error, reason} ->
        {:error, {:network, reason}}
    end
  end

  defp stream_batch([], acc, _fun), do: {:ok, acc}

  defp stream_batch(rows, acc, fun) do
    case fun.(rows, acc) do
      {:cont, acc} -> {:ok, acc}
      {:halt, reason} -> {:error, {:halted, reason}}
    end
  end

  defp run_rows(client, id, params, limits) do
    case Client.com_stmt_execute(client, id, params, :cursor_type_read_only) do
      {:ok, resultset(column_defs: defs, rows: rows, status_flags: flags, num_warnings: warnings)} ->
        base = %Result{columns: Enum.map(defs, &column_def(&1, :name)), warnings: warnings}

        if Flags.has_status_flag?(flags, :server_status_cursor_exists) do
          fetch(client, id, defs, limits, base, [], 0, 0, @first_batch)
        else
          # The server answered without a cursor (some SHOW statements do). The
          # result is already here, so bound it after the fact.
          {:ok, bound(base, rows, limits)}
        end

      other ->
        to_result(other)
    end
  end

  defp fetch(client, id, defs, limits, base, acc, count, bytes, batch) do
    want = min(batch, limits.max_rows + 1 - count)

    case Client.com_stmt_fetch(client, id, defs, want) do
      {:ok, resultset(rows: rows, status_flags: flags)} ->
        acc = acc ++ rows
        count = count + length(rows)
        bytes = bytes + :erlang.external_size(rows)

        cond do
          count > limits.max_rows or bytes > limits.max_result_bytes ->
            {:ok, bound(base, acc, limits)}

          Flags.has_status_flag?(flags, :server_status_last_row_sent) or rows == [] ->
            {:ok, %{base | rows: acc, num_rows: count}}

          true ->
            average = max(div(bytes, max(count, 1)), 1)
            next = (div(limits.max_result_bytes - bytes, average) + 1) |> max(1) |> min(@max_batch)
            fetch(client, id, defs, limits, base, acc, count, bytes, next)
        end

      {:ok, err_packet(code: code, message: message)} ->
        {:error, {:engine, code, message}}

      {:error, reason} ->
        {:error, {:network, reason}}
    end
  end

  defp bound(base, rows, limits) do
    {kept, _bytes, truncated} =
      Enum.reduce_while(rows, {[], 0, false}, fn row, {kept, bytes, _} ->
        bytes = bytes + :erlang.external_size(row)

        if length(kept) >= limits.max_rows or bytes > limits.max_result_bytes,
          do: {:halt, {kept, bytes, true}},
          else: {:cont, {[row | kept], bytes, false}}
      end)

    kept = Enum.reverse(kept)
    %{base | rows: kept, num_rows: length(kept), truncated: truncated}
  end

  defp to_result({:ok, ok_packet(affected_rows: affected, last_insert_id: id, num_warnings: warnings)}) do
    {:ok,
     %Result{affected_rows: affected, last_insert_id: if(id == 0, do: nil, else: id), warnings: warnings}}
  end

  defp to_result({:ok, resultset(column_defs: defs, rows: rows, num_rows: n, num_warnings: warnings)}) do
    {:ok,
     %Result{columns: Enum.map(defs, &column_def(&1, :name)), rows: rows, num_rows: n, warnings: warnings}}
  end

  defp to_result({:ok, err_packet(code: code, message: message)}), do: {:error, {:engine, code, message}}
  defp to_result({:error, reason}), do: {:error, {:network, reason}}
end
