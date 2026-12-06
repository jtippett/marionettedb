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
  alias MyXQL.Protocol.{Flags, Values}
  alias VirtualDB.Result

  @type error ::
          {:engine, code :: integer(), message :: String.t()}
          | {:network, term()}
          | {:bad_param, index :: non_neg_integer()}
          | :undecodable
  @type t :: %Client{}

  @first_batch 16
  @max_batch 500
  # A stream hands rows on whenever it holds about this much.
  @stream_chunk_bytes 1_048_576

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
        handshake_timeout: host.connect_timeout,
        # Commands are small and often sent back to back (closing one statement, then
        # preparing the next). Without this each such pair waits about 40 ms for the
        # server's delayed acknowledgement.
        socket_options: [nodelay: true]
      ] ++
        case VirtualDB.Host.ssl_options(host) do
          false -> []
          ssl -> [ssl: ssl]
        end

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
    case bad_param(params) do
      nil -> do_run(client, sql, params, limits)
      index -> {:error, {:bad_param, index}}
    end
  end

  # The driver raises on a parameter it cannot encode. Finding that out before
  # anything is sent keeps "bad input" apart from "failed part-way".
  defp bad_param(params) do
    Enum.find_index(params, fn param ->
      try do
        _ = MyXQL.Protocol.encode_params([param])
        false
      rescue
        _ -> true
      end
    end)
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
              try do
                run_rows(client, id, params, limits)
              rescue
                # MyXQL raises on values it has no Elixir form for: geometry without a codec, TIME
                # beyond a day. Only row-returning statements decode values, and those change
                # nothing. The connection's protocol state is unknown afterwards: only close it.
                _ -> {:error, :undecodable}
              end

            true ->
              client |> Client.com_stmt_execute(id, params, :cursor_type_no_cursor) |> to_result()
          end
        after
          _ = close_statement(client, id)
        end

      {:ok, err_packet(code: code, message: message)} ->
        {:error, {:engine, code, message}}

      {:error, reason} ->
        {:error, {:network, reason}}
    end
  end

  defp close_statement(client, id) do
    Client.com_stmt_close(client, id)
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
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
                do: stream_fetch(client, id, defs, acc, fun),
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

  defp stream_fetch(client, id, defs, acc, fun) do
    # Rows are handed to `fun` while the batch is still arriving, so the batch
    # size does not decide how much is held.
    step = fn payload, {rows, bytes, acc} ->
      rows = [Values.decode_binary_row(payload, defs) | rows]
      bytes = bytes + byte_size(payload)

      cond do
        match?({:halted, _}, acc) -> {[], 0, acc}
        bytes < @stream_chunk_bytes -> {rows, bytes, acc}
        true -> {[], 0, hand_on(rows, acc, fun)}
      end
    end

    case fetch_batch(client, id, @max_batch, {[], 0, acc}, step) do
      {:ok, {rows, _bytes, acc}, last?} ->
        case hand_on(rows, acc, fun) do
          {:halted, reason} -> {:error, {:halted, reason}}
          acc when last? -> {:ok, acc}
          acc -> stream_fetch(client, id, defs, acc, fun)
        end

      {:error, _} = error ->
        error
    end
  end

  defp hand_on(_rows, {:halted, _} = halted, _fun), do: halted
  defp hand_on([], acc, _fun), do: acc

  defp hand_on(rows, acc, fun) do
    case fun.(Enum.reverse(rows), acc) do
      {:cont, acc} -> acc
      {:halt, reason} -> {:halted, reason}
    end
  end

  defp stream_batch([], acc, _fun), do: {:ok, acc}

  defp stream_batch(rows, acc, fun) do
    case fun.(rows, acc) do
      {:cont, acc} -> {:ok, acc}
      {:halt, reason} -> {:error, {:halted, reason}}
    end
  end

  # Reads one COM_STMT_FETCH response a packet at a time, passing each row's
  # payload to `step`. MyXQL's own fetch decodes the whole batch before
  # returning it, which lets a few huge rows take memory without limit.
  defp fetch_batch(client, id, want, state, step) do
    decode = fn
      <<0xFF, _::binary>> = payload, _next, _state ->
        {:halt, {:engine, MyXQL.Protocol.decode_generic_response(payload)}}

      <<0xFE, _warnings::16-little, flags::16-little>>, _next, {received, state} ->
        {:halt, {:done, state, received, flags}}

      payload, _next, {received, state} ->
        {:cont, {received + 1, step.(payload, state)}}
    end

    with :ok <- Client.send_com(client, {:com_stmt_fetch, id, want}),
         {:ok, {:done, state, received, flags}} <- Client.recv_packets(client, decode, {0, state}, :single) do
      # The last element says whether the cursor is exhausted.
      {:ok, state, received == 0 or Flags.has_status_flag?(flags, :server_status_last_row_sent)}
    else
      {:ok, {:engine, err_packet(code: code, message: message)}} -> {:error, {:engine, code, message}}
      {:error, reason} -> {:error, {:network, reason}}
    end
  end

  defp run_rows(client, id, params, limits) do
    case Client.com_stmt_execute(client, id, params, :cursor_type_read_only) do
      {:ok, resultset(column_defs: defs, rows: rows, status_flags: flags, num_warnings: warnings)} ->
        base = %Result{columns: Enum.map(defs, &column_def(&1, :name)), warnings: warnings}

        if Flags.has_status_flag?(flags, :server_status_cursor_exists) do
          fetch(client, id, defs, limits, base, {[], 0, 0, false}, @first_batch)
        else
          # The server answered without a cursor (some SHOW statements do). The
          # result is already here, so bound it after the fact.
          {:ok, bound(base, rows, limits)}
        end

      other ->
        to_result(other)
    end
  end

  # Rows are counted as they arrive. Once the byte limit is passed the rest of
  # the batch is read and dropped undecoded, so what is held never exceeds the
  # limit by more than one row. `rows` is newest first.
  defp fetch(client, id, defs, limits, base, state, batch) do
    {_, count, _, _} = state
    want = min(batch, limits.max_rows + 1 - count)

    step = fn
      _payload, {_, _, _, true} = over ->
        over

      payload, {rows, count, bytes, false} ->
        bytes = bytes + byte_size(payload)

        if bytes > limits.max_result_bytes,
          do: {rows, count, bytes, true},
          else: {[Values.decode_binary_row(payload, defs) | rows], count + 1, bytes, false}
    end

    case fetch_batch(client, id, want, state, step) do
      {:ok, {rows, count, bytes, over?} = state, last?} ->
        cond do
          over? ->
            {:ok, %{base | rows: Enum.reverse(rows), num_rows: count, truncated: true}}

          count > limits.max_rows ->
            {:ok, %{base | rows: rows |> tl() |> Enum.reverse(), num_rows: count - 1, truncated: true}}

          last? ->
            {:ok, %{base | rows: Enum.reverse(rows), num_rows: count}}

          true ->
            # Aim the next batch at what is left of the byte limit, so little is read only to be dropped.
            average = max(div(bytes, max(count, 1)), 1)
            next = (div(limits.max_result_bytes - bytes, average) + 1) |> max(1) |> min(@max_batch)
            fetch(client, id, defs, limits, base, state, next)
        end

      {:error, _} = error ->
        error
    end
  end

  defp bound(base, rows, limits) do
    {kept, count, _bytes, truncated} =
      Enum.reduce_while(rows, {[], 0, 0, false}, fn row, {kept, count, bytes, _} ->
        bytes = bytes + :erlang.external_size(row)

        if count >= limits.max_rows or bytes > limits.max_result_bytes,
          do: {:halt, {kept, count, bytes, true}},
          else: {:cont, {[row | kept], count + 1, bytes, false}}
      end)

    %{base | rows: Enum.reverse(kept), num_rows: count, truncated: truncated}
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
