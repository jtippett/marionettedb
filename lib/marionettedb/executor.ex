defmodule MarionetteDB.Executor do
  @moduledoc false
  # Runs tenant statements with a deadline, cancellation and honest outcomes.
  #
  # The work happens in a supervised task that owns the connection. The caller
  # waits for it. On deadline the caller asks the storage host to stop the
  # statement, gives the task a moment to report what the server said, and only
  # then kills the session and the task. The canceller's own connection can hang
  # as well, so every request to it gets the same moment and no more: killing
  # the task closes its socket, and the server ends a session whose client has
  # gone. What is reported depends on what is actually known:
  #
  #   * the server confirmed the statement was interrupted  -> :timeout
  #   * a read lost its connection                          -> :timeout / :unavailable
  #   * a write, DDL or COMMIT lost its response            -> :outcome_unknown
  #
  # Nothing is ever replayed. A call under a retry key that finds its key
  # already used is answered from the stored result instead (:replay).

  alias MarionetteDB.{Admission, Error, Instance}

  @type kind :: :read | :write | :ddl
  @type outcome ::
          {:ok, [MarionetteDB.Result.t()]}
          | {:replay, binary(), binary() | nil}
          | {:error, Error.t()}
          | {:login_refused, integer()}

  @busy_codes [1040, 1203, 1226]
  @login_codes [1044, 1045, 1049, 4151]
  @killed_codes [1927]

  @spec run(
          Instance.t(),
          MarionetteDB.Registry.Record.t(),
          :single | :batch | :transaction | {:keyed | :keyed_ddl | :keyed_lookup, map()},
          [{String.t(), [term()]}],
          kind(),
          map()
        ) :: outcome()
  def run(%Instance{} = instance, record, mode, statements, kind, limits) do
    busy_until = System.monotonic_time(:millisecond) + instance.policy.busy_wait_ms
    attempt(instance, record, mode, statements, kind, limits, busy_until)
  end

  defp attempt(instance, record, mode, statements, kind, limits, busy_until) do
    case Instance.secret(instance, record, Map.get(limits, :access, :write)) do
      {:ok, secret} ->
        attempt(instance, record, secret, mode, statements, kind, limits, busy_until)

      {:error, :unknown_key} ->
        {:error,
         Error.new(
           :unavailable,
           "this server has not been given the master key that protects this database"
         )}
    end
  end

  defp attempt(instance, record, secret, mode, statements, kind, limits, busy_until) do
    name = record.physical_name

    result =
      with_deadline(instance, kind, limits, fn on_connected ->
        case Admission.acquire(instance.admission) do
          :ok ->
            try do
              instance.adapter.execute(
                instance.host,
                name,
                Map.get(limits, :access, :write),
                secret,
                mode,
                statements,
                limits,
                on_connected
              )
            after
              Admission.release(instance.admission)
            end

          :full ->
            :full
        end
      end)

    case result do
      :busy_retry ->
        retry(instance, record, mode, statements, kind, limits, busy_until)

      :full ->
        retry(instance, record, mode, statements, kind, limits, busy_until)

      {:error, %{phase: :connect, error: {:engine, code, _}}} when code in @busy_codes ->
        retry(instance, record, mode, statements, kind, limits, busy_until)

      # A migration is holding writers off. Nothing has been sent.
      {:error, %{phase: :connect, error: :held}} ->
        retry(instance, record, mode, statements, kind, limits, busy_until)

      {:error, %{phase: :connect, error: {:engine, code, _}}} when code in @login_codes ->
        {:login_refused, code}

      {:error, %{} = failure} ->
        {:error, classify(failure, mode, kind, name)}

      {:ok, results} ->
        {:ok, results}

      {:replay, _hash, _stored} = replay ->
        replay

      {:deadline, error} ->
        {:error, error}

      :crashed when kind == :read ->
        {:error, Error.new(:internal_error, "the request failed unexpectedly")}

      :crashed ->
        # Nothing says how far a write got before the failure.
        {:error,
         Error.new(
           :outcome_unknown,
           "the request failed unexpectedly; the change may or may not have been applied, check before retrying"
         )}
    end
  end

  @doc """
  Runs trusted work on a service-account connection under the same deadline and
  cancellation as tenant statements. `fun` receives the callback that reports
  the server connection id. Used for admin reads and export.
  """
  @spec run_service(Instance.t(), map(), ((non_neg_integer() -> any()) -> term())) ::
          {:ok, term()} | {:error, Error.t()}
  def run_service(%Instance{} = instance, limits, fun) do
    case with_deadline(instance, :read, limits, fun) do
      {:ok, value} ->
        {:ok, value}

      {:error, %{error: {:destination, _}}} ->
        {:error, Error.new(:unavailable, "the export destination failed")}

      {:error, %{error: {:unexportable, table, type}}} ->
        {:error,
         Error.new(
           :unsupported_sql,
           "#{table} is a #{String.downcase(type)}, which an export cannot reproduce; nothing was exported"
         )}

      # The tenant changed or dropped a table after the export took its snapshot.
      {:error, %{error: {:engine, code, _}}} when code in [1054, 1146, 1412] ->
        {:error, Error.new(:conflict, "the schema changed while the export ran; run it again")}

      {:error, %{error: {:schema_changed, _table}}} ->
        {:error, Error.new(:conflict, "the schema changed while the export ran; run it again")}

      {:error, %{error: {:unrenderable, table, _}}} ->
        {:error, Error.new(:internal_error, "table #{table} holds a value the exporter cannot write exactly")}

      {:error, %{} = failure} ->
        {:error, classify(failure, :batch, :read, nil)}

      {:deadline, error} ->
        {:error, error}

      _ ->
        {:error, Error.new(:internal_error, "the request failed unexpectedly")}
    end
  end

  @doc """
  Runs trusted work that changes a database, under the same deadline and
  cancellation. Returns what `fun` returned, `{:deadline, error}` or `:crashed`;
  after either of the last two the caller must find out what happened.
  """
  @spec run_change(Instance.t(), map(), ((non_neg_integer() -> any()) -> term())) :: term()
  def run_change(%Instance{} = instance, limits, fun), do: with_deadline(instance, :write, limits, fun)

  # Runs `fun` in a supervised task that owns the connection, and enforces the deadline.
  defp with_deadline(instance, kind, limits, fun) do
    caller = self()
    tag = make_ref()

    task =
      Task.Supervisor.async_nolink(instance.tasks, fn ->
        watcher = watch(instance, caller, self(), limits.cancel_grace_ms)

        fun.(fn connection_id ->
          send(watcher, {:connected, connection_id})
          send(caller, {tag, connection_id})
        end)
      end)

    result =
      case Task.yield(task, limits.timeout_ms) do
        {:ok, result} -> result
        {:exit, _reason} -> :crashed
        nil -> on_deadline(instance, task, tag, kind, limits)
      end

    flush(tag)
    result
  end

  # The caller enforces the deadline. If the caller itself is killed, nobody
  # would: this process ends the worker and its server session instead of
  # leaving the statement to run to the account's own time limit.
  defp watch(instance, caller, worker, grace_ms) do
    spawn(fn ->
      caller_ref = Process.monitor(caller)
      worker_ref = Process.monitor(worker)
      watching(instance, worker, caller_ref, worker_ref, grace_ms, nil)
    end)
  end

  defp watching(instance, worker, caller_ref, worker_ref, grace_ms, connection_id) do
    receive do
      {:connected, id} ->
        watching(instance, worker, caller_ref, worker_ref, grace_ms, id)

      {:DOWN, ^worker_ref, _, _, _} ->
        :ok

      {:DOWN, ^caller_ref, _, _, _} ->
        Process.exit(worker, :kill)
        if connection_id, do: cancel(instance, connection_id, :connection, grace_ms)
        :telemetry.execute([:marionettedb, :execute, :orphaned], %{count: 1}, %{instance: instance.name})
    end
  end

  defp retry(instance, record, mode, statements, kind, limits, busy_until) do
    if System.monotonic_time(:millisecond) < busy_until do
      Process.sleep(15 + :rand.uniform(35))
      attempt(instance, record, mode, statements, kind, limits, busy_until)
    else
      {:error, Error.new(:busy, "the database is busy with another request; try again shortly")}
    end
  end

  # ---- deadline ----------------------------------------------------------

  defp on_deadline(instance, task, tag, kind, limits) do
    connection_id =
      receive do
        {^tag, id} -> id
      after
        0 -> nil
      end

    cond do
      connection_id == nil ->
        # Login had not completed, so no statement was sent. Killing the task closes its socket.
        case Task.shutdown(task, :brutal_kill) do
          {:ok, result} ->
            result

          _ ->
            # Login may have completed between the check above and the kill. If it
            # did, a statement may have been sent: end the session and say so.
            receive do
              {^tag, id} ->
                cancel(instance, id, :connection, limits.cancel_grace_ms)
                {:deadline, unknown_or_timeout(kind)}
            after
              0 -> {:deadline, timeout_error()}
            end
        end

      true ->
        cancel(instance, connection_id, :query, limits.cancel_grace_ms)

        case Task.yield(task, limits.cancel_grace_ms) do
          {:ok, result} ->
            # The server answered: either it finished after all, or it reports the interruption.
            result

          {:exit, _} ->
            {:deadline, unknown_or_timeout(kind)}

          nil ->
            cancel(instance, connection_id, :connection, limits.cancel_grace_ms)

            case Task.shutdown(task, :brutal_kill) do
              {:ok, result} -> result
              _ -> {:deadline, unknown_or_timeout(kind)}
            end
        end
    end
  end

  # Asks the host to stop a statement or end a session, waiting at most `ms`
  # for the canceller, whose connection may be as stuck as the one it cancels.
  # The canceller also ends itself after `ms`, closing its socket, in case the
  # caller is killed before it can.
  defp cancel(instance, connection_id, what, ms) do
    task =
      Task.Supervisor.async_nolink(instance.tasks, fn ->
        {:ok, _} = :timer.kill_after(ms)
        instance.adapter.cancel(instance.host, connection_id, what)
      end)

    _ = Task.yield(task, ms) || Task.shutdown(task, :brutal_kill)
    :ok
  end

  defp timeout_error, do: Error.new(:timeout, "the statement exceeded its time limit and was stopped")

  defp unknown_or_timeout(:read), do: timeout_error()

  defp unknown_or_timeout(_),
    do:
      Error.new(
        :outcome_unknown,
        "the time limit was exceeded and the server did not confirm whether the change was applied; check before retrying"
      )

  # ---- classification ----------------------------------------------------

  defp classify(%{phase: :connect, error: {:network, _}}, _mode, _kind, _name),
    do: Error.new(:unavailable, "the storage host could not be reached")

  defp classify(%{phase: :connect, error: {:engine, code, _}}, _mode, _kind, _name),
    do: Error.new(:unavailable, "the storage host refused the connection", code)

  defp classify(%{error: :undecodable}, mode, _kind, _name) do
    Error.new(
      :invalid_sql,
      if(mode == :transaction, do: "the transaction was rolled back: ", else: "") <>
        "the result holds a value that cannot be returned as it is (a geometry, or a TIME outside one day); " <>
        "convert it in the query, for example ST_AsText(col) or CAST(col AS CHAR)"
    )
  end

  defp classify(%{error: {:retry_result_too_large, max}}, _mode, _kind, _name) do
    Error.new(
      :quota_exceeded,
      "the result is larger than the #{max} bytes a retry key can keep, so the transaction was rolled back; " <>
        "run it without a retry key, or return fewer rows"
    )
  end

  defp classify(%{phase: :replay}, _mode, _kind, _name) do
    Error.new(
      :unavailable,
      "this retry key was already used, but its stored result could not be read; retry with the same key"
    )
  end

  defp classify(%{phase: :retry_key, error: error}, _mode, _kind, _name) when elem(error, 0) == :network do
    Error.new(:unavailable, "the connection was lost before the change was made; it was not applied")
  end

  defp classify(failure, {keyed, _request}, kind, name) when keyed in [:keyed, :keyed_ddl, :keyed_lookup],
    do: classify(failure, if(keyed == :keyed, do: :transaction, else: :single), kind, name)

  defp classify(%{error: {:bad_param, index}}, mode, _kind, _name) do
    Error.new(
      :invalid_sql,
      if(mode == :transaction, do: "the transaction was rolled back: ", else: "") <>
        "parameter #{index + 1} cannot be sent: integers must fit in 64 bits and date-times must be in UTC"
    )
  end

  # The session was killed or the connection dropped while a statement was in flight.
  defp classify(%{phase: phase, error: error}, mode, kind, _name)
       when elem(error, 0) == :network or (elem(error, 0) == :engine and elem(error, 1) in @killed_codes) do
    cond do
      phase == :commit ->
        Error.new(
          :outcome_unknown,
          "the connection was lost during COMMIT; the transaction may or may not have been applied"
        )

      mode == :transaction ->
        Error.new(:unavailable, "the connection was lost before COMMIT; the transaction was not applied")

      kind == :read ->
        Error.new(:unavailable, "the connection was lost while reading")

      true ->
        Error.new(
          :outcome_unknown,
          "the connection was lost before the server confirmed the change; it may or may not have been applied"
        )
    end
  end

  defp classify(%{phase: :commit, error: {:engine, code, message}}, _mode, _kind, name)
       when code in [1317, 1969] do
    Error.new(:outcome_unknown, "COMMIT was interrupted: " <> sanitize(message, name), code)
  end

  # The server-wide allowance of temporary space is used up, mostly by other
  # tenants. It is not this database's quota, and it clears by itself.
  defp classify(%{error: {:engine, 202, _}}, mode, _kind, _name) do
    Error.new(
      :busy,
      if(mode == :transaction, do: "the transaction was rolled back: ", else: "") <>
        "the server is short of working space for large queries at the moment; try again shortly",
      202
    )
  end

  defp classify(%{phase: phase, error: {:engine, code, message}}, mode, _kind, name) do
    prefix =
      case {mode, phase} do
        {:transaction, {:statement, i}} -> "statement #{i + 1} failed and the transaction was rolled back: "
        {:transaction, :commit} -> "COMMIT failed and the transaction was rolled back: "
        _ -> ""
      end

    Error.new(category(code, message), prefix <> sanitize(message, name), code)
  end

  @doc false
  def category(code, message)
  def category(code, _) when code in [1044, 1045, 1142, 1143, 1227, 1370], do: :forbidden
  def category(code, _) when code in [1317, 1969, 3024], do: :timeout
  # 1412: the tables a transaction was reading were replaced by a migration.
  def category(code, _) when code in [1205, 1213, 1412], do: :conflict
  def category(code, _) when code in [201, 1114, 1153], do: :quota_exceeded
  def category(code, _) when code in @busy_codes, do: :busy

  def category(1290, message),
    do: if(message =~ "max-session-mem-used", do: :quota_exceeded, else: :invalid_sql)

  def category(_, _), do: :invalid_sql

  @doc false
  # Engine messages name the physical database and account. Agents see neither.
  def sanitize(message, nil), do: message

  def sanitize(message, name) do
    quoted = Regex.escape(name)

    message
    |> String.replace(~r/'#{quoted}(?:_ro)?'@'[^']*'/, "the current account")
    |> String.replace(~r/`#{quoted}`\./, "")
    |> String.replace(name, "this database")
  end

  defp flush(tag) do
    receive do
      {^tag, _} -> flush(tag)
    after
      0 -> :ok
    end
  end
end
