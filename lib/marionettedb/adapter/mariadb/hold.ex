defmodule MarionetteDB.Adapter.MariaDB.Hold do
  @moduledoc false
  # The write hold: how a migration keeps every writer of one database out, on
  # every gateway node, for as long as its own session lives and no longer.
  #
  # It is built from the server's user locks (GET_LOCK), which belong to a
  # session, survive DDL and COMMIT in it, and are released by the server when
  # the session ends for whatever reason. Each database has a fixed set of
  # slots. A session of the read-write account takes one before its first
  # statement and keeps it until it disconnects. A migration takes them all:
  # once it has, no such session is open, so every write is either committed or
  # gone, and none can begin.
  #
  # LOCK TABLES would not do. While it is held the server refuses CREATE TABLE
  # (1100) and RENAME TABLE (1192), and giving it up before the RENAME leaves a
  # moment in which a waiting write gets in and is lost.
  #
  # The lock binds sessions that ask for it, which is every session this
  # library opens on a read-write account. Tenant SQL cannot name these
  # functions (see MarionetteDB.Filter).
  #
  # The migration lock is held by a migration, and also by the session settling
  # one, clearing up after one, or suspending or deleting the database. Only the
  # migration's own session can make a swap, so only it may be ended by another;
  # it alone also holds the runner lock, which says so.
  #
  # The caller's lock is a third name, held by a session of its own for as long
  # as a caller wants no one else to migrate the database (see MarionetteDB.Lock).
  # It cannot be the migration lock: that one belongs to the session that makes
  # the swap, which is opened anew for each migration and waited for by others.

  alias MarionetteDB.Adapter.MariaDB.Conn

  @slots 64

  @doc "A short fixed name for a database, used in its lock names and its copies' names."
  def id(name), do: :crypto.hash(:sha256, name) |> binary_part(0, 8) |> Base.encode16(case: :lower)

  defp slot(id, n), do: "marionettedb:#{id}:#{n}"
  defp migration(id), do: "marionettedb:#{id}:migration"
  defp runner(id), do: "marionettedb:#{id}:runner"
  defp caller(id), do: "marionettedb:#{id}:lock"

  @doc """
  Takes the caller's lock for this session, without waiting. It is refused
  (`:held`) while another session holds it, and also while a migration is
  running: one whose caller lost this lock may still be about to swap, and
  nobody may take the lock before it has ended.
  """
  @spec lock(Conn.t(), String.t()) :: :ok | {:error, :held | Conn.error()}
  def lock(conn, id) do
    with :ok <- get(conn, caller(id), 0),
         {:ok, %{rows: [[nil]]}} <- Conn.command(conn, "SELECT IS_USED_LOCK('#{runner(id)}')") do
      :ok
    else
      {:ok, _} ->
        _ = unlock(conn, id)
        {:error, :held}

      error ->
        error
    end
  end

  @doc "Gives the caller's lock up."
  def unlock(conn, id), do: Conn.command(conn, "SELECT RELEASE_LOCK('#{caller(id)}')")

  @doc "Whether the session with this connection id holds the caller's lock now."
  @spec locked_by?(Conn.t(), String.t(), non_neg_integer()) :: {:ok, boolean()} | {:error, Conn.error()}
  def locked_by?(conn, id, connection_id) do
    with {:ok, %{rows: [[holder]]}} <- Conn.command(conn, "SELECT IS_USED_LOCK('#{caller(id)}')"),
         do: {:ok, holder == connection_id}
  end

  @doc "Takes one slot for a session of the read-write account, without waiting."
  @spec enter(Conn.t(), String.t()) :: :ok | {:error, :held | Conn.error()}
  def enter(conn, name) do
    id = id(name)
    # Starting from a different slot each time makes the first try nearly always succeed.
    first = rem(Conn.connection_id(conn), @slots)

    cases =
      for n <- 0..(@slots - 1), do: "WHEN GET_LOCK('#{slot(id, rem(first + n, @slots))}', 0) = 1 THEN 1 "

    case Conn.command(conn, ["SELECT CASE ", cases, "ELSE 0 END"]) do
      {:ok, %{rows: [[1]]}} -> :ok
      {:ok, _} -> {:error, :held}
      {:error, _} = error -> error
    end
  end

  @doc "Makes this session the only one migrating the database. Waits up to `ms`."
  @spec begin(Conn.t(), String.t(), non_neg_integer()) :: :ok | {:error, :held | Conn.error()}
  def begin(conn, id, ms), do: get(conn, migration(id), ms)

  @doc "As `begin/3`, for the session that runs a migration and so may be ended by `take_over/3`."
  @spec run(Conn.t(), String.t(), non_neg_integer()) :: :ok | {:error, :held | Conn.error()}
  def run(conn, id, ms) do
    # Its last holder held the migration lock too, and has gone or is going.
    with :ok <- begin(conn, id, ms), do: get(conn, runner(id), ms)
  end

  @doc """
  Makes this session the only one migrating the database, ending the session of
  a migration under way. The lock is free only once that session has ended, so
  whatever it was doing has then been done or undone. Any other holder (one
  settling or clearing up, another suspension or deletion) is waited for. Gives
  up at `deadline` (monotonic ms).
  """
  @spec take_over(Conn.t(), String.t(), integer()) :: :ok | {:error, :held | Conn.error()}
  def take_over(conn, id, deadline) do
    lock = migration(id)

    with {:error, :held} <- get(conn, lock, 0),
         {:ok, %{rows: [[holder]]}} <- Conn.command(conn, "SELECT IS_USED_LOCK('#{runner(id)}')") do
      # It may have ended by itself meanwhile (1094). A migration that started
      # since is killed on the next round.
      if holder, do: Conn.command(conn, "KILL CONNECTION #{holder}")
      left = deadline - System.monotonic_time(:millisecond)

      case get(conn, lock, min(max(left, 0), 1_000)) do
        {:error, :held} when left > 1_000 -> take_over(conn, id, deadline)
        other -> other
      end
    end
  end

  @doc "Takes every slot, waiting for the writers that hold them until `deadline` (monotonic ms)."
  @spec close(Conn.t(), String.t(), integer()) :: :ok | {:error, :held | Conn.error()}
  def close(conn, id, deadline) do
    # Take the free slots first. Until we hold the last slot, a new writer
    # can still claim one that another writer has just released.
    sql = ["SELECT ", Enum.map_intersperse(0..(@slots - 1), ", ", &"GET_LOCK('#{slot(id, &1)}', 0)")]

    with {:ok, %{rows: [taken]}} <- Conn.command(conn, sql) do
      for({1, n} <- Enum.zip(taken, 0..(@slots - 1)), do: n)
      |> then(&(Enum.to_list(0..(@slots - 1)) -- &1))
      |> Enum.reduce_while(:ok, fn n, :ok ->
        case get(conn, slot(id, n), max(deadline - System.monotonic_time(:millisecond), 0)) do
          :ok -> {:cont, :ok}
          error -> {:halt, error}
        end
      end)
    end
  end

  @doc "Lets writers in again, keeping the migration lock."
  def open(conn, id) do
    Conn.command(conn, [
      "SELECT ",
      Enum.map_intersperse(0..(@slots - 1), ", ", &"RELEASE_LOCK('#{slot(id, &1)}')")
    ])
  end

  defp get(conn, lock, ms) do
    case Conn.command(conn, "SELECT GET_LOCK('#{lock}', #{:erlang.float_to_binary(ms / 1000, decimals: 3)})") do
      {:ok, %{rows: [[1]]}} -> :ok
      {:ok, _} -> {:error, :held}
      {:error, _} = error -> error
    end
  end
end
