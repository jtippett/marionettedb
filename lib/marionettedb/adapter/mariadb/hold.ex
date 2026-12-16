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

  alias MarionetteDB.Adapter.MariaDB.Conn

  @slots 64

  @doc "A short fixed name for a database, used in its lock names and its copies' names."
  def id(name), do: :crypto.hash(:sha256, name) |> binary_part(0, 8) |> Base.encode16(case: :lower)

  defp slot(id, n), do: "marionettedb:#{id}:#{n}"
  defp migration(id), do: "marionettedb:#{id}:migration"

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

  @doc "Takes every slot, waiting for the writers that hold them until `deadline` (monotonic ms)."
  @spec close(Conn.t(), String.t(), integer()) :: :ok | {:error, :held | Conn.error()}
  def close(conn, id, deadline) do
    # First every free slot at once. No new writer gets in after that, so what is
    # left to wait for is only the requests already running.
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
