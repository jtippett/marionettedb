defmodule MarionetteDB.Policy do
  @moduledoc """
  Limits applied to every database of an instance. Callers may tighten them per
  call, never loosen.

  `max_database_bytes`, `max_tables` and `max_write_connections` are defaults: a
  database may carry its own values, given when it is created or later with
  `MarionetteDB.Admin.set_limits/3`. A database with its own size limit has a
  file-space limit of three times that, whatever `max_allocated_bytes` says.

    * `max_write_connections` - concurrent connections of a database's read-write account (1).
    * `max_read_connections` - concurrent connections of its read-only account (4).
      A changed connection limit reaches existing databases' accounts at the next reconciler run.
    * `auto_purge` - whether the background worker drops databases whose retention has run
      out (true). Set it to false when the application keeps its own deletion clock and calls
      `MarionetteDB.Admin.purge/2` itself.
    * `retry_key_retention_ms` - how long a retry key is kept at least (24 hours). See
      `MarionetteDB.transaction/4`.
    * `max_retry_result_bytes` - the largest result a retry key stores (64 KiB).
    * `migration_timeout_ms` - the migration's work budget (60 seconds). Server rollback
      can hold writers longer. Checking the outcome can also delay the response.
    * `max_migration_bytes` - the size of all migration files together (1 MiB).
    * `migration_keep_ms` - how long the tables a migration replaced are kept, so that
      `MarionetteDB.Admin.undo_migration/2` can put them back (7 days). Zero keeps none.

  At most 64 requests can use a database's read-write account at once, whatever
  `max_write_connections` says.
  """

  defstruct query_timeout_ms: 10_000,
            transaction_timeout_ms: 20_000,
            max_transaction_statements: 20,
            busy_wait_ms: 2_000,
            cancel_grace_ms: 2_000,
            max_sql_bytes: 65_536,
            max_params: 1_000,
            max_param_bytes: 1_048_576,
            max_rows: 1_000,
            max_result_bytes: 2_097_152,
            max_databases_per_tenant: 1_000,
            max_concurrent_executions: 200,
            # Lifecycle and administration.
            deletion_retention_ms: 7 * 24 * 3_600_000,
            admin_query_timeout_ms: 30_000,
            admin_max_rows: 10_000,
            admin_max_result_bytes: 16 * 1_048_576,
            export_timeout_ms: 300_000,
            # Soft quotas, checked by background measurement.
            max_database_bytes: 100 * 1_048_576,
            # Limit on file space held, including space freed by DELETE but not yet
            # returned. nil means three times max_database_bytes.
            max_allocated_bytes: nil,
            max_tables: 100,
            quota_action: :restrict,
            stats_batch: 100,
            # Connections each database's accounts may hold at once.
            max_write_connections: 1,
            max_read_connections: 4,
            auto_purge: true,
            retry_key_retention_ms: 24 * 3_600_000,
            max_retry_result_bytes: 65_536,
            migration_timeout_ms: 60_000,
            max_migration_bytes: 1_048_576,
            migration_keep_ms: 7 * 24 * 3_600_000

  @type t :: %__MODULE__{}

  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    policy = struct!(__MODULE__, opts)

    for key <- [:max_write_connections, :max_read_connections],
        not (is_integer(Map.fetch!(policy, key)) and Map.fetch!(policy, key) > 0),
        do: raise(ArgumentError, "#{inspect(key)} must be a positive integer")

    (is_integer(policy.migration_keep_ms) and policy.migration_keep_ms >= 0) or
      raise ArgumentError, ":migration_keep_ms must be a non-negative integer"

    policy
  end

  @database_limits [:max_database_bytes, :max_tables, :max_write_connections]

  @doc false
  # Checks per-database limits given by the application: each a positive
  # integer, or nil for the instance default.
  @spec database_limits!(keyword() | map()) :: map()
  def database_limits!(limits) do
    limits = Map.new(limits)

    for {key, value} <- limits do
      key in @database_limits or
        raise ArgumentError,
              "unknown database limit #{inspect(key)}; expected one of #{inspect(@database_limits)}"

      value == nil or (is_integer(value) and value > 0) or
        raise ArgumentError, "#{inspect(key)} must be a positive integer or nil"
    end

    limits
  end

  @doc false
  # The policy as it applies to one database: its own limits in place of the
  # instance's. A database with its own size limit has a file-space limit of
  # three times that.
  @spec for_database(t(), map()) :: t()
  def for_database(%__MODULE__{} = policy, record) do
    policy =
      Enum.reduce([:max_tables, :max_write_connections], policy, fn key, acc ->
        case Map.get(record, key) do
          nil -> acc
          value -> Map.put(acc, key, value)
        end
      end)

    case Map.get(record, :max_database_bytes) do
      nil -> policy
      bytes -> %{policy | max_database_bytes: bytes, max_allocated_bytes: nil}
    end
  end
end
