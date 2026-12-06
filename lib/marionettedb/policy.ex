defmodule MarionetteDB.Policy do
  @moduledoc "Limits applied to every database of an instance. Callers may tighten them per call, never loosen."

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
            stats_batch: 100

  @type t :: %__MODULE__{}

  @spec new(keyword()) :: t()
  def new(opts \\ []), do: struct!(__MODULE__, opts)
end
