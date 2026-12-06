defmodule VirtualDB.Policy do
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
            max_concurrent_executions: 200

  @type t :: %__MODULE__{}

  @spec new(keyword()) :: t()
  def new(opts \\ []), do: struct!(__MODULE__, opts)
end
