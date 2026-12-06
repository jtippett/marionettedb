defmodule MarionetteDB.Result do
  @moduledoc """
  The outcome of one statement.

  `rows` is `nil` for statements that return no rows. `truncated` is true when
  the row or byte limit cut the result short; the rows present are complete rows.
  """

  @type t :: %__MODULE__{
          columns: [String.t()] | nil,
          rows: [[term()]] | nil,
          num_rows: non_neg_integer(),
          affected_rows: non_neg_integer() | nil,
          last_insert_id: non_neg_integer() | nil,
          warnings: non_neg_integer(),
          truncated: boolean()
        }

  defstruct columns: nil,
            rows: nil,
            num_rows: 0,
            affected_rows: nil,
            last_insert_id: nil,
            warnings: 0,
            truncated: false
end
