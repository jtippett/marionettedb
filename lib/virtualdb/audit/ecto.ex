if Code.ensure_loaded?(Ecto.Schema) do
  defmodule VirtualDB.Audit.Ecto do
    @moduledoc """
    A durable audit log in an Ecto repo. Configure it as
    `audit: {VirtualDB.Audit.Ecto, MyApp.Repo}` and create the table by calling
    `VirtualDB.Audit.Ecto.Migration.up/0` from a migration. Entries are only
    ever inserted.
    """
    @behaviour VirtualDB.Audit

    defmodule Row do
      @moduledoc false
      use Ecto.Schema

      schema "virtualdb_audit" do
        field(:at, :utc_datetime_usec)
        field(:request_id, :string)
        field(:principal, :string)
        field(:action, :string)
        field(:database_ids, :string)
        field(:outcome, :string)
        field(:detail, :string)
      end
    end

    defmodule Migration do
      @moduledoc "Table definition. Call `up/0` and `down/0` from an application migration."
      use Ecto.Migration

      def up do
        create table(:virtualdb_audit) do
          add(:at, :utc_datetime_usec, null: false)
          add(:request_id, :string, size: 16, null: false)
          add(:principal, :string, null: false)
          add(:action, :string, size: 32, null: false)
          add(:database_ids, :text)
          add(:outcome, :string, size: 32, null: false)
          add(:detail, :text)
        end

        create(index(:virtualdb_audit, [:at]))
        create(index(:virtualdb_audit, [:request_id]))
      end

      def down, do: drop(table(:virtualdb_audit))
    end

    @impl true
    def record(repo, entry) do
      row = %Row{
        at: entry.at,
        request_id: entry.request_id,
        principal: entry.principal,
        action: Atom.to_string(entry.action),
        database_ids: Enum.join(entry.database_ids, ","),
        outcome: Atom.to_string(entry.outcome),
        detail: entry.detail
      }

      case repo.insert(row) do
        {:ok, _} -> :ok
        {:error, reason} -> {:error, reason}
      end
    end
  end
end
