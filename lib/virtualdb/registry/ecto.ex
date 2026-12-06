if Code.ensure_loaded?(Ecto.Schema) do
  defmodule VirtualDB.Registry.Ecto do
    @moduledoc """
    The reference registry, stored through an Ecto repo.

    Configure it as `{VirtualDB.Registry.Ecto, MyApp.Repo}`. Create the table by
    calling `VirtualDB.Registry.Ecto.Migration.up/0` from a migration. The repo
    should point at the application's own database, never at a tenant storage host
    account that tenants could reach.
    """
    @behaviour VirtualDB.Registry

    import Ecto.Query
    alias VirtualDB.Registry.Record

    defmodule Row do
      @moduledoc false
      use Ecto.Schema

      @primary_key {:id, :string, autogenerate: false}
      schema "virtualdb_databases" do
        field(:tenant_id, :string)
        field(:external_key, :string)
        # Equal to external_key while the record is live and NULL once deleted, so
        # that a unique index can allow a key to be reused after deletion.
        field(:live_key, :string)
        field(:host_id, :string)
        field(:physical_name, :string)
        field(:credential_version, :integer)
        field(:state, :string)
        field(:generation, :integer)
        field(:created_at, :utc_datetime_usec)
        field(:last_access_at, :utc_datetime_usec)
        field(:purge_after, :utc_datetime_usec)
        field(:last_error, :string)
      end
    end

    defmodule Migration do
      @moduledoc "Table definition. Call `up/0` and `down/0` from an application migration."
      use Ecto.Migration

      def up do
        create table(:virtualdb_databases, primary_key: false) do
          add(:id, :string, size: 32, primary_key: true)
          add(:tenant_id, :string, null: false)
          add(:external_key, :string, null: false)
          add(:live_key, :string)
          add(:host_id, :string, null: false)
          add(:physical_name, :string, size: 64, null: false)
          add(:credential_version, :integer, null: false)
          add(:state, :string, size: 32, null: false)
          add(:generation, :bigint, null: false)
          add(:created_at, :utc_datetime_usec, null: false)
          add(:last_access_at, :utc_datetime_usec)
          add(:purge_after, :utc_datetime_usec)
          add(:last_error, :text)
        end

        create(
          unique_index(:virtualdb_databases, [:tenant_id, :live_key], name: :virtualdb_databases_live_key)
        )

        create(unique_index(:virtualdb_databases, [:physical_name]))
        create(index(:virtualdb_databases, [:state]))
      end

      def down, do: drop(table(:virtualdb_databases))
    end

    @fields ~w(id tenant_id external_key host_id physical_name credential_version generation created_at last_access_at purge_after last_error)a

    @impl true
    def fetch(repo, tenant_id, key) do
      Row |> where([r], r.tenant_id == ^tenant_id and r.live_key == ^key) |> repo.one() |> wrap()
    end

    @impl true
    def fetch_by_id(repo, id), do: Row |> repo.get(id) |> wrap()

    @impl true
    def insert(repo, %Record{} = rec) do
      row =
        rec
        |> Map.take(@fields)
        |> Map.merge(%{state: Atom.to_string(rec.state), live_key: rec.external_key})

      %Row{}
      |> Ecto.Changeset.change(row)
      |> Ecto.Changeset.unique_constraint(:live_key, name: :virtualdb_databases_live_key)
      |> repo.insert()
      |> case do
        {:ok, row} -> {:ok, to_record(row)}
        {:error, _changeset} -> {:error, :conflict}
      end
    end

    @impl true
    def update(repo, id, generation, changes) do
      set =
        changes
        |> Map.take(@fields -- [:id, :generation])
        |> Map.to_list()
        |> Kernel.++(state_changes(changes))

      query = where(Row, [r], r.id == ^id and r.generation == ^generation)

      case repo.update_all(query, set: set, inc: [generation: 1]) do
        {1, _} -> fetch_by_id(repo, id)
        {0, _} -> {:error, :stale}
      end
    end

    defp state_changes(%{state: :deleted}), do: [state: "deleted", live_key: nil]
    defp state_changes(%{state: state}), do: [state: Atom.to_string(state)]
    defp state_changes(_), do: []

    @impl true
    def count_live(repo, tenant_id) do
      Row |> where([r], r.tenant_id == ^tenant_id and not is_nil(r.live_key)) |> repo.aggregate(:count)
    end

    @impl true
    def touch(repo, entries) do
      Enum.each(entries, fn {id, at} ->
        Row |> where([r], r.id == ^id) |> repo.update_all(set: [last_access_at: at])
      end)
    end

    defp wrap(nil), do: :error
    defp wrap(row), do: {:ok, to_record(row)}

    defp to_record(row) do
      struct!(Record, row |> Map.take(@fields) |> Map.put(:state, String.to_existing_atom(row.state)))
    end
  end
end
