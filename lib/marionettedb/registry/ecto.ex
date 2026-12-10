if Code.ensure_loaded?(Ecto.Schema) do
  defmodule MarionetteDB.Registry.Ecto do
    @moduledoc """
    The reference registry, stored through an Ecto repo.

    Configure it as `{MarionetteDB.Registry.Ecto, MyApp.Repo}`. Create the table by
    calling `MarionetteDB.Registry.Ecto.Migration.up/0` from a migration. The repo
    should point at the application's own database, never at a tenant storage host
    account that tenants could reach.
    """
    @behaviour MarionetteDB.Registry

    import Ecto.Query
    alias MarionetteDB.Registry.Record

    defmodule Row do
      @moduledoc false
      use Ecto.Schema

      @primary_key {:id, :string, autogenerate: false}
      schema "marionettedb_databases" do
        field(:tenant_id, :string)
        field(:external_key, :string)
        # Equal to external_key while the record is live and NULL once deleted, so
        # that a unique index can allow a key to be reused after deletion.
        field(:live_key, :string)
        field(:host_id, :string)
        field(:physical_name, :string)
        field(:credential_version, :integer)
        field(:key_id, :string)
        field(:state, :string)
        field(:generation, :integer)
        field(:created_at, :utc_datetime_usec)
        field(:last_access_at, :utc_datetime_usec)
        field(:purge_after, :utc_datetime_usec)
        field(:last_error, :string)
        field(:table_count, :integer)
        field(:size_bytes, :integer)
        field(:allocated_bytes, :integer)
        field(:stats_at, :utc_datetime_usec)
        field(:max_database_bytes, :integer)
        field(:max_tables, :integer)
        field(:max_write_connections, :integer)
      end
    end

    defmodule Migration do
      @moduledoc """
      Table definition. Call `up/0` and `down/0` from an application migration.

      A table created by 0.1 needs the columns added in 0.2: call
      `upgrade_from_0_1/0` from a new migration.
      """
      use Ecto.Migration

      def up do
        # Tenant ids and keys are compared byte for byte. MySQL and MariaDB compare
        # text without regard to case unless told otherwise, which would make
        # "ACME" and "acme" the same tenant.
        exact = if repo().__adapter__() == Ecto.Adapters.MyXQL, do: [collation: "utf8mb4_bin"], else: []

        create table(:marionettedb_databases, primary_key: false) do
          add(:id, :string, size: 32, primary_key: true)
          add(:tenant_id, :string, [null: false] ++ exact)
          add(:external_key, :string, [null: false] ++ exact)
          add(:live_key, :string, exact)
          add(:host_id, :string, null: false)
          add(:physical_name, :string, size: 64, null: false)
          add(:credential_version, :integer, null: false)
          add(:key_id, :string, size: 16, null: false)
          add(:state, :string, size: 32, null: false)
          add(:generation, :bigint, null: false)
          add(:created_at, :utc_datetime_usec, null: false)
          add(:last_access_at, :utc_datetime_usec)
          add(:purge_after, :utc_datetime_usec)
          add(:last_error, :text)
          add(:table_count, :integer)
          add(:size_bytes, :bigint)
          add(:allocated_bytes, :bigint)
          add(:stats_at, :utc_datetime_usec)
          add(:max_database_bytes, :bigint)
          add(:max_tables, :integer)
          add(:max_write_connections, :integer)
        end

        create(
          unique_index(:marionettedb_databases, [:tenant_id, :live_key],
            name: :marionettedb_databases_live_key
          )
        )

        create(unique_index(:marionettedb_databases, [:physical_name]))
        create(index(:marionettedb_databases, [:state, :purge_after]))
        create(index(:marionettedb_databases, [:state, :last_access_at]))
      end

      def down, do: drop(table(:marionettedb_databases))

      @doc "Adds the per-database limits of 0.2 to a table created by 0.1. All are nullable."
      def upgrade_from_0_1 do
        alter table(:marionettedb_databases) do
          add(:max_database_bytes, :bigint)
          add(:max_tables, :integer)
          add(:max_write_connections, :integer)
        end
      end
    end

    @fields ~w(id tenant_id external_key host_id physical_name credential_version key_id generation created_at last_access_at purge_after last_error table_count size_bytes allocated_bytes stats_at max_database_bytes max_tables max_write_connections)a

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
      |> Ecto.Changeset.unique_constraint(:live_key, name: :marionettedb_databases_live_key)
      |> Ecto.Changeset.unique_constraint(:physical_name, name: :marionettedb_databases_physical_name_index)
      |> repo.insert()
      |> case do
        {:ok, row} ->
          {:ok, to_record(row)}

        {:error, changeset} ->
          if Keyword.has_key?(changeset.errors, :physical_name),
            do: {:error, :name_taken},
            else: {:error, :conflict}
      end
    end

    @impl true
    def update(repo, id, generation, changes) do
      set =
        changes
        |> Map.take(@fields -- [:id, :generation, :table_count, :size_bytes, :allocated_bytes, :stats_at])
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

    @impl true
    def list(repo, opts) do
      limit = Keyword.get(opts, :limit, 100)

      query =
        Enum.reduce(opts, from(r in Row, order_by: r.id, limit: ^limit), fn
          {:state, states}, q ->
            names = states |> List.wrap() |> Enum.map(&Atom.to_string/1)
            where(q, [r], r.state in ^names)

          {:tenant_id, v}, q when not is_nil(v) ->
            where(q, [r], r.tenant_id == ^v)

          {:host_id, v}, q when not is_nil(v) ->
            where(q, [r], r.host_id == ^v)

          {:physical_name, v}, q when not is_nil(v) ->
            where(q, [r], r.physical_name == ^v)

          {:key_id_not, v}, q when not is_nil(v) ->
            where(q, [r], r.key_id != ^v)

          {:purge_due, %DateTime{} = at}, q ->
            where(q, [r], not is_nil(r.purge_after) and r.purge_after <= ^at)

          {:after, cursor}, q when is_binary(cursor) ->
            where(q, [r], r.id > ^cursor)

          _, q ->
            q
        end)

      page = query |> repo.all() |> Enum.map(&to_record/1)
      {page, if(length(page) == limit, do: List.last(page).id)}
    end

    @impl true
    def stats_candidates(repo, limit) do
      Row
      |> where([r], r.state in ["ready", "suspended"])
      |> where([r], is_nil(r.stats_at) or r.last_access_at > r.stats_at)
      |> order_by([r], desc: coalesce(r.last_access_at, r.created_at))
      |> limit(^limit)
      |> repo.all()
      |> Enum.map(&to_record/1)
    end

    @impl true
    def put_stats(repo, id, stats) do
      set = stats |> Map.take([:table_count, :size_bytes, :allocated_bytes, :stats_at]) |> Map.to_list()
      Row |> where([r], r.id == ^id) |> repo.update_all(set: set)
      :ok
    end

    defp wrap(nil), do: :error
    defp wrap(row), do: {:ok, to_record(row)}

    defp to_record(row) do
      struct!(Record, row |> Map.take(@fields) |> Map.put(:state, String.to_existing_atom(row.state)))
    end
  end
end
