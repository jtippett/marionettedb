defmodule MarionetteDB.Reconciler do
  @moduledoc """
  Compares the registry with the storage host and repairs what it safely can.

  The registry and the host share no transaction, so a crash can leave them
  disagreeing. Each run produces a list of findings:

  | `kind` | Meaning | Action |
  |---|---|---|
  | `:stalled_provisioning` | A creation was interrupted | Finished |
  | `:stalled_purge` | A purge was interrupted | Finished |
  | `:missing_database`, `:missing_account`, `:missing_read_account` | The registry has a record, the host has no object | Re-created (empty) |
  | `:account_drift`, `:read_account_drift` | Grants or account options (including the connection limit) differ from what was provisioned | Reset |
  | `:charset_drift` | The database's default character set was changed | Reset |
  | `:lock_mismatch` | An account's lock disagrees with the record's state | Locked or unlocked |
  | `:undeleted` | Objects remain for a record already marked deleted | Dropped |
  | `:orphan_database`, `:orphan_account`, `:orphan_read_account` | An object named with this instance's prefix and no record at all | Reported only |
  | `:migration_leftover` | Copies left by a migration that was interrupted | Dropped |
  | `:kept_copy_expired` | The tables a migration replaced, kept for longer than `migration_keep_ms` | Dropped |
  | `:prepared_xa` | A prepared XA transaction, which should never exist | Rolled back |

  `:account_*` findings are about a database's read-write account, and
  `:read_account_*` about its read-only one. Only names this instance's
  `:name_prefix` could have made are looked at, so instances with different
  prefixes can share a server without reporting each other's databases.

  A kept copy inside its period is no finding. Each run looks at every database
  that has one, which costs a connection and a few statements per database.

  Orphans are never adopted or dropped automatically. A finding's `:action` is
  `:repaired`, `:reported` or `:failed`.
  """

  alias MarionetteDB.{Instance, Lifecycle, Provisioner}
  alias MarionetteDB.Registry.Record

  # Work younger than this may simply be in progress.
  @stall_ms 60_000

  @type finding :: %{
          kind: atom(),
          database_id: String.t() | nil,
          physical_name: String.t() | nil,
          action: :repaired | :reported | :failed
        }

  @spec run(Instance.t(), keyword()) :: {:ok, [finding()]} | {:error, MarionetteDB.Error.t()}
  def run(%Instance{} = instance, opts \\ []) do
    stall_ms = Keyword.get(opts, :stall_ms, @stall_ms)
    started = DateTime.utc_now()

    # Host first, then registry: an object created in between then has its
    # record, and is not mistaken for an orphan.
    case instance.adapter.inventory(instance.host) do
      {:ok, inventory} ->
        records = all_records(instance, nil, [])
        known = MapSet.new(records, & &1.physical_name)

        findings =
          xa(instance, inventory.prepared_xa) ++
            migration_copies(instance, inventory.migration_copies, records) ++
            Enum.flat_map(records, &check(instance, &1, inventory, started, stall_ms)) ++
            unknown(instance, inventory, known)

        Enum.each(findings, fn finding ->
          :telemetry.execute([:marionettedb, :reconcile, :finding], %{count: 1}, %{
            instance: instance.name,
            kind: finding.kind,
            action: finding.action
          })
        end)

        :telemetry.execute(
          [:marionettedb, :reconcile, :stop],
          %{findings: length(findings), records: length(records)},
          %{
            instance: instance.name
          }
        )

        {:ok, findings}

      {:error, _} ->
        {:error, MarionetteDB.Error.new(:unavailable, "the storage host could not be inspected")}
    end
  end

  defp all_records(instance, cursor, acc) do
    states = [:provisioning, :ready, :suspended, :pending_deletion, :purging]

    {page, next} =
      Instance.registry(instance, :list, [
        [state: states, host_id: instance.host.id, after: cursor, limit: 1_000]
      ])

    if next, do: all_records(instance, next, acc ++ page), else: acc ++ page
  end

  defp xa(instance, identifiers) do
    Enum.map(identifiers, fn xid ->
      action = if instance.adapter.rollback_xa(instance.host, xid) == :ok, do: :repaired, else: :failed
      %{kind: :prepared_xa, database_id: nil, physical_name: nil, action: action}
    end)
  end

  # A migration that is still running holds a lock, and its copies are left alone.
  # So is a kept copy, until it is older than the policy keeps it.
  defp migration_copies(_instance, [], _records), do: []

  defp migration_copies(instance, ids, records) do
    by_id = Map.new(records, &{MarionetteDB.Adapter.MariaDB.Hold.id(&1.physical_name), &1})

    Enum.flat_map(ids, fn id ->
      {database_id, name} =
        case by_id do
          %{^id => record} -> {record.id, record.physical_name}
          _ -> {nil, nil}
        end

      finding = &%{kind: &1, database_id: database_id, physical_name: name, action: &2}

      case instance.adapter.sweep_migration(instance.host, id, instance.policy.migration_keep_ms) do
        :in_use ->
          []

        {:ok, %{leftover: leftover, expired: expired}} ->
          if(leftover > 0, do: [finding.(:migration_leftover, :repaired)], else: []) ++
            if expired > 0, do: [finding.(:kept_copy_expired, :repaired)], else: []

        {:error, _} ->
          [finding.(:migration_leftover, :failed)]
      end
    end)
  end

  # ---- records -----------------------------------------------------------

  defp check(instance, %Record{state: :provisioning} = record, _inventory, started, stall_ms) do
    if stalled?(record.created_at, started, stall_ms) do
      [finding(:stalled_provisioning, record, ok?(Provisioner.resume_stalled(instance, record)))]
    else
      []
    end
  end

  defp check(instance, %Record{state: :purging} = record, _inventory, _started, _stall_ms) do
    # Purging is short. Any record seen here is retried; repeating a drop is harmless.
    [finding(:stalled_purge, record, ok?(Lifecycle.purge(instance, record)))]
  end

  defp check(instance, %Record{} = record, inventory, started, _stall_ms) do
    database = Map.get(inventory.databases, record.physical_name)
    account = Map.get(inventory.accounts, record.physical_name)
    read_account = Map.get(inventory.read_accounts, record.physical_name)
    should_lock = record.state != :ready
    options = Instance.account_options(instance, record)

    problems =
      if(database == nil, do: [:missing_database], else: []) ++
        if(database != nil and not database.conforming, do: [:charset_drift], else: []) ++
        account_problems(account, options.write_connections, :missing_account, :account_drift) ++
        account_problems(read_account, options.read_connections, :missing_read_account, :read_account_drift)

    cond do
      # Created after the snapshot was taken: nothing can be said about it yet.
      DateTime.compare(record.created_at, started) == :gt ->
        []

      problems != [] ->
        outcome = act(instance, record, &Provisioner.repair(instance, &1))
        Enum.map(problems, &finding(&1, record, outcome))

      account.locked != should_lock or read_account.locked != should_lock ->
        # enforce/2 reads the record again after acting, so a suspension that
        # lands meanwhile is not undone.
        [finding(:lock_mismatch, record, act(instance, record, &Lifecycle.enforce(instance, &1.id)))]

      true ->
        []
    end
  end

  defp account_problems(nil, _connections, missing, _drift), do: [missing]

  defp account_problems(account, connections, _missing, drift) do
    if account.conforming and account.connections == connections, do: [], else: [drift]
  end

  # Acts only if the record has not changed since it was listed. If it has,
  # someone else is working on it and the next run will look again.
  defp act(instance, record, fun) do
    case Instance.registry(instance, :fetch_by_id, [record.id]) do
      {:ok, %Record{generation: generation} = fresh} when generation == record.generation -> ok?(fun.(fresh))
      _ -> :skipped
    end
  end

  # ---- objects with no live record ---------------------------------------

  defp unknown(instance, inventory, known) do
    names =
      (Map.keys(inventory.databases) ++ Map.keys(inventory.accounts) ++ Map.keys(inventory.read_accounts))
      |> Enum.uniq()
      |> Enum.reject(&MapSet.member?(known, &1))

    Enum.flat_map(names, fn name ->
      case Instance.registry(instance, :list, [[physical_name: name, limit: 1]]) do
        {[%Record{state: :deleted} = record], _} ->
          [finding(:undeleted, record, ok?(instance.adapter.drop(instance.host, name)))]

        {[%Record{}], _} ->
          # A record appeared since the listing (a database being created right now).
          []

        {[], _} ->
          for {kind, map} <- [
                orphan_database: inventory.databases,
                orphan_account: inventory.accounts,
                orphan_read_account: inventory.read_accounts
              ],
              Map.has_key?(map, name) do
            %{kind: kind, database_id: nil, physical_name: name, action: :reported}
          end
      end
    end)
  end

  defp stalled?(nil, _now, _ms), do: true
  defp stalled?(at, now, ms), do: DateTime.diff(now, at, :millisecond) > ms

  defp ok?(:ok), do: :repaired
  defp ok?({:ok, _}), do: :repaired
  defp ok?(_), do: :failed

  defp finding(kind, record, :skipped), do: finding(kind, record, :reported)

  defp finding(kind, record, action),
    do: %{kind: kind, database_id: record.id, physical_name: record.physical_name, action: action}
end
