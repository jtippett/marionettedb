defmodule MarionetteDB.Provisioner do
  @moduledoc false
  # Creates logical databases. The work is a saga across the registry and the
  # storage host, which share no transaction: reserve a record, create the
  # physical objects, verify, publish. Every step can be repeated safely.

  alias MarionetteDB.{Cache, Credentials, Error, Instance}
  alias MarionetteDB.Registry.Record

  @poll_ms 50
  @wait_ms 15_000
  # A record still "provisioning" after this long is taken over by whoever is waiting.
  @takeover_ms 10_000

  @doc """
  Creates a database. Options: `:name`, a physical name already checked with
  `MarionetteDB.Credentials.chosen_name/2` (random if absent), and `:limits`, the
  database's own limits already checked with `MarionetteDB.Policy.database_limits!/1`.
  """
  @spec create(Instance.t(), String.t(), String.t(), keyword()) :: {:ok, Record.t()} | {:error, Error.t()}
  def create(%Instance{} = instance, tenant_id, key, opts \\ []) do
    limit = instance.policy.max_databases_per_tenant

    if limit && Instance.registry(instance, :count_live, [tenant_id]) >= limit do
      {:error,
       Error.new(:quota_exceeded, "this tenant already has the maximum number of databases (#{limit})")}
    else
      record =
        struct!(
          %Record{
            id: Base.encode16(:crypto.strong_rand_bytes(16), case: :lower),
            tenant_id: tenant_id,
            external_key: key,
            host_id: instance.host.id,
            physical_name: opts[:name] || Credentials.new_physical_name(instance.host.name_prefix),
            key_id: instance.key_id,
            created_at: DateTime.utc_now()
          },
          Keyword.get(opts, :limits, %{})
        )

      case Instance.registry(instance, :insert, [record]) do
        {:ok, record} ->
          build(instance, record)

        {:error, :conflict} ->
          await(instance, tenant_id, key, System.monotonic_time(:millisecond) + @wait_ms, opts)

        {:error, :name_taken} ->
          # Two callers creating the same key with the same name converge on one database.
          case Instance.registry(instance, :fetch, [tenant_id, key]) do
            {:ok, %Record{physical_name: name}} when name == record.physical_name ->
              await(instance, tenant_id, key, System.monotonic_time(:millisecond) + @wait_ms, opts)

            _ ->
              {:error, Error.new(:conflict, "a database with this name already exists")}
          end
      end
    end
  end

  @doc "Waits for a creation already under way, taking it over if it has stalled."
  @spec wait(Instance.t(), String.t(), String.t()) :: {:ok, Record.t()} | {:error, Error.t()}
  def wait(%Instance{} = instance, tenant_id, key),
    do: await(instance, tenant_id, key, System.monotonic_time(:millisecond) + @wait_ms, [])

  @doc """
  Restores the physical database and account of a record to what was
  provisioned. Used when a tenant has dropped its own database or changed its
  own password, and by the reconciler.

  The account is re-created locked unless the record is ready, and afterwards
  the record is read again: if it changed meanwhile (suspended, deleted or
  purged by someone else), the host is brought in line with what it says now.
  """
  @spec repair(Instance.t(), Record.t()) :: :ok | {:error, Error.t()}
  def repair(%Instance{} = instance, %Record{state: state} = record)
      when state in [:ready, :suspended, :pending_deletion] do
    with :ok <- provision(instance, record, state != :ready),
         :ok <- MarionetteDB.Lifecycle.enforce(instance, record.id) do
      :telemetry.execute([:marionettedb, :repair], %{count: 1}, %{instance: instance.name})
      :ok
    else
      {:error, _} -> {:error, Error.new(:unavailable, "the database could not be repaired")}
    end
  end

  @doc "Finishes a record left in `provisioning` by a worker that died."
  @spec resume_stalled(Instance.t(), Record.t()) :: {:ok, Record.t()} | {:error, Error.t()}
  def resume_stalled(%Instance{} = instance, %Record{state: :provisioning} = record),
    do: take_over(instance, record, System.monotonic_time(:millisecond) + @wait_ms)

  defp build(instance, record) do
    started = System.monotonic_time()

    with :ok <- provision(instance, record, false),
         {:ok, secrets} <- Instance.secrets(instance, record),
         :ok <- instance.adapter.verify(instance.host, record.physical_name, secrets),
         {:ok, ready} <-
           Instance.registry(instance, :update, [
             record.id,
             record.generation,
             %{state: :ready, last_error: nil}
           ]) do
      :telemetry.execute(
        [:marionettedb, :provision, :stop],
        %{duration: System.monotonic_time() - started},
        %{
          instance: instance.name
        }
      )

      {:ok, Cache.put(instance, ready)}
    else
      {:error, :stale} ->
        # Another worker took this record over, and it may since have been
        # suspended or deleted. This worker's late statements may have unlocked
        # or recreated the account, so put the host back to what the record says.
        _ = MarionetteDB.Lifecycle.enforce(instance, record.id)

        await(
          instance,
          record.tenant_id,
          record.external_key,
          System.monotonic_time(:millisecond) + @wait_ms,
          []
        )

      {:error, reason} ->
        # Leave the record in "provisioning" with a note. A later open/3 takes it over and retries.
        _ =
          Instance.registry(instance, :update, [record.id, record.generation, %{last_error: describe(reason)}])

        :telemetry.execute([:marionettedb, :provision, :error], %{count: 1}, %{instance: instance.name})
        {:error, Error.new(:unavailable, "the database could not be created; try again")}
    end
  end

  defp provision(instance, record, locked?) do
    with {:ok, secrets} <- Instance.secrets(instance, record) do
      options = Instance.account_options(instance, record)
      instance.adapter.provision(instance.host, record.physical_name, secrets, options, locked?)
    end
  end

  # `opts` are the creation options, kept in case the record is deleted while
  # waiting and the creation starts again.
  defp await(instance, tenant_id, key, deadline, opts) do
    case Instance.registry(instance, :fetch, [tenant_id, key]) do
      {:ok, %Record{state: :ready} = record} ->
        {:ok, Cache.put(instance, record)}

      {:ok, %Record{state: :provisioning} = record} ->
        age = DateTime.diff(DateTime.utc_now(), record.created_at, :millisecond)

        cond do
          age > @takeover_ms ->
            take_over(instance, record, deadline)

          System.monotonic_time(:millisecond) > deadline ->
            {:error, Error.new(:unavailable, "the database is still being created")}

          true ->
            Process.sleep(@poll_ms)
            await(instance, tenant_id, key, deadline, opts)
        end

      {:ok, _other} ->
        {:error, Error.new(:conflict, "a database with this key exists but is not available")}

      :error ->
        # It was deleted while we waited. Start again.
        create(instance, tenant_id, key, opts)
    end
  end

  defp take_over(instance, record, deadline) do
    # The compare-and-set makes exactly one waiter the new owner. created_at is
    # refreshed so the others go back to waiting on this attempt.
    case Instance.registry(instance, :update, [
           record.id,
           record.generation,
           %{created_at: DateTime.utc_now()}
         ]) do
      {:ok, mine} ->
        build(instance, mine)

      {:error, :stale} ->
        Process.sleep(@poll_ms)
        await(instance, record.tenant_id, record.external_key, deadline, [])
    end
  end

  defp describe({:engine, code, _message}), do: "storage host error #{code}"
  defp describe({:network, _}), do: "storage host unreachable"
  defp describe({:grants, _}), do: "unexpected grants on the tenant account"
  defp describe(_), do: "provisioning failed"
end
