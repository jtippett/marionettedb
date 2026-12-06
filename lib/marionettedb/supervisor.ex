defmodule MarionetteDB.Supervisor do
  @moduledoc false
  use Supervisor

  alias MarionetteDB.{Credentials, Host, Instance, Policy}

  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    Supervisor.start_link(__MODULE__, opts, name: Module.concat(name, Supervisor))
  end

  @impl true
  def init(opts) do
    name = Keyword.fetch!(opts, :name)
    master_key = Keyword.fetch!(opts, :master_key)

    (is_binary(master_key) and byte_size(master_key) >= 32) or
      raise ArgumentError, ":master_key must be at least 32 bytes"

    previous = Keyword.get(opts, :previous_master_keys, [])

    (is_list(previous) and Enum.all?(previous, &(is_binary(&1) and byte_size(&1) >= 32))) or
      raise ArgumentError, ":previous_master_keys must be a list of keys of at least 32 bytes"

    host =
      case Keyword.fetch!(opts, :host) do
        %Host{} = host -> host
        list when is_list(list) -> Host.new(list)
      end

    policy =
      case Keyword.get(opts, :policy, []) do
        %Policy{} = policy -> policy
        list when is_list(list) -> Policy.new(list)
      end

    instance = %Instance{
      name: name,
      registry: Keyword.fetch!(opts, :registry),
      host: host,
      master_key: master_key,
      key_id: Credentials.key_id(master_key),
      keys: Map.new([master_key | previous], &{Credentials.key_id(&1), &1}),
      policy: policy,
      tasks: Module.concat(name, Tasks),
      admission: Module.concat(name, Admission),
      cache: Module.concat(name, Cache),
      tracker: Module.concat(name, Tracker),
      audit: Keyword.get(opts, :audit, {MarionetteDB.Audit.Telemetry, nil}),
      export_destinations: Map.new(Keyword.get(opts, :export_destinations, %{})),
      registry_ttl_ms: Keyword.get(opts, :registry_ttl_ms, 5_000),
      touch_interval_ms: Keyword.get(opts, :touch_interval_ms, 60_000)
    }

    if Keyword.get(opts, :check_host, true) do
      case instance.adapter.check_host(host) do
        :ok ->
          :ok

        {:error, problems} ->
          raise ArgumentError,
                "storage host #{host.id} failed its configuration check: " <> Enum.join(problems, "; ")
      end
    end

    Instance.put(instance)

    children = [
      {Task.Supervisor, name: instance.tasks},
      {MarionetteDB.Admission, name: instance.admission, max: policy.max_concurrent_executions},
      {MarionetteDB.Cache, name: instance.cache},
      {MarionetteDB.AccessTracker,
       instance: name, name: instance.tracker, interval_ms: instance.touch_interval_ms},
      {MarionetteDB.Maintenance,
       instance: name,
       name: Module.concat(name, Maintenance),
       interval_ms: Keyword.get(opts, :maintenance_interval_ms, 60_000),
       reconcile_interval_ms: Keyword.get(opts, :reconcile_interval_ms, 600_000)}
    ]

    Supervisor.init(children, strategy: :one_for_one)
  end
end
