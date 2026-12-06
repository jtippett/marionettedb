defmodule VirtualDB.Host do
  @moduledoc """
  One storage host and the service accounts VirtualDB uses on it.

    * `:id` - stable identifier, stored in the registry and mixed into derived credentials.
    * `:hostname`, `:port` - the MariaDB endpoint.
    * `:ssl` - options for `:ssl`, or `false`. Production must verify the server certificate.
    * `:account_host` - the host part of tenant accounts (`'name'@'<account_host>'`),
      normally the gateway network pattern.
    * `:provisioner` - `[username:, password:]`. This account is equivalent to root on the host.
    * `:canceller` - `[username:, password:]` with `CONNECTION ADMIN` only.
    * `:reader` - optional `[username:, password:]` with `SELECT` on `` `vdb%`.* `` only. Needed for
      admin inspection, admin SQL and export.
  """

  @enforce_keys [:id, :hostname, :provisioner, :canceller]
  defstruct [
    :id,
    :hostname,
    :provisioner,
    :canceller,
    :reader,
    port: 3306,
    ssl: [],
    account_host: "%",
    connect_timeout: 5_000
  ]

  @type t :: %__MODULE__{}

  @spec new(keyword()) :: t()
  def new(opts) do
    host = struct!(__MODULE__, opts)
    host.account_host =~ ~r/\A[A-Za-z0-9_.:%-]+\z/ or raise ArgumentError, "invalid :account_host"
    host.id =~ ~r/\A[A-Za-z0-9_.-]+\z/ or raise ArgumentError, "invalid host :id"
    host
  end
end

defimpl Inspect, for: VirtualDB.Host do
  # Never print service-account passwords in logs or crash reports.
  def inspect(host, _opts), do: "#VirtualDB.Host<#{host.id} #{host.hostname}:#{host.port}>"
end
