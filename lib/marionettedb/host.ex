defmodule MarionetteDB.Host do
  @moduledoc """
  One storage host and the service accounts MarionetteDB uses on it.

    * `:id` - stable identifier, stored in the registry and mixed into derived credentials.
    * `:hostname`, `:port` - the MariaDB endpoint.
    * `:ssl` - options for `:ssl`. The server's certificate and host name are always
      verified: against `:cacertfile` or `:cacerts` if given, otherwise against the
      operating system's trusted authorities. Tenant passwords and the provisioning
      credential cross this link, so `ssl: false` and `verify: :verify_none` are refused
      unless `:allow_insecure_tls` is set, which is for tests and never for production.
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
    allow_insecure_tls: false,
    account_host: "%",
    connect_timeout: 5_000
  ]

  @type t :: %__MODULE__{}

  @spec new(keyword()) :: t()
  def new(opts) do
    host = struct!(__MODULE__, opts)
    host = if host.ssl == true, do: %{host | ssl: []}, else: host
    host.account_host =~ ~r/\A[A-Za-z0-9_.:%-]+\z/ or raise ArgumentError, "invalid :account_host"
    host.id =~ ~r/\A[A-Za-z0-9_.-]+\z/ or raise ArgumentError, "invalid host :id"

    verified?(host.ssl) or host.allow_insecure_tls == true or
      raise ArgumentError,
            "the storage host connection must verify the server certificate: remove ssl: false or " <>
              "verify: :verify_none, or set allow_insecure_tls: true for a test environment"

    host
  end

  defp verified?(false), do: false
  defp verified?(opts) when is_list(opts), do: Keyword.get(opts, :verify, :verify_peer) == :verify_peer
  defp verified?(_), do: false

  @doc false
  # The options handed to the driver. Without an explicit trust store the system's is used.
  def ssl_options(%__MODULE__{ssl: false}), do: false

  def ssl_options(%__MODULE__{ssl: opts}) do
    explicit? = Keyword.has_key?(opts, :cacertfile) or Keyword.has_key?(opts, :cacerts)

    if explicit? or Keyword.get(opts, :verify) == :verify_none,
      do: opts,
      else: Keyword.put(opts, :cacerts, :public_key.cacerts_get())
  end
end

defimpl Inspect, for: MarionetteDB.Host do
  # Never print service-account passwords in logs or crash reports.
  def inspect(host, _opts), do: "#MarionetteDB.Host<#{host.id} #{host.hostname}:#{host.port}>"
end
