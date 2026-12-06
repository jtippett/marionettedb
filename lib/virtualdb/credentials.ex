defmodule VirtualDB.Credentials do
  @moduledoc """
  Tenant passwords are derived, never stored:

      HMAC-SHA256(master_key, host_id | physical_name | credential_version)

  The master key is a single high-value secret. It must come from the
  application's secret store and must not appear in logs.
  """

  @spec derive(binary(), String.t(), String.t(), pos_integer()) :: String.t()
  def derive(master_key, host_id, physical_name, version)
      when is_binary(master_key) and byte_size(master_key) >= 32 and is_integer(version) do
    :crypto.mac(:hmac, :sha256, master_key, [host_id, ?|, physical_name, ?|, Integer.to_string(version)])
    |> Base.url_encode64(padding: false)
  end

  @doc "A new physical database and account name: `vdb` plus 24 hex characters."
  @spec new_physical_name() :: String.t()
  def new_physical_name, do: "vdb" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)

  @spec valid_physical_name?(term()) :: boolean()
  def valid_physical_name?(name), do: is_binary(name) and name =~ ~r/\Avdb[0-9a-f]{24}\z/
end
