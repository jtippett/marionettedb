defmodule MarionetteDB.Credentials do
  @moduledoc """
  Tenant passwords are derived, never stored:

      HMAC-SHA256(master_key, host_id | physical_name | credential_version)

  The master key is a single high-value secret. It must come from the
  application's secret store and must not appear in logs.

  ## Rotation

  One database's password is replaced with `MarionetteDB.Admin.rotate_credentials/2`,
  which raises its `credential_version`.

  To replace the master key:

    1. Start every node with the new key as `:master_key` and the old one in
       `:previous_master_keys`. Databases keep working: each record names the
       key that made its password.
    2. Call `MarionetteDB.Admin.rotate_outdated/2` until it reports nothing
       remaining. It can be stopped and run again at any time.
    3. Remove the old key from the configuration.

  A node that lacks the key a database needs answers `:unavailable` for that
  database and changes nothing on the host.
  """

  @spec derive(binary(), String.t(), String.t(), pos_integer()) :: String.t()
  def derive(master_key, host_id, physical_name, version)
      when is_binary(master_key) and byte_size(master_key) >= 32 and is_integer(version) do
    :crypto.mac(:hmac, :sha256, master_key, [host_id, ?|, physical_name, ?|, Integer.to_string(version)])
    |> Base.url_encode64(padding: false)
  end

  @doc """
  A short public name for a master key, stored with each database so that a
  node can tell which key made its password. It reveals nothing useful about the key.
  """
  @spec key_id(binary()) :: String.t()
  def key_id(master_key) when is_binary(master_key) and byte_size(master_key) >= 32 do
    :crypto.mac(:hmac, :sha256, master_key, "marionettedb master key id")
    |> binary_part(0, 6)
    |> Base.encode16(case: :lower)
  end

  @doc "A new physical database and account name: `vdb` plus 24 hex characters."
  @spec new_physical_name() :: String.t()
  def new_physical_name, do: "vdb" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)

  @spec valid_physical_name?(term()) :: boolean()
  def valid_physical_name?(name), do: is_binary(name) and name =~ ~r/\Avdb[0-9a-f]{24}\z/
end
