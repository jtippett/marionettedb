defmodule MarionetteDB.Credentials do
  @moduledoc """
  Tenant passwords are derived, never stored:

      HMAC-SHA256(master_key, host_id | account_name | credential_version)

  Each database has two accounts, so two passwords: the read-write account is
  named after the database, and the read-only account's name adds `_ro` (see
  `account_name/2`). Both change together on rotation.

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
  def derive(master_key, host_id, account_name, version)
      when is_binary(master_key) and byte_size(master_key) >= 32 and is_integer(version) do
    :crypto.mac(:hmac, :sha256, master_key, [host_id, ?|, account_name, ?|, Integer.to_string(version)])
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

  @default_prefix "vdb"

  # MariaDB's limit on database names. Account names may be longer (128), so the
  # read-only account's suffix always fits.
  @max_name_bytes 64

  @doc """
  A new physical database and account name: the prefix plus 24 random hex
  characters, for example `vdb0f3a…`.
  """
  @spec new_physical_name(String.t()) :: String.t()
  def new_physical_name(prefix \\ @default_prefix),
    do: prefix <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)

  @doc """
  Whether `name` is a physical name this prefix could have made: the prefix and
  24 lowercase hex characters, or a chosen name (see `chosen_name/2`).

  Neither form contains `_` or `%`, the wildcards of database-level grants, and
  a prefix may not contain `-`. So an instance whose prefix is `vdb` never takes
  `vdbci-orders` or `vdbci0f3a…` for one of its own.
  """
  @spec valid_physical_name?(term(), String.t()) :: boolean()
  def valid_physical_name?(name, prefix \\ @default_prefix)

  def valid_physical_name?(name, prefix) when is_binary(name) and is_binary(prefix) do
    String.starts_with?(name, prefix) and byte_size(name) <= @max_name_bytes and
      binary_part(name, byte_size(prefix), byte_size(name) - byte_size(prefix)) =~
        ~r/\A(?:[0-9a-f]{24}|-[a-z0-9]+)\z/
  end

  def valid_physical_name?(_name, _prefix), do: false

  @doc """
  Checks a name chosen by the caller. It must be the prefix, `-`, and then one or
  more of `a-z` and `0-9`, 64 bytes at most in all. Returns the name or an error
  message.
  """
  @spec chosen_name(term(), String.t()) :: {:ok, String.t()} | {:error, String.t()}
  def chosen_name(name, prefix) when is_binary(name) do
    if String.starts_with?(name, prefix <> "-") and valid_physical_name?(name, prefix),
      do: {:ok, name},
      else:
        {:error,
         "a database name must be \"#{prefix}-\" followed by lowercase letters and digits, " <>
           "#{@max_name_bytes} bytes at most"}
  end

  def chosen_name(_name, prefix), do: chosen_name("", prefix)

  @doc """
  Whether a string can be an instance's name prefix: a lowercase letter, then up
  to 15 lowercase letters and digits.
  """
  @spec valid_prefix?(term()) :: boolean()
  def valid_prefix?(prefix), do: is_binary(prefix) and prefix =~ ~r/\A[a-z][a-z0-9]{0,15}\z/

  @doc """
  The account a database is used through. `:write` is the read-write account,
  which has the database's own name; `:read` is the read-only account, the name
  with `_ro` added. No physical name contains `_`, so the two never collide.
  """
  @spec account_name(String.t(), :read | :write) :: String.t()
  def account_name(physical_name, :write), do: physical_name
  def account_name(physical_name, :read), do: physical_name <> "_ro"
end
