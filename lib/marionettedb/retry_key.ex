defmodule MarionetteDB.RetryKey do
  @moduledoc false
  # Retry keys make a write safe to repeat. The key is inserted into a table in
  # the tenant's own database in the same transaction as the write, together
  # with the write's result, so a second insert of the same key fails (1062)
  # exactly when the first transaction committed. The call then answers the
  # stored result instead of running again.
  #
  # The stored result is sealed with a MAC from the master key: the table lives
  # where the tenant could in principle write, and the result is decoded here.

  alias MarionetteDB.{Error, Instance, Result}

  @table "marionettedb_retry_keys"
  @max_key_bytes 128

  @doc "The reserved table, in every tenant database that has used a retry key."
  def table, do: @table

  @spec check(term()) :: :ok | {:error, Error.t()}
  def check(nil), do: :ok
  def check(key) when is_binary(key) and byte_size(key) in 1..@max_key_bytes, do: :ok

  def check(_),
    do: {:error, Error.new(:invalid_sql, "a retry key must be a string of 1 to #{@max_key_bytes} bytes")}

  @doc """
  What the adapter needs to run a keyed request: the key, a fingerprint of the
  request, how old a key must be before it is pruned, and a function that seals
  the results for storage.
  """
  def request(%Instance{} = instance, record, key, mode, statements) do
    hash =
      :crypto.hash(:sha256, :erlang.term_to_binary({mode, statements}, [:deterministic, minor_version: 2]))

    max = instance.policy.max_retry_result_bytes

    %{
      key: key,
      hash: hash,
      retention_seconds: div(instance.policy.retry_key_retention_ms, 1000),
      seal: fn results ->
        bin = :erlang.term_to_binary(results, [:compressed])

        if byte_size(bin) > max,
          do: {:error, {:retry_result_too_large, max}},
          else: {:ok, mac(instance.master_key, record.physical_name, key, hash, bin) <> bin}
      end
    }
  end

  @doc "Reads the result an earlier call stored under the same key."
  @spec open(Instance.t(), map(), map(), binary(), binary()) :: {:ok, [Result.t()]} | {:error, Error.t()}
  def open(%Instance{} = instance, record, request, stored_hash, stored) do
    with true <- stored_hash == request.hash,
         <<tag::binary-size(32), bin::binary>> <- stored || "",
         true <-
           Enum.any?(Map.values(instance.keys), fn key ->
             :crypto.hash_equals(tag, mac(key, record.physical_name, request.key, request.hash, bin))
           end) do
      {:ok, :erlang.binary_to_term(bin, [:safe])}
    else
      false when stored_hash != request.hash ->
        {:error, Error.new(:conflict, "this retry key was already used for a different request")}

      _ ->
        {:error,
         Error.new(
           :internal_error,
           "the stored result of this retry key cannot be read; the change it names was applied"
         )}
    end
  end

  defp mac(master_key, name, key, hash, bin) do
    secret = :crypto.mac(:hmac, :sha256, master_key, "marionettedb retry key")
    :crypto.mac(:hmac, :sha256, secret, [name, 0, <<byte_size(key)::16>>, key, hash, bin])
  end
end
