defmodule MarionetteDB.CredentialsTest do
  use ExUnit.Case, async: true
  alias MarionetteDB.Credentials

  @key String.duplicate("k", 32)

  test "derivation is deterministic and separates host, name and version" do
    a = Credentials.derive(@key, "h1", "vdb000000000000000000000000", 1)
    assert a == Credentials.derive(@key, "h1", "vdb000000000000000000000000", 1)
    assert a =~ ~r/\A[A-Za-z0-9_-]{43}\z/
    refute a == Credentials.derive(@key, "h2", "vdb000000000000000000000000", 1)
    refute a == Credentials.derive(@key, "h1", "vdb000000000000000000000001", 1)
    refute a == Credentials.derive(@key, "h1", "vdb000000000000000000000000", 2)
    refute a == Credentials.derive(String.duplicate("j", 32), "h1", "vdb000000000000000000000000", 1)
  end

  test "a short master key is refused" do
    assert_raise FunctionClauseError, fn ->
      Credentials.derive("short", "h", "vdb000000000000000000000000", 1)
    end
  end

  test "physical names are random, fixed-shape and contain no grant wildcards" do
    names = for _ <- 1..200, do: Credentials.new_physical_name()
    assert Enum.uniq(names) == names
    assert Enum.all?(names, &Credentials.valid_physical_name?/1)
    refute Credentials.valid_physical_name?("vdb_000000000000000000000000")
    refute Credentials.valid_physical_name?("vdb%")
    refute Credentials.valid_physical_name?("mysql")
  end

  test "secrets and keys do not appear when structs are inspected" do
    host = MarionetteDB.Host.new(MarionetteDB.TestSupport.host_opts())
    refute inspect(host) =~ "prov-pw"
    refute inspect(MarionetteDB.Instance.fetch!(VDB.Test)) =~ MarionetteDB.TestSupport.master_key()
  end
end
