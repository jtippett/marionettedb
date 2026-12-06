defmodule MarionetteDB.TLSTest do
  use ExUnit.Case, async: true

  import MarionetteDB.TestSupport
  alias MarionetteDB.Adapter.MariaDB.Conn
  alias MarionetteDB.Host

  defp connect(overrides) do
    host = Host.new(Keyword.merge(host_opts(), overrides))

    with {:ok, conn} <- Conn.connect(host, "vdb_cancel", "cancel-pw", nil) do
      {:ok, %{rows: [[cipher]]}} =
        Conn.command(
          conn,
          "SELECT VARIABLE_VALUE FROM information_schema.session_status WHERE VARIABLE_NAME = 'Ssl_cipher'"
        )

      Conn.close(conn)
      {:ok, cipher}
    end
  end

  test "the suite's own connections are encrypted and verified" do
    assert {:ok, cipher} = connect([])
    assert cipher != ""
  end

  test "a certificate from an authority we do not trust is refused" do
    assert {:error, {:network, reason}} = connect(ssl: [cacertfile: tls_file("other-ca.pem")])
    assert inspect(reason) =~ "unknown_ca" or inspect(reason) =~ "bad_certificate"
  end

  test "a trusted certificate for a different host name is refused" do
    # The certificate names "localhost" only.
    assert {:error, {:network, reason}} = connect(hostname: "127.0.0.1")
    assert inspect(reason) =~ "hostname_check_failed" or inspect(reason) =~ "handshake_failure"
  end

  test "with no trust store given, the system's is used, which does not know the test authority" do
    assert {:error, {:network, _}} = connect(ssl: [])
  end

  test "unverified or unencrypted connections need an explicit opt-in" do
    assert_raise ArgumentError, ~r/must verify the server certificate/, fn ->
      Host.new(Keyword.put(host_opts(), :ssl, verify: :verify_none))
    end

    assert_raise ArgumentError, ~r/must verify the server certificate/, fn ->
      Host.new(Keyword.put(host_opts(), :ssl, false))
    end

    assert {:ok, _} = connect(ssl: [verify: :verify_none], allow_insecure_tls: true)
    # The server itself insists on TLS for these accounts, whatever the client is told.
    assert {:error, {:engine, 1045, _}} = connect(ssl: false, allow_insecure_tls: true)
  end

  test "service-account passwords never appear when a host is inspected" do
    refute inspect(Host.new(host_opts())) =~ "prov-pw"
  end
end
