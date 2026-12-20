defmodule MarionetteDB.TestSupport.FaultProxy do
  @moduledoc """
  A TCP proxy in front of the test server that can break a connection at a
  chosen point. The gateway talks TLS through it, so it cannot read commands;
  it counts the encrypted records the client sends instead. One command is one
  record, so "cut at record 7" is a precise and repeatable place in a request.

  Rules, applied to one connection each:

    * `:count` - pass everything through and report `{:fault_proxy, :records, n}`
      to the arming process when the connection closes.
    * `{:cut, k, :forward}` - deliver the client's k-th record to the server, then
      drop the connection without returning the server's answer.
    * `{:cut, k, :drop}` - drop the connection instead of delivering the k-th record.
    * `{:blackhole, k}` - deliver the k-th record, then go silent in both
      directions without closing anything. Reports `{:fault_proxy, :records, n}`
      as `:count` does, so `n == k` says the silence began.
    * `{:silence, k}` - as `{:blackhole, k}`, but the k-th record is never delivered.

  `arm/3` queues a rule for the connection opened after `skip` others.
  `refuse/2` makes the proxy close every new connection at once, as a host that is down.
  """
  use GenServer

  @tls_application_data 0x17

  def start_link(upstream_port), do: GenServer.start_link(__MODULE__, upstream_port)
  def port(proxy), do: GenServer.call(proxy, :port)
  def arm(proxy, rule, skip \\ 0), do: GenServer.call(proxy, {:arm, rule, skip, self()})
  def disarm(proxy), do: GenServer.call(proxy, :disarm)
  def refuse(proxy, refuse?), do: GenServer.call(proxy, {:refuse, refuse?})

  @impl true
  def init(upstream_port) do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, backlog: 512])
    {:ok, port} = :inet.port(listen)
    proxy = self()
    spawn_link(fn -> accept(listen, proxy, upstream_port) end)
    {:ok, %{port: port, rules: [], refuse: false}}
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, state.port, state}
  def handle_call(:disarm, _from, state), do: {:reply, :ok, %{state | rules: []}}
  def handle_call({:refuse, refuse?}, _from, state), do: {:reply, :ok, %{state | refuse: refuse?}}

  def handle_call({:arm, rule, skip, owner}, _from, state),
    do: {:reply, :ok, %{state | rules: state.rules ++ [{skip, rule, owner}]}}

  def handle_call(:next, _from, %{refuse: true} = state), do: {:reply, :refuse, state}

  def handle_call(:next, _from, state) do
    {due, waiting} = Enum.split_with(state.rules, fn {skip, _, _} -> skip == 0 end)
    waiting = Enum.map(waiting, fn {skip, rule, owner} -> {skip - 1, rule, owner} end)

    case due do
      [{_, rule, owner} | rest] -> {:reply, {rule, owner}, %{state | rules: rest ++ waiting}}
      [] -> {:reply, {:pass, nil}, %{state | rules: waiting}}
    end
  end

  defp accept(listen, proxy, upstream_port) do
    {:ok, client} = :gen_tcp.accept(listen)

    handler =
      spawn(fn ->
        receive do
          :go -> serve(client, GenServer.call(proxy, :next), upstream_port)
        end
      end)

    :ok = :gen_tcp.controlling_process(client, handler)
    send(handler, :go)
    accept(listen, proxy, upstream_port)
  end

  defp serve(client, :refuse, _upstream_port), do: :gen_tcp.close(client)

  defp serve(client, {rule, owner}, upstream_port) do
    {:ok, server} = :gen_tcp.connect(~c"127.0.0.1", upstream_port, [:binary, active: false])
    back = spawn_link(fn -> pump(server, client) end)
    records = forward(client, server, back, rule, :plain, <<>>, 0)

    if rule == :count or match?({silent, _} when silent in [:blackhole, :silence], rule),
      do: send(owner, {:fault_proxy, :records, records})

    :gen_tcp.close(server)
    :gen_tcp.close(client)
  end

  # Server to client, unexamined.
  defp pump(from, to) do
    case :gen_tcp.recv(from, 0) do
      {:ok, data} ->
        _ = :gen_tcp.send(to, data)
        pump(from, to)

      {:error, _} ->
        :gen_tcp.shutdown(to, :write)
    end
  end

  # Client to server. The first client packet is MySQL's plain-text request to
  # switch to TLS; everything after it is TLS records.
  defp forward(client, server, back, rule, phase, buffer, records) do
    case take(phase, buffer) do
      {:plain, packet, rest} ->
        :ok = :gen_tcp.send(server, packet)
        forward(client, server, back, rule, :tls, rest, records)

      {:record, type, record, rest} ->
        records = if type == @tls_application_data, do: records + 1, else: records

        case {type == @tls_application_data, rule} do
          {true, {:cut, k, :forward}} when k == records ->
            :ok = :gen_tcp.send(server, record)
            stop(back)
            # Give the server time to act on what it was sent before it sees the connection go.
            Process.sleep(150)
            records

          {true, {:cut, k, :drop}} when k == records ->
            stop(back)
            records

          {true, {:blackhole, k}} when k == records ->
            :ok = :gen_tcp.send(server, record)
            stop(back)
            swallow(client)
            records

          {true, {:silence, k}} when k == records ->
            stop(back)
            swallow(client)
            records

          _ ->
            # The server may already have hung up, as it does after refusing a login.
            case :gen_tcp.send(server, record) do
              :ok -> forward(client, server, back, rule, phase, rest, records)
              {:error, _} -> records
            end
        end

      :more ->
        case :gen_tcp.recv(client, 0) do
          {:ok, data} -> forward(client, server, back, rule, phase, buffer <> data, records)
          {:error, _} -> records
        end
    end
  end

  defp take(:plain, <<size::24-little, _seq, _::binary-size(size), rest::binary>> = buffer),
    do: {:plain, binary_part(buffer, 0, size + 4), rest}

  defp take(:tls, <<type, _version::16, size::16, _::binary-size(size), rest::binary>> = buffer),
    do: {:record, type, binary_part(buffer, 0, size + 5), rest}

  defp take(_, _), do: :more

  defp stop(back) do
    Process.unlink(back)
    Process.exit(back, :kill)
  end

  defp swallow(client) do
    case :gen_tcp.recv(client, 0) do
      {:ok, _} -> swallow(client)
      {:error, _} -> :ok
    end
  end
end
