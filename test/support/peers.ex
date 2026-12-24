defmodule ImmQueue.Peers do
  @moduledoc "A second node running the same config."

  def start do
    {:ok, peer, node} =
      :peer.start_link(%{
        name: :"imm_peer_#{System.unique_integer([:positive])}",
        host: ~c"127.0.0.1",
        longnames: true,
        args: [~c"-pa" | :code.get_path()]
      })

    # The amqp10_client loaded here, which Brokers changes
    true = :erpc.call(node, :code, :add_patha, [:amqp10_client_session |> :code.which() |> :filename.dirname()])
    {:ok, _} = :erpc.call(node, Application, :ensure_all_started, [:logger])
    {peer, node}
  end

  def boot(node, entries, extra \\ []) do
    # The same node settings as here, unless given
    extra = Keyword.put_new(extra, :nodes, Application.get_env(:imm_queue, :nodes, []))

    :erpc.call(node, fn ->
      for app <- [:telemetry, :phoenix_pubsub, :imm_queue], do: {:ok, _} = Application.ensure_all_started(app)
      if extra[:oban], do: ImmQueue.Brokers.start_repo()
      for {key, value} <- extra, do: Application.put_env(:imm_queue, key, value)
      Application.put_env(:imm_queue, :queues_and_streams, entries)
      Application.put_env(:imm_queue, :snapshot_path, ImmQueue.Harness.snapshot())
      {:ok, pid} = ImmQueue.start_link()
      Process.unlink(pid)
      :ok
    end)

    # Bounded: it can wait a long time while connections come and go
    Task.await(Task.async(fn -> :global.sync() end), 5_000)
    Process.sleep(500)
  catch
    :exit, _ -> :ok
  end
end
