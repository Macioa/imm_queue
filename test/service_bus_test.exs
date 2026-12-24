defmodule ImmQueue.ServiceBusTest do
  @moduledoc """
  What only Service Bus has: its connection string, its queue names and its own dead letters. The queue's common
  behaviour is in broker_test.exs.
  """
  use ExUnit.Case, async: false

  alias ImmQueue.{Brokers, Config}
  alias ImmQueue.Handlers.ServiceBus.Client

  defmodule Worker do
    @moduledoc false
    def perform(%{payload: %{"test" => test, "do" => outcome}}) do
      test |> String.to_charlist() |> :erlang.list_to_pid() |> send({:ran, outcome})
      if outcome == "fail", do: {:error, :told_to}, else: :ok
    end
  end

  @entry [id: "mails", type: :queue, handler: :service_bus, workers: [Worker]]

  defp put_env(key, value) do
    previous = Application.get_env(:imm_queue, key)
    Application.put_env(:imm_queue, key, value)
    on_exit(fn -> if previous, do: Application.put_env(:imm_queue, key, previous), else: Application.delete_env(:imm_queue, key) end)
  end

  describe "connection string" do
    test "Azure's own: TLS on 5671, and a key that holds =" do
      azure = "Endpoint=sb://bus.servicebus.windows.net/;SharedAccessKeyName=app;SharedAccessKey=ab+c="
      assert Client.parse(azure) == %{host: "bus.servicebus.windows.net", port: 5671, tls?: true, name: "app", key: "ab+c="}
    end

    test "an emulator's: no TLS, on its port or 5672" do
      emulator = &"Endpoint=sb://#{&1};SharedAccessKeyName=app;SharedAccessKey=key;UseDevelopmentEmulator=true;"
      assert %{host: "localhost", port: 5673, tls?: false} = Client.parse(emulator.("localhost:5673"))
      assert %{port: 5672} = Client.parse(emulator.("localhost"))
    end
  end

  test "a queue's name is its id after the prefix, in the characters Service Bus takes" do
    put_env(:service_bus, name_prefix: "staging-")
    [channel] = Config.validate!([Keyword.put(@entry, :id, "my mails")])
    assert Client.queue_name(channel) == "staging-my-mails"
  end

  describe "container app" do
    @describetag :broker
    @describetag :service_bus

    setup do
      Brokers.setup()
      Brokers.reset(service_bus: "mails")
      put_env(:queues_and_streams, [@entry])
      put_env(:process_on, mails: :container_app)
      System.put_env("CONTAINER_APP_NAME", "mails")
      on_exit(fn -> System.delete_env("CONTAINER_APP_NAME") end)
    end

    test "runs its messages, and Service Bus dead-letters one that keeps failing" do
      [mails] = Config.load!()
      Client.put_queue(mails)
      limit_deliveries("mails", 3)
      start_supervised!(ImmQueue)
      message = &%{payload: %{"test" => self() |> :erlang.pid_to_list() |> to_string(), "do" => &1}}

      assert {:ok, _} = ImmQueue.send("mails", message.("ok"))
      assert_receive {:ran, "ok"}, 5_000

      assert {:ok, _} = ImmQueue.send("mails", message.("fail"))
      for _ <- 1..3, do: assert_receive({:ran, "fail"}, 5_000)
      refute_receive {:ran, _}, 1_000
      assert %{waiting: 0, dead: 1} = ImmQueue.Handler.stats(mails)
    end

    # As Terraform sets it
    defp limit_deliveries(queue, count) do
      url = "#{Brokers.env()[:service_bus][:management_url]}/#{queue}"

      body =
        ~s(<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml"><QueueDescription ) <>
          ~s(xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">) <>
          "<MaxDeliveryCount>#{count}</MaxDeliveryCount></QueueDescription></content></entry>"

      assert %{status: 200} = Req.put!(url, headers: [{"if-match", "*"}, {"content-type", "application/xml"}], body: body)
    end
  end
end
