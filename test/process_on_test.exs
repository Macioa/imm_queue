defmodule ImmQueue.ProcessOnTest do
  use ExUnit.Case, async: false

  import Plug.Conn
  import Plug.Test

  alias ImmQueue.{Channel, Config, Invoker, Message}

  defmodule Worker do
    @moduledoc "Payload `do`: ok, fail or raise."
    def perform(%{payload: %{"do" => "fail"}}), do: {:error, :told_to}
    def perform(%{payload: %{"do" => "raise"}}), do: raise("told to")
    def perform(_message), do: :ok
  end

  # A Lambda Runtime API: hands out the queued events, reports each answer to the test
  defmodule FakeRuntimeApi do
    @moduledoc false
    use Plug.Router

    plug(:match)
    plug(:dispatch)

    get "/2018-06-01/runtime/invocation/next" do
      case Agent.get_and_update(__MODULE__, fn
             {[event | rest], test} -> {event, {rest, test}}
             state -> {nil, state}
           end) do
        nil ->
          Process.sleep(:infinity)

        {id, event} ->
          conn |> put_resp_header("lambda-runtime-aws-request-id", id) |> send_resp(200, JSON.encode!(event))
      end
    end

    post "/2018-06-01/runtime/invocation/:id/:kind" do
      {:ok, body, conn} = read_body(conn)
      send(Agent.get(__MODULE__, &elem(&1, 1)), {:lambda, kind, id, JSON.decode!(body)})
      send_resp(conn, 202, "")
    end
  end

  @orders [id: "orders", type: :queue, handler: :sqs, workers: [Worker], resilience: [max_retries: 2, backoff: :fixed, backoff_ms: 5]]
  @events [id: "events", type: :queue, handler: :google_pubsub, workers: [Worker]]
  @mails [id: "mails", type: :queue, handler: :service_bus, workers: [Worker]]
  @local [id: "local", type: :queue, workers: [Worker]]

  defp load(process_on, entries \\ [@orders, @events, @local]) do
    previous = :persistent_term.get(Config, %{})
    channels = entries |> Config.validate!() |> Config.put_process_on!(process_on)
    :persistent_term.put(Config, Map.new(channels, &{&1.id, &1}))
    on_exit(fn -> :persistent_term.put(Config, previous) end)
    channels
  end

  defp body(id, payload) do
    {:ok, message} = Message.new(Config.fetch!(id), %{payload: payload})
    Message.encode(message)
  end

  defp record(id, payload, receive_count \\ 1),
    do: %{
      "messageId" => "m-#{System.unique_integer([:positive])}",
      "body" => body(id, payload),
      "attributes" => %{"ApproximateReceiveCount" => to_string(receive_count)},
      "eventSourceARN" => "arn:aws:sqs:us-east-1:123:#{id}"
    }

  defp envelope(id, payload, attempt \\ nil),
    do:
      %{
        "message" => %{"data" => Base.encode64(body(id, payload)), "messageId" => "1", "publishTime" => "2026-12-11T00:00:00Z"},
        "subscription" => "projects/p/subscriptions/#{id}"
      }
      |> Map.merge(if(attempt, do: %{"deliveryAttempt" => attempt}, else: %{}))

  describe "config" do
    test "unlisted queues run on the server" do
      assert Enum.map(load([]), &Channel.process_on/1) == [:server, :server, :server]
      refute Enum.any?(load([]), &Channel.function?/1)
    end

    test "lambda on sqs and cloud_run on google_pubsub" do
      [orders, events, local] = load(orders: :lambda, events: :cloud_run)
      assert {orders.process_on, events.process_on, local.process_on} == {:lambda, :cloud_run, :server}
      assert Channel.function?(orders)
      assert [{"orders", %{id: "orders"}, [_]}] = Invoker.consumers(:lambda)
      env = %{"AWS_LAMBDA_RUNTIME_API" => "127.0.0.1:9001", "K_SERVICE" => "events"}
      assert ImmQueue.function_platforms([orders, events, local], env) == [:lambda, :cloud_run]
      assert ImmQueue.function_platforms([orders, events, local], %{"K_SERVICE" => "events"}) == [:cloud_run]
      assert ImmQueue.function_platforms([orders, events, local], %{}) == []
    end

    test "container_app on service_bus" do
      [mails] = load([mails: :container_app], [@mails])
      assert Channel.function?(mails)
      assert mails.resilience.max_retries == :infinite
      assert ImmQueue.function_platforms([mails], %{"CONTAINER_APP_NAME" => "mails"}) == [:container_app]
      assert ImmQueue.function_platforms([mails], %{}) == []
      assert_raise ArgumentError, ~r/container_app needs handler: :service_bus/, fn -> load(orders: :container_app) end
    end

    test "server is accepted explicitly" do
      assert [%{process_on: :server} | _] = load(orders: :server)
    end

    test "each service needs its handler" do
      assert_raise ArgumentError, ~r/lambda needs handler: :sqs/, fn -> load(events: :lambda) end
      assert_raise ArgumentError, ~r/cloud_run needs handler: :google_pubsub/, fn -> load(orders: :cloud_run) end
      assert_raise ArgumentError, ~r/lambda needs handler: :sqs/, fn -> load(local: :lambda) end
    end

    test "unknown ids and values raise" do
      assert_raise ArgumentError, ~r/names no channel/, fn -> load(nope: :lambda) end
      assert_raise ArgumentError, ~r/must be one of/, fn -> load(orders: :fargate) end
    end

    test "process_on is read from the app env" do
      Application.put_env(:imm_queue, :process_on, orders: :lambda)
      on_exit(fn -> Application.delete_env(:imm_queue, :process_on) end)
      assert Config.process_on() == [orders: :lambda]
    end

    test "a function channel starts only what publishing needs" do
      [orders, events, _local] = load(orders: :lambda, events: :cloud_run)
      [mails] = load([mails: :container_app], [@mails])
      assert [%{id: {ImmQueue.Handlers.ServiceBus.Publisher, "mails"}}] = ImmQueue.Handler.specs(mails)
      assert ImmQueue.Handler.specs(orders) == []
      assert [%{id: {Finch, "events"}}] = ImmQueue.Handler.specs(events)
    end
  end

  describe "decode_event" do
    test "sqs record: attempt from ApproximateReceiveCount" do
      load(orders: :lambda)
      {message, attempt} = ImmQueue.Handlers.SQS.Event.decode_event(record("orders", %{"a" => 1}, 3))
      assert {message.payload, attempt} == {%{"a" => 1}, 3}
    end

    test "push envelope: attempt from deliveryAttempt, 1 without it" do
      load(events: :cloud_run)
      {message, attempt} = ImmQueue.Handlers.GooglePubSub.Event.decode_event(envelope("events", %{"b" => 2}, 4))
      assert {message.payload, attempt, message.published_at} == {%{"b" => 2}, 4, DateTime.to_unix(~U[2026-12-11 00:00:00Z], :millisecond)}
      assert {_, 1} = ImmQueue.Handlers.GooglePubSub.Event.decode_event(envelope("events", %{}))
    end
  end

  describe "invoker" do
    test "lambda: retries are listed in batchItemFailures, done and failed are not" do
      load(orders: :lambda)

      [ok, retry, failed] = [
        record("orders", %{"do" => "ok"}),
        record("orders", %{"do" => "fail"}),
        record("orders", %{"do" => "raise"}, 3)
      ]

      assert Invoker.run(%{"Records" => [ok, retry, failed]}, :lambda) == %{
               "batchItemFailures" => [%{"itemIdentifier" => retry["messageId"]}]
             }
    end

    test "lambda: a dead-letter queue is left to the redrive policy" do
      load([orders: :lambda], [
        Keyword.put(@orders, :resilience, max_retries: 1, dead_letter_id: "dead"),
        [id: "dead", type: :queue, handler: :sqs, workers: [Worker]]
      ])

      last = record("orders", %{"do" => "fail"}, 2)
      assert Invoker.run(%{"Records" => [last]}, :lambda) == %{"batchItemFailures" => [%{"itemIdentifier" => last["messageId"]}]}
    end

    test "lambda: without max_retries the redrive policy decides" do
      load([orders: :lambda], [Keyword.delete(@orders, :resilience)])
      late = record("orders", %{"do" => "fail"}, 9)
      assert Invoker.run(%{"Records" => [late]}, :lambda) == %{"batchItemFailures" => [%{"itemIdentifier" => late["messageId"]}]}
    end

    test "max_retries: 0 still drops, and a server keeps its default" do
      load([orders: :lambda], [Keyword.put(@orders, :resilience, max_retries: 0)])
      assert Invoker.run(%{"Records" => [record("orders", %{"do" => "fail"})]}, :lambda) == %{"batchItemFailures" => []}
      assert [%{resilience: %{max_retries: 0}}] = load([], [Keyword.delete(@orders, :resilience)])
    end

    test "events are routed by the prefixed name" do
      for handler <- [:sqs, :google_pubsub] do
        Application.put_env(:imm_queue, handler, name_prefix: "staging-")
        on_exit(fn -> Application.delete_env(:imm_queue, handler) end)
      end

      two = fn entry -> [entry, Keyword.put(entry, :id, "other")] end
      load([orders: :lambda, other: :lambda], two.(@orders))
      assert ImmQueue.Handlers.SQS.Event.queue_name(Config.fetch!("orders")) == "staging-orders"
      ok = Map.put(record("orders", %{"do" => "ok"}), "eventSourceARN", "arn:aws:sqs:us-east-1:123:staging-orders")
      assert Invoker.run(%{"Records" => [ok]}, :lambda) == %{"batchItemFailures" => []}

      load([events: :cloud_run, other: :cloud_run], two.(@events))
      pushed = Map.put(envelope("events", %{"do" => "ok"}), "subscription", "projects/p/subscriptions/staging-events")
      assert Invoker.run(pushed, :cloud_run) == 204
      assert Invoker.run(envelope("events", %{"do" => "ok"}), :cloud_run) == 503
    end

    test "cloud run: 204 when settled, 503 to run again" do
      load(events: :cloud_run)
      assert Invoker.run(envelope("events", %{"do" => "ok"}), :cloud_run) == 204
      assert Invoker.run(envelope("events", %{"do" => "fail"}), :cloud_run) == 503
    end
  end

  describe "cloud run endpoint" do
    setup do
      load(events: :cloud_run)
      :ok
    end

    defp push(payload),
      do: conn(:post, "/", JSON.encode!(payload)) |> put_req_header("content-type", "application/json") |> ImmQueue.Function.Http.call([])

    test "POST / runs the push" do
      assert push(envelope("events", %{"do" => "ok"})).status == 204
      assert push(envelope("events", %{"do" => "raise"})).status == 503
    end

    test "GET /healthz" do
      conn = ImmQueue.Function.Http.call(conn(:get, "/healthz"), [])
      assert {conn.status, conn.resp_body} == {200, "ok"}
      assert ImmQueue.Function.Http.call(conn(:get, "/x"), []).status == 404
    end

    test "serves on PORT through Bandit" do
      pid = start_supervised!(ImmQueue.Function.Http.child_spec(port: 0))
      {:ok, {_ip, port}} = ThousandIsland.listener_info(pid)
      assert %{status: 200} = Req.get!("http://127.0.0.1:#{port}/healthz", retry: false)
    end
  end

  describe "lambda runtime" do
    test "a fake Runtime API drives the loop: success, retry and failure" do
      load(orders: :lambda)
      [ok, retry] = [record("orders", %{"do" => "ok"}), record("orders", %{"do" => "fail"})]
      events = [{"r1", %{"Records" => [ok]}}, {"r2", %{"Records" => [ok, retry]}}, {"r3", %{"not" => "sqs"}}]
      test = self()
      start_supervised!(%{id: FakeRuntimeApi, start: {Agent, :start_link, [fn -> {events, test} end, [name: FakeRuntimeApi]]}})

      api =
        start_supervised!(
          {Bandit, plug: FakeRuntimeApi, port: 0, ip: :loopback, startup_log: false, thousand_island_options: [shutdown_timeout: 100]}
        )

      {:ok, {_ip, port}} = ThousandIsland.listener_info(api)
      start_supervised!({ImmQueue.Function.Lambda, api: "127.0.0.1:#{port}"})

      assert_receive {:lambda, "response", "r1", %{"batchItemFailures" => []}}, 5_000
      assert_receive {:lambda, "response", "r2", %{"batchItemFailures" => [%{"itemIdentifier" => id}]}}, 5_000
      assert id == retry["messageId"]
      assert_receive {:lambda, "error", "r3", %{"errorType" => "ArgumentError"}}, 5_000
    end
  end
end
