# ImmQueue

A utility to simplify configuration and management of queues, pub-sub, and logstreams.

- Easy setup for new on-server queues.
- Unified declarations and message packets for multiple queue systems.
- No code migrations from on-server queues, to dedicated queue servers, to cloud queueing systems.
- Lazy loaded dependencies to keep compiled output minimized.

```elixir
config :imm_queue,
  queues_and_streams: [
    [id: "emails", type: :queue, workers: [MyApp.SendEmail]], # on-server queue
    [id: "videos", type: :queue, workers: [MyApp.Encode], run_on: :cluster], # copied to 3 of your servers
    [id: "images", type: :queue, workers: [MyApp.ResizeImage], run_on: :dedicated_phoenix, options: [query: {"runner", "runner.internal"}]], # external dedicated server queue
    [id: "reports", type: :queue, workers: [MyApp.BuildReport], handler: :oban], # database queue (Oban)
    [id: "payments", type: :queue, workers: [MyApp.ChargeCard], handler: :sqs, resilience: [max_retries: 5]], # external SQS queue
    [id: "user_created", type: :pub_sub, workers: [MyApp.Welcome, MyApp.Audit]], # on-server pub-sub
    [id: "order_placed", type: :pub_sub, workers: [MyApp.Invoice, MyApp.Ship], handler: :rabbitmq], # external RabbitMQ pub-sub
    [id: "price_changed", type: :pub_sub, workers: [MyApp.Reprice], handler: :google_pubsub], # external Google pub-sub
    [id: "orders", type: :logstream, workers: [MyApp.Order, [module: MyApp.Replay, start_from: :earliest]], handler: :kafka] # external Kafka logstream
  ]
```

## Declare and migrate

### Declare a queue

```elixir
# config/config.exs
config :imm_queue,
  queues_and_streams: [
    [id: "emails", type: :queue, workers: [MyApp.SendEmail]]
  ]
```

```elixir
defmodule MyApp.SendEmail do
  @behaviour ImmQueue.Worker

  @impl true
  def perform(message), do: MyApp.Mailer.send(message.payload["to"])
end
```

```elixir
ImmQueue.send("emails", %{payload: %{to: "a@b.c"}})
```

### Migrate

Change the entry, run `mix deps.get`, restart. Workers and publishers stay the same.

Any connected server, jobs copied to 3 of them

```diff
- [id: "emails", type: :queue, workers: [MyApp.SendEmail]]
+ [id: "emails", type: :queue, workers: [MyApp.SendEmail], run_on: :cluster]
```

Database queue (Oban)

```diff
- [id: "emails", type: :queue, workers: [MyApp.SendEmail]]
+ [id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: :oban]
```

External RabbitMQ queue

```diff
- [id: "emails", type: :queue, workers: [MyApp.SendEmail]]
+ [id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: :rabbitmq]
```

## More

- [Install](docs/install.md)
- [Status](docs/status.md)
- [Config options](docs/config.md)
- [Migrating](docs/migrating.md)
- [Connections and handlers](docs/handlers.md)
- [Dependencies](docs/dependencies.md)
- [Telemetry and dashboard](docs/telemetry.md)
- [Development](docs/development.md)
- [For LLMs](llms.txt)
