# ImmQueue

Queues, pub-subs and logstreams defined in config. Start simple, move to a broker by changing config.

## Start

```elixir
# config/config.exs
config :imm_queue,
  queues_and_streams: [
    [id: "emails", type: :queue, workers: [MyApp.SendEmail]]
  ]

# application.ex, after the repo
children = [MyApp.Repo, ImmQueue]

# a worker
defmodule MyApp.SendEmail do
  @behaviour ImmQueue.Worker
  def perform(message), do: MyApp.Mailer.send(message.payload["to"])
end

# anywhere
ImmQueue.publish("emails", %{payload: %{to: "a@b.c"}})
```

```elixir
# mix.exs
{:imm_queue, "~> 0.1"},
{:imm_queue_dep_manager, github: "..."}
```

## Migrate

Change the entry, run `mix deps.get`, restart. Workers and publishers stay the same.

```elixir
[id: "emails", type: :queue, workers: [MyApp.SendEmail], run_on: :cluster]
[id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: :oban, resilience: [max_retries: 5]]
[id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: :rabbitmq]
```

Connections are set once per handler, and `options` on an entry overrides them:

```elixir
config :imm_queue, oban: [repo: MyApp.Repo] # default: the app's Ecto repo
config :imm_queue, rabbitmq: [connection: "amqp://..."]
config :imm_queue, sqs: [config: [region: "us-east-1"]]
config :imm_queue, kafka: [hosts: [localhost: 9092]]
config :imm_queue, google_pubsub: [project: "my-project", goth: MyApp.Goth]
```

## Good to know

- Payloads are JSON on every handler, so keys reach workers as strings.
- Handler dependencies are optional. `imm_queue_dep_manager` adds the ones the config uses, and the rest of the modules are left out. Use both together. The config must be compile-time (`config.exs`).
- The last config is kept in `.imm_queue/` (`snapshot_path:`) to block or warn about unsafe changes. Keep it across deploys.
- Ordered retries on RabbitMQ and Kafka wait in place. RabbitMQ's `consumer_timeout` (30 minutes) limits the total wait.
- Ordered RabbitMQ queues use a single active consumer, so one node does the work and others stand by.
- SQS hides a message for 60 seconds while it runs. Raise `options: [visibility_timeout: ...]` for slower workers.
- `max_concurrency` holds across connected nodes, not across separate clusters.
- Google counts a killed worker as an attempt, and its backlog shows "not available".
- Events come from ImmQueue's own runner, not translated from Broadway or Oban, so in-place retries are counted.

## Test

`mix test` runs everything that needs no broker. `mix test --include broker` needs Postgres on 55432, RabbitMQ on 55672
and elasticmq on 59324. Both need `MIX_ENV=test` and `IMM_QUEUE_WITHOUT=kafka` where Kafka's C code can't be built.
`sample/migrate.exs` walks a project through the queue migrations.
