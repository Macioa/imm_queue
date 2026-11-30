# ImmQueue

Declare queues in config. Start simple. Change the config to move to a bigger queue.

## Install

```elixir
# mix.exs
{:imm_queue, github: "Macioa/imm_queue", branch: "master"},
{:imm_queue_dep_manager, github: "Macioa/imm_queue_dep_manager", branch: "master"}
```

[imm_queue_dep_manager](https://github.com/Macioa/imm_queue_dep_manager) fetches only the dependencies your queues use.

## Declare a queue

```elixir
# config/config.exs
config :imm_queue,
  queues_and_streams: [
    [id: "emails", type: :queue, workers: [MyApp.SendEmail]]
  ]
```

```elixir
# application.ex, after the repo
children = ImmQueue.children([MyApp.Repo, ImmQueue, MyAppWeb.Endpoint])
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

## Migrate

Change the entry, run `mix deps.get`, restart. Workers and publishers stay the same.

```elixir
[id: "emails", type: :queue, workers: [MyApp.SendEmail], run_on: :cluster]
[id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: :oban]
[id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: :rabbitmq]
```

## Status

| Handler | Tested |
|---|---|
| `phoenix_pubsub`, `oban`, `rabbitmq` | Yes |
| `sqs` | On elasticmq, not AWS |
| `google_pubsub` | Compiles, never run |
| `kafka` | Never compiled or run |

## More

- [Config options](docs/config.md)
- [Migrating](docs/migrating.md)
- [Connections and handlers](docs/handlers.md)
- [Dependencies](docs/dependencies.md)
- [Telemetry and dashboard](docs/telemetry.md)
- [Development](docs/development.md)
- [For LLMs](llms.txt)
