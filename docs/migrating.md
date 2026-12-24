# Migrating

1. Drain waiting messages if the handler changes. They are not moved.
2. Change the entry. Keep `id` and `type`.
3. `mix deps.get`
4. Recompile and restart.

## Path

| Step | Change |
|---|---|
| On the server | `[id: "emails", type: :queue, workers: [MyApp.SendEmail]]` |
| Any server, copied to 3 | Add `run_on: :cluster` |
| Any server, in memory | Also `delivery: [durability: :memory]` |
| Dedicated server | Add `run_on: :dedicated_phoenix` and `options: [query: ...]` |
| Durable, in your database | `handler: :oban` |
| External | `handler: :sqs`, `:rabbitmq`, `:google_pubsub` or `:service_bus` |

A `queue` or `pub_sub` can't become a Kafka `logstream`. `type` is fixed.

## Dedicated server

Same code, two builds. Only config differs.

Both:

```elixir
[
  id: "emails",
  type: :queue,
  workers: [MyApp.SendEmail],
  run_on: :dedicated_phoenix,
  options: [query: {"runner", "localhost"}]
]
```

Runner only:

```elixir
config :imm_queue, runner: [queues: ["emails"], start: [MyApp.Repo]]
```

- `"runner"`: the runner's node name before the `@`. `"localhost"`: its DNS name.
- `ImmQueue.children/1` in `application.ex` starts only `ImmQueue` and `start` on the runner.
- Without `runner` config, a server runs the queue if its node name matches `query`.

Environment:

```
RELEASE_DISTRIBUTION=name
RELEASE_COOKIE=...             # same on both
RELEASE_NODE=runner@<ip>       # main@<ip> on the main server
```

If no runner is connected, `send` still returns `{:ok, id}` and the message is lost. Use `oban` or a broker to keep messages.

## Change checks

ImmQueue compares the config with the last one the server started with. Keep `.imm_queue/` across deploys.

| Result | Examples |
|---|---|
| Refuses to start | `type`. `ordering` on SQS, Google or Service Bus. RabbitMQ queue arguments |
| Logs a warning | `handler`, `id`, worker ids |
| Applies silently | `run_on`, `max_concurrency`, backoff |
