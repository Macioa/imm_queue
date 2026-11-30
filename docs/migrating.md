# Migrating

1. Drain waiting messages if the handler changes. They are not moved.
2. Change the entry. Keep `id` and `type`.
3. `mix deps.get`
4. Recompile and restart.

## Path

| Step | Change |
|---|---|
| On the server | `[id: "emails", type: :queue, workers: [MyApp.SendEmail]]` |
| Any server | Add `run_on: :cluster` |
| Dedicated server | Add `run_on: :dedicated_phoenix` and `options: [query: ...]` |
| Durable, in your database | `handler: :oban` |
| External | `handler: :sqs`, `:rabbitmq` or `:google_pubsub` |

A `queue` or `pub_sub` can't become a Kafka `logstream`. `type` is fixed.

## Dedicated server

Use the same entry on both servers:

```elixir
[
  id: "emails",
  type: :queue,
  workers: [MyApp.SendEmail],
  run_on: :dedicated_phoenix,
  options: [query: {"handler", "handler.internal"}]
]
```

- `"handler"`: node name before the `@`. Servers with this name run the queue. Others only send.
- `"handler.internal"`: their DNS name.
- The worker's code is only needed on the handler.
- The handler app needs `children = [ImmQueue]`.

Environment:

```
RELEASE_DISTRIBUTION=name
RELEASE_COOKIE=...              # same on both
RELEASE_NODE=handler@<ip>       # main@<ip> on the main server
```

If no handler is connected, `publish` still returns `{:ok, id}` and the message is lost. Use `oban` or a broker to keep messages.

## Change checks

ImmQueue compares the config with the last one the server started with. Keep `.imm_queue/` across deploys.

| Result | Examples |
|---|---|
| Refuses to start | `type`. `ordering` on SQS or Google. RabbitMQ queue arguments |
| Logs a warning | `handler`, `id`, worker ids |
| Applies silently | `run_on`, `max_concurrency`, backoff |
