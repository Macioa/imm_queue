# Changelog

## 1.0.1

- Kafka: a consumer group's first start no longer crashes with `:badarg` in `join_group`.

## 1.0.0

- RabbitMQ: changing `dead_letter_id` no longer refuses to start.
- Oban: changing `max_retries` no longer logs a false warning.
- RabbitMQ: changing app-wide `partitions`, `arguments` or `declare` refuses to start, as it did for one entry's `options`.
- Files are grouped by function. Module names and config options stay the same.
- README: all config options in one place.

## 0.0.4

- `handler: :service_bus`: Azure Service Bus queues over AMQP 1.0, with retries, backoff, dead letters, ordering
  (sessions), delayed messages, `name_prefix` and the dashboard's backlog. Optional dependency: `amqp10_client`.
- `process_on: [<queue id>: :container_app]`: the queue's workers run as an Azure Container App that starts when
  messages wait. Service Bus dead-letters what keeps failing.

## 0.0.3

- `name_prefix` for `sqs` and `google_pubsub`: every queue, topic and subscription name starts with it, so several
  environments fit in one account. Queue ids stay the same in code.
- On a function (`process_on`), a queue without `max_retries` gives every failed message back, so the redrive or
  dead-letter policy decides. Before, SQS lost it after one try.

## 0.0.2

- `config :imm_queue, process_on: [<queue id>: :server | :lambda | :cloud_run]`, per environment. A queue moves to
  AWS Lambda (`handler: :sqs`) or GCP Cloud Run (`handler: :google_pubsub`) with this one line; the worker, the
  queue entry and the release command stay the same. Unlisted queues run on `:server`.
- `ImmQueue.Channel.process_on/1` and `function?/1`. Servers start no consumers for function queues and still publish.
- `ImmQueue.Invoker.run/2`: a platform event through `ImmQueue.Runner` to the platform's response
  (Lambda `batchItemFailures`, Cloud Run 204 or 503).
- `ImmQueue.Handlers.SQS.Event.decode_event/1` and `ImmQueue.Handlers.GooglePubSub.Event.decode_event/1`.
- `ImmQueue.Function.Lambda` (Runtime API loop) and `ImmQueue.Function.Http` (push endpoint and `/healthz`).
  Optional dependencies: `req`, `bandit`, `plug`.
- A function release boots a slim tree: no change check, `:pg`, nodes, ledger, stats or consumers. Failures are logged.
- Off the server: no cluster-wide limiter and no library dead-letter republish (the broker's redrive handles it).
- SQS and Pub/Sub compile without Broadway when no queue on them runs on a server: publishing needs only
  `req` and `aws_credentials`, or `goth`. `ImmQueue.Compiled.packages/1` names the optional packages a release needs.
- Google Pub/Sub without `goth` takes its token from the metadata server.

## 0.0.1

- First release.
