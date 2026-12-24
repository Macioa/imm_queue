<p align="center">
  <img src="docs/images/imm_queue.webp" alt="imm queue: boxes on a conveyor belt passing through a scanner" width="100%" />
</p>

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

## Config options

Pick a handler, then open the group you need. ● default, ✓ allowed, – not available. Defaults in brackets.

| `handler` | `:queue` | `:pub_sub` | `:logstream` | Runs on |
|---|:-:|:-:|:-:|---|
| ● `:phoenix_pubsub` | ✓ | ✓ | – | Your servers, in memory or replicated |
| `:oban` | ✓ | – | – | Your database |
| `:sqs` | ✓ | – | – | AWS |
| `:rabbitmq` | ✓ | ✓ | – | RabbitMQ |
| `:google_pubsub` | ✓ | ✓ | – | Google Cloud |
| `:service_bus` | ✓ | – | – | Azure |
| `:kafka` | – | – | ● | Kafka |

In the tables below, `phoenix_pubsub` is split in two: **replicated** is `run_on: :cluster`, **memory** is everything else.

### Per entry

<details>
<summary><b>Entry</b> &nbsp; <code>id</code> <code>type</code> <code>workers</code> <code>handler</code> <code>options</code></summary>

| Option | Values |
|---|---|
| `id` | Unique string. Required |
| `type` | `:queue` one worker gets each message, `:pub_sub` every worker, `:logstream` every worker at its own position. Required |
| `workers` | Modules or worker options. Required, except on `:pub_sub` |
| `handler` | See above |
| `options` | See handler options |

</details>

<details>
<summary><b>Where it runs</b> &nbsp; <code>run_on</code> <code>process_on</code></summary>

| | `phoenix_pubsub` | `oban` | `sqs` | `rabbitmq` | `google_pubsub` | `service_bus` | `kafka` |
|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| `run_on: :server` | ● | – | – | – | – | – | – |
| `run_on: :cluster` | ✓ | ● | – | – | – | – | – |
| `run_on: :dedicated_phoenix` | ✓ | – | – | – | – | – | – |
| `process_on: :server` | ● | ● | ● | ● | ● | ● | ● |
| `process_on: :lambda` | – | – | ✓ | – | – | – | – |
| `process_on: :cloud_run` | – | – | – | – | ✓ | – | – |
| `process_on: :container_app` | – | – | – | – | – | ✓ | – |

`process_on` is set outside the entry, per environment: `config :imm_queue, process_on: [orders: :lambda]`.

</details>

<details>
<summary><b>Workers</b> &nbsp; <code>module</code> <code>id</code> <code>filter_pattern</code> <code>start_from</code></summary>

Set in `workers: [[...]]`.

| | `phoenix_pubsub` | `oban` | `sqs` | `rabbitmq` | `google_pubsub` | `service_bus` | `kafka` |
|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| `module` (required) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `id` (module name) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `filter_pattern` (all) | `:pub_sub` | – | – | `:pub_sub` | ✓ | – | ✓ |
| `start_from: :latest` | – | – | – | – | – | – | ● |
| `start_from: :earliest` | – | – | – | – | – | – | ✓ |

</details>

<details>
<summary><b>Delivery</b> &nbsp; <code>ordering</code> <code>guarantee</code> <code>durability</code> <code>max_concurrency</code> <code>ttl_seconds</code></summary>

Set in `delivery: [...]`.

| | memory | replicated | `oban` | `sqs` | `rabbitmq` | `google_pubsub` | `service_bus` | `kafka` |
|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| `ordering: :unordered` | ● | ● | ● | ● | ● | ● | ● | ● |
| `ordering: :partitioned_fifo` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `ordering: :global_fifo` | ✓ | ✓ | ✓ | ✓ | ✓ | – | ✓ | ✓ |
| `guarantee: :at_most_once` | ● | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `guarantee: :at_least_once` | not on `:server` | ● | ● | ● | ● | ● | ● | ● |
| `guarantee: :exactly_once` | – | – | – | – | – | ✓ | – | – |
| `durability: :replicated` | – | ● | – | – | – | – | – | – |
| `durability: :memory` | `:cluster` | – | – | – | – | – | – | – |
| `max_concurrency` (1) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `ttl_seconds` (none) | – | ✓ | ✓ | ✓ | ✓ | 600 to 2678400 | ✓ | ✓ |

- `max_concurrency: nil` sets no limit. With `:global_fifo` it is always 1.
- `run_on: :cluster` with `durability: :memory` follows the memory column.

</details>

<details>
<summary><b>Resilience</b> &nbsp; <code>max_retries</code> <code>backoff</code> <code>backoff_ms</code> <code>backoff_max_ms</code> <code>dead_letter_id</code></summary>

Set in `resilience: [...]`.

| | memory | replicated | `oban` | `sqs` | `rabbitmq` | `google_pubsub` | `service_bus` | `kafka` |
|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| `max_retries` | – | ✓ (0) | ✓ (0) | ✓ (0) | ✓ (0) | 4 to 99 (`:infinite`) | ✓ (0) | ✓ (0) |
| `backoff: nil` | – | ● | ● | ● | ● | ● | ● | ● |
| `backoff: :fixed` | – | ✓ | ✓ | ✓ | ✓ | – | ✓ | ✓ |
| `backoff: :exponential` | – | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `backoff: :jitter` | – | ✓ | ✓ | ✓ | ✓ | – | ✓ | ✓ |
| `backoff_ms` | – | ✓ (1_000) | ✓ (1_000) | ✓ (1_000) | ✓ (1_000) | ✓ (10_000) | ✓ (1_000) | ✓ (1_000) |
| `backoff_max_ms` (600_000) | – | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `dead_letter_id` (none) | – | ✓ | ✓ | ✓ | ✓ | with `max_retries` | ✓ | ✓ |

- Not allowed with `guarantee: :at_most_once`.
- `backoff` needs `max_retries`, except on `google_pubsub`. `backoff_max_ms` is not for `:fixed`.
- With `process_on` set to a function, `max_retries` defaults to `:infinite`: the cloud's own policy decides.
- A `service_bus` retry waits at most 4 minutes.
- `max_retries: :infinite` is allowed wherever `max_retries` is, but not with a `dead_letter_id`.

</details>

<details>
<summary><b>Handler options</b> &nbsp; <code>repo</code> <code>connection</code> <code>project</code> <code>hosts</code> ...</summary>

| `handler` | Connect | Tune |
|---|---|---|
| `phoenix_pubsub` | | `dispatcher` |
| with `:dedicated_phoenix` | `query` (required) | `interval` `connect_timeout` `resolver` |
| `oban` | `repo` (first Ecto repo) | `migrate` (true) |
| `sqs` | `config` `endpoint` | `name_prefix` `broadway` |
| `rabbitmq` | `connection` | `partitions` (8) `arguments` `declare` `policy` `broadway` |
| `google_pubsub` | `project` (required) `goth` (metadata server) `token_generator` `base_url` | `name_prefix` `topic_settings` `subscription_settings` `broadway` |
| `service_bus` | `connection_string` (required) `management_url` | `name_prefix` `broadway` |
| `kafka` | `hosts` (`localhost: 9092`) `client_config` | `num_partitions` (12) `replication_factor` (1) `topic_config` `broadway` |

Set them for all entries with `config :imm_queue, sqs: [...]`, or in an entry's `options` to override. Any option not listed passes through to the handler's library, except on `service_bus`.

</details>

### App-wide

<details>
<summary><b>Events</b> &nbsp; <code>custom</code> <code>handlers</code></summary>

| `events: [...]` | Default | Use |
|---|---|---|
| `custom` | `[]` | Event names the app may emit |
| `handlers` | `[]` | Modules with `handle_event/3` |

Also allowed in an entry, for that entry only.

</details>

<details>
<summary><b>Servers</b> &nbsp; <code>runner</code> <code>nodes</code></summary>

| Option | Default | Use |
|---|---|---|
| **`runner: [...]`** | | |
| `queues` | Required | `:dedicated_phoenix` entries this server runs |
| `start` | `[]` | Other children to start |
| **`nodes: [...]`** | | |
| `replicas` | `3` | Copies of a replicated queue |
| `replica_dir` | `.imm_queue/replicas` | Keep across deploys |
| `form_after_ms` | `5_000` | First start: wait for all replicas, then form with fewer |
| `replace_after_ms` | `30_000` | Replace a member down this long |
| `recover_after_ms` | `5_000` | Wait before rerunning a lost server's job |
| `remember_ms` | `3_600_000` | Finished deliveries never rerun within this |

</details>

<details>
<summary><b>Dashboard and change checks</b> &nbsp; <code>max_period</code> <code>snapshot_path</code></summary>

| Option | Default | Use |
|---|---|---|
| `dashboard: [max_period: ...]` | `:hour` | How far back counts are kept: `:second` `:minute` `:hour` `:six_hours` `:twelve_hours` `:day` `:week` `:month` |
| `snapshot_path` | `.imm_queue/<node>.snapshot` | Last config, for change checks |

</details>
