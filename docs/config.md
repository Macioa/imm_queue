# Config options

```elixir
config :imm_queue, queues_and_streams: [entry, ...]
```

## Entry

| Option | Values | Default |
|---|---|---|
| `id` | Unique string | Required |
| `type` | `:queue`, `:pub_sub`, `:logstream` | Required |
| `workers` | Modules, or worker options | Required, except `pub_sub` |
| `handler` | See below | `phoenix_pubsub`. `logstream`: `kafka` |
| `run_on` | `:server`, `:cluster`, `:dedicated_phoenix` | `:server`. `oban`: `:cluster` |
| `delivery` | See below | |
| `resilience` | See below | |
| `options` | Passed to the handler. See [handlers](handlers.md) | `[]` |
| `events` | Events and handlers of this entry. See below | `[]` |

| Type | Each message goes to | Handlers |
|---|---|---|
| `:queue` | One worker | All but `kafka` |
| `:pub_sub` | Every worker | `phoenix_pubsub`, `rabbitmq`, `google_pubsub` |
| `:logstream` | Every worker, each with its own position | `kafka` |

## run_on

Only for `phoenix_pubsub`. `oban` is always `:cluster`.

| Value | Runs on |
|---|---|
| `:server` | The server that sent it |
| `:cluster` | Any connected server |
| `:dedicated_phoenix` | Only its runners. See [migrating](migrating.md) |

## runner

```elixir
config :imm_queue, runner: [queues: ["emails"], start: [MyApp.Repo]]
```

| Option | Use | Default |
|---|---|---|
| `queues` | `dedicated_phoenix` ids this server runs. Required | |
| `start` | Other children to start | `[]` |

`:server` entries still run on a runner. Other handlers and `:cluster` entries don't start there.

## dedicated_phoenix options

| Option | Use |
|---|---|
| `query` | `{node_name, dns_name}`. Required |
| `interval`, `connect_timeout`, `resolver` | DNSCluster's |
| `dispatcher` | Phoenix.PubSub's |

## Worker options

```elixir
workers: [[module: MyApp.Audit, id: "audit", filter_pattern: ~s(attributes.region = "us")]]
```

| Option | Use | Default |
|---|---|---|
| `module` | Required | |
| `id` | Names the worker's subscription or position | Module name |
| `filter_pattern` | Google filter syntax on headers. `pub_sub`, `logstream`, or `google_pubsub` queues | All messages |
| `start_from` | `:earliest` or `:latest`. `logstream` only | `:latest` |

## delivery

| Option | Values | Default |
|---|---|---|
| `durability` | `:replicated`, `:memory`. `run_on: :cluster` only | `:replicated` |
| `ordering` | `:unordered`, `:partitioned_fifo`, `:global_fifo` | `:unordered` |
| `guarantee` | `:at_least_once`, `:at_most_once`, `:exactly_once` (Google) | `:at_least_once` |
| `max_concurrency` | Integer, or `nil` for no limit | `1` |
| `ttl_seconds` | Integer | None |

`phoenix_pubsub` in memory defaults to `:at_most_once`, with no `ttl_seconds` or `resilience`. Replicated (`run_on: :cluster`) defaults to `:at_least_once` and allows both. `:at_least_once` needs `run_on: :cluster` or `:dedicated_phoenix`: jobs running on a server that goes down run again on another. Waiting jobs are not covered.

## resilience

| Option | Values | Default |
|---|---|---|
| `max_retries` | Integer or `:infinite` | `0`. Google: `:infinite` |
| `backoff` | `nil`, `:fixed`, `:exponential`, `:jitter` | `nil`, immediate |
| `backoff_ms` | Integer | `1_000`. Google: `10_000` |
| `backoff_max_ms` | Integer | `600_000` |
| `dead_letter_id` | `id` of another entry | None |

Invalid config stops startup and names the setting.

## Message

```elixir
ImmQueue.send("emails", %{payload: %{to: "a@b.c"}})
```

| Field | Use |
|---|---|
| `payload` | Required. JSON, so workers get string keys |
| `message_id` | Generated when missing |
| `headers` | Strings |
| `partition_key` | Required with `:partitioned_fifo` |
| `delay_until` | ISO 8601 or `DateTime`. Queues only, not Google |

Returns `{:ok, message_id}` or `{:error, reason}`.

## Worker result

`:ok` and `{:ok, _}` succeed. `{:error, _}`, a raise or an exit fails.

## dashboard

```elixir
config :imm_queue, dashboard: [max_period: :day]
```

| Option | Values | Default |
|---|---|---|
| `max_period` | `:second`, `:minute`, `:hour`, `:six_hours`, `:twelve_hours`, `:day`, `:week`, `:month` | `:hour` |

Counts are kept in memory this far back. Size depends on the number of queues, not on volume.

## events

Top level for every entry, or in an entry for that one. See [telemetry](telemetry.md).

| Option | Values | Default |
|---|---|---|
| `custom` | Event names the app emits | `[]` |
| `handlers` | Modules with `handle_event/3` | `[]` |

## nodes

```elixir
config :imm_queue, nodes: [recover_after_ms: 10_000]
```

| Option | Use | Default |
|---|---|---|
| `recover_after_ms` | Wait before a job runs again after a lost connection. The server may come back with it done | `5_000` |
| `replicas` | Copies of a replicated queue | `3` |
| `form_after_ms` | First start: wait this long for `replicas` servers, then form with fewer | `5_000` |
| `replace_after_ms` | A member down this long is replaced | `30_000` |
| `replica_dir` | Where copies are saved, one folder per node | `.imm_queue/replicas` |
| `remember_ms` | How long finished deliveries are remembered, so they never run twice | `3_600_000` |

## Other settings

| Setting | Use | Default |
|---|---|---|
| `snapshot_path` | Last config, for [change checks](migrating.md) | `.imm_queue/<node>.snapshot` |
| `oban`, `sqs`, `rabbitmq`, `google_pubsub`, `kafka`, `phoenix_pubsub` | [Connections](handlers.md) | |
