# Connections and handlers

Set a connection once per handler. An entry's `options` override it. Other `options` pass through to the handler.

```elixir
config :imm_queue, oban: [repo: MyApp.Repo]
config :imm_queue, rabbitmq: [connection: "amqp://localhost"]
config :imm_queue, sqs: [config: [region: "us-east-1"]]
config :imm_queue, kafka: [hosts: [localhost: 9092]]
config :imm_queue, google_pubsub: [project: "my-project", goth: MyApp.Goth]
config :imm_queue, service_bus: [connection_string: "Endpoint=sb://my-bus.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=..."]
```

| Handler | Runs on | Own options | Know |
|---|---|---|---|
| `phoenix_pubsub` | Phoenix.PubSub, and Ra for `run_on: :cluster` | `dispatcher`. Dedicated: DNSCluster's `query`, `interval`, `connect_timeout`, `resolver` | In memory, or copied to several servers with `run_on: :cluster` |
| `oban` | Oban | `repo` (default: first Ecto repo), `migrate: false` | Creates its table at startup |
| `sqs` | BroadwaySQS | `endpoint` | Ordered queues are FIFO. A message hides for 60 s while it runs: raise `visibility_timeout` for slow workers |
| `rabbitmq` | BroadwayRabbitMQ | `connection`, `partitions`, `arguments`, `declare`, `policy` | Ordered queues run on one server, others stand by. Ordered retries wait in place |
| `google_pubsub` | BroadwayCloudPubSub | `project`, `goth`, `token_generator`, `base_url`, `topic_settings`, `subscription_settings` | Retries and dead letters are Google's own |
| `service_bus` | Broadway, over `amqp10_client` | `management_url` (for an emulator) | Queues only. Creating queues and the backlog need the Manage right. Ordered queues use sessions. A message is locked for 5 minutes, so a worker must finish within that. A retry waits at most 4 minutes |
| `kafka` | BroadwayKafka | `hosts`, `client_config`, `num_partitions`, `replication_factor`, `topic_config` | Needs `cmake` and a C compiler. Retries wait in place |

`run_on: :cluster` copies each job to 3 servers on disk ([Raft](https://github.com/rabbitmq/ra)). Members are the connected servers that run the entry, found automatically. A majority of them must be up: 3 survive one down. Without a majority `send` returns `{:error, :no_majority}` after about 10 s. Keep `.imm_queue/replicas` across deploys. `delivery: [durability: :memory]` keeps it in memory instead. Settings: [nodes](config.md#nodes).

`broadway: [...]` passes options to Broadway itself.
