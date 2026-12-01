# Connections and handlers

Set a connection once per handler. An entry's `options` override it. Other `options` pass through to the handler.

```elixir
config :imm_queue, oban: [repo: MyApp.Repo]
config :imm_queue, rabbitmq: [connection: "amqp://localhost"]
config :imm_queue, sqs: [config: [region: "us-east-1"]]
config :imm_queue, kafka: [hosts: [localhost: 9092]]
config :imm_queue, google_pubsub: [project: "my-project", goth: MyApp.Goth]
```

| Handler | Runs on | Own options | Know |
|---|---|---|---|
| `phoenix_pubsub` | Phoenix.PubSub | `dispatcher`. Dedicated: DNSCluster's `query`, `interval`, `connect_timeout`, `resolver` | In memory. Waiting messages are lost on restart |
| `oban` | Oban | `repo` (default: first Ecto repo), `migrate: false` | Creates its table at startup |
| `sqs` | BroadwaySQS | `endpoint` | Ordered queues are FIFO. A message hides for 60 s while it runs: raise `visibility_timeout` for slow workers |
| `rabbitmq` | BroadwayRabbitMQ | `partitions`, `arguments`, `policy` | Ordered queues run on one server, others stand by. Ordered retries wait in place |
| `google_pubsub` | BroadwayCloudPubSub | `project`, `topic_settings`, `subscription_settings` | Retries and dead letters are Google's own |
| `kafka` | BroadwayKafka | `num_partitions`, `replication_factor`, `topic_config` | Needs `cmake` and a C compiler. Retries wait in place |

`broadway: [...]` passes options to Broadway itself.
