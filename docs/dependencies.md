# Dependencies

Every handler is an optional dependency. Nothing unused is fetched or compiled.

1. `imm_dep_manager` reads your queue config and adds the matching packages.
2. `imm_queue` compiles only the configured handlers whose packages are present.

| Config | Fetched |
|---|---|
| `phoenix_pubsub` | Nothing extra |
| `run_on: :dedicated_phoenix` | `dns_cluster` |
| `handler: :oban` | `oban` |
| `run_on: :cluster` (replicated) | `ra` |
| `handler: :sqs` | `broadway_sqs` |
| `handler: :rabbitmq` | `broadway_rabbitmq` |
| `handler: :google_pubsub` | `broadway_cloud_pub_sub`, `goth` |
| `handler: :service_bus` | `amqp10_client`, `broadway`, `req` |
| `handler: :kafka` | `broadway_kafka` |
| `process_on: :lambda` | `req` |
| `process_on: :cloud_run` | `bandit`, `plug` |
| `process_on: :container_app` | Nothing extra |

Each brings its own dependencies.

- Queues must be in `config.exs` or a file it imports, not `runtime.exs`.
- After a handler change: `mix deps.get`.
- To delete packages you stopped using: `mix deps.clean --unused`.
- If a handler's package is missing, Mix or startup refuses and names it.
