# Development

```bash
export MIX_ENV=test
export IMM_QUEUE_WITHOUT=kafka   # where Kafka's C code can't be built
mix deps.get
mix test
mix test --include broker        # Postgres 55432, RabbitMQ 55672, elasticmq 59324
```

`sample/migrate.exs` runs the queue migrations on a sample app. It needs the same brokers, and `imm_queue_dep_manager` in a folder next to this one.
