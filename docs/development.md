# Development

```bash
export MIX_ENV=test
export IMM_QUEUE_WITHOUT=kafka   # where Kafka's C code can't be built
mix deps.get
mix test
mix test --include broker        # Postgres 55432, RabbitMQ 55672, elasticmq 59324
```

`sample/migrate.exs` runs the queue migrations on a sample app. It needs the same brokers, and `imm_dep_manager` in a folder next to this one.

## Structure

| Folder in `lib/imm_queue` | Holds |
|---|---|
| `config/` | Reads and checks the config, decides what compiles, compares it with the last start. `catalog.ex` has the facts of every handler and platform: a new one starts there |
| `behaviours/` | What a handler, a worker and an event handler implement |
| `runtime/` | One message: its format, filter, limit, run, retry, and running it once |
| `handlers/` | One folder per handler. `broadway/` is shared by the brokers |
| `function/` | Running workers on Lambda, Cloud Run and Container Apps (`process_on`) |
| `monitoring/` | Telemetry, events, counts, servers and the dashboard |

`test/` has the same folders. Folders are not in module names: `runtime/runner.ex` is `ImmQueue.Runner`.
