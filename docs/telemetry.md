# Telemetry and dashboard

Every handler emits the same events. Payloads are never included.

| Event | Measurements |
|---|---|
| `[:imm_queue, :publish, :start]`, `[:imm_queue, :message, :start]` | `system_time`, `monotonic_time` |
| `[:imm_queue, :publish, :stop \| :exception]`, `[:imm_queue, :message, :stop \| :exception]` | `duration`, `monotonic_time` |
| `[:imm_queue, :message, :retry]` | `attempt`, `delay_ms` |
| `[:imm_queue, :message, :dead_letter]` | `count` |
| `[:imm_queue, :backlog]` | The handler's numbers |

Metadata: `id`, `type`, `handler`, `worker`, `node`. Exceptions add `kind` and `reason`. Message exceptions also add `final`.

```elixir
:telemetry.attach_many("my-app", ImmQueue.Telemetry.events(), &MyApp.QueueTelemetry.handle_event/4, nil)
```

## Dashboard

Counts cover the selected period, up to [max_period](config.md). They restart with the server.

Needs `phoenix_live_dashboard`. `authorize` gets the socket and returns `true` to allow it.

```elixir
live_dashboard "/dashboard",
  on_mount: [MyAppWeb.AdminAuth],
  additional_pages: [queues: {ImmQueue.Dashboard, authorize: {MyAppWeb.AdminAuth, :admin?}}]
```
