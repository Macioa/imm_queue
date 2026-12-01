# Telemetry and dashboard

Every handler emits the same built-in events. Payloads are never included.

| Event | Measurements |
|---|---|
| `[:imm_queue, :publish, :start]`, `[:imm_queue, :message, :start]` | `system_time`, `monotonic_time` |
| `[:imm_queue, :publish, :stop \| :exception]`, `[:imm_queue, :message, :stop \| :exception]` | `duration`, `monotonic_time` |
| `[:imm_queue, :message, :retry]` | `attempt`, `delay_ms` |
| `[:imm_queue, :message, :dead_letter]` | `count` |
| `[:imm_queue, :backlog]` | The handler's numbers |
| `[:imm_queue, :custom, name]` | Yours |

Metadata: `id`, `type`, `handler`, `worker`, `node`. Exceptions add `kind` and `reason`. Message exceptions also add `final`.

## Custom events and handlers

```elixir
config :imm_queue,
  events: [custom: [:flagged], handlers: [MyApp.QueueEvents]],
  queues_and_streams: [
    [
      id: "emails",
      type: :queue,
      workers: [MyApp.SendEmail],
      events: [custom: [:bounced], handlers: [MyApp.EmailEvents]]
    ]
  ]
```

| | Top level | In an entry |
|---|---|---|
| `custom` | Every entry can emit these | Only this entry can |
| `handlers` | Get every entry's events | Get only this entry's |

Emit one:

```elixir
ImmQueue.event("emails", :bounced, %{count: 1}, %{reason: "no mailbox"})
```

Handle built-in and custom events:

```elixir
defmodule MyApp.EmailEvents do
  @behaviour ImmQueue.EventHandler

  @impl true
  def handle_event([:imm_queue, :custom, :bounced], _measurements, %{reason: reason}), do: MyApp.Alerts.bounced(reason)
  def handle_event([:imm_queue, :message, :exception], _measurements, metadata), do: MyApp.Alerts.failed(metadata)
  def handle_event(_event, _measurements, _metadata), do: :ok
end
```

Handlers run where the event happens, in that process, so keep them quick. A failing handler is logged and the job continues. Custom events also get the library's metadata, with `worker` nil. Plain `:telemetry.attach` works too.

## Dashboard

Counts cover the selected period, up to [max_period](config.md). They restart with the server.

Needs `phoenix_live_dashboard`. `authorize` gets the socket and returns `true` to allow it.

```elixir
live_dashboard "/dashboard",
  on_mount: [MyAppWeb.AdminAuth],
  additional_pages: [queues: {ImmQueue.Dashboard, authorize: {MyAppWeb.AdminAuth, :admin?}}]
```
