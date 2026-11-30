# Install

```elixir
# mix.exs
{:imm_queue, github: "Macioa/imm_queue", branch: "master"},
{:imm_queue_dep_manager, github: "Macioa/imm_queue_dep_manager", branch: "master"}
```

[imm_queue_dep_manager](https://github.com/Macioa/imm_queue_dep_manager) fetches only the dependencies your queues use.

```elixir
# application.ex, after the repo
children = ImmQueue.children([MyApp.Repo, ImmQueue, MyAppWeb.Endpoint])
```
