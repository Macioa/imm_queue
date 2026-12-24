defmodule ImmQueue.Nodes do
  @moduledoc "Watches the servers, and reports each one that goes down or comes back, once."
  use GenServer

  alias ImmQueue.{Channel, Config, History, Telemetry}

  @topic "imm_queue:nodes"
  @beat_ms 1_000
  # Long enough for a disconnect to reach every server
  @settle_ms 1_000
  # Then any server reports, in case the chosen one does not know
  @fallback_ms 3_000
  @keep 50

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "`%{nodes: [...], incidents: [...]}`, newest incident first. An incident without `up_at` is open."
  def status, do: GenServer.call(__MODULE__, :status)

  @doc "How many servers are down."
  def down_count, do: Enum.count(status().incidents, &is_nil(&1.up_at))

  @doc "Waiting and running over every entry."
  def total(work), do: Map.new([:waiting, :running], fn key -> {key, work |> Map.values() |> Enum.sum_by(&(&1[key] || 0))} end)

  @impl true
  def init(_) do
    Process.flag(:trap_exit, true)
    Phoenix.PubSub.subscribe(ImmQueue.PubSub, @topic)
    Phoenix.PubSub.subscribe(ImmQueue.PubSub, "imm_queue:stats")
    :net_kernel.monitor_nodes(true)
    :timer.send_interval(@beat_ms, :beat)
    send(self(), :beat)

    me = %{
      node: node(),
      boot: boot(),
      started_at: now(),
      runner?: Config.runner() != nil,
      ids: for(channel <- Config.all(), Channel.starts_here?(channel, Config.runner()), Channel.runs_here?(channel), do: channel.id)
    }

    {:ok, %{me: me, nodes: %{}, work: %{}, pending: %{}, incidents: %{}}}
  end

  @impl true
  def terminate(_reason, _state), do: Phoenix.PubSub.broadcast(ImmQueue.PubSub, @topic, {:stopping, node()})

  @impl true
  def handle_info(:beat, state) do
    share(state)
    {:noreply, state |> prune() |> disconnected() |> report()}
  end

  def handle_info({:beat, info, incidents}, state) do
    # A new server hears back at once
    if not is_map_key(state.nodes, info.node), do: share(state)
    state = %{state | incidents: merge(state.incidents, incidents)}
    # Back within the settle time is a blip, unless it restarted
    pending = Map.delete(state.pending, {info.node, info.boot})
    {:noreply, put_in(%{state | pending: pending}.nodes[info.node], info)}
  end

  # This server's numbers, and the others'
  def handle_info({:snapshot, node, _counters, backlog, _periods}, state) do
    local = for channel <- Config.all(), channel.handler == :phoenix_pubsub, do: channel.id
    work = for {{id, _}, %{} = numbers} <- backlog, id in local, into: %{}, do: {id, numbers}
    {:noreply, put_in(state.work[node], work)}
  end

  def handle_info({:nodedown, node}, state), do: {:noreply, gone(state, node, :lost)}
  def handle_info({:stopping, node}, state), do: {:noreply, gone(state, node, :stopped)}
  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def handle_call(:status, _from, state) do
    nodes =
      for info <- [state.me | Map.values(state.nodes)],
          do: info |> Map.put(:work, total(state.work[info.node] || %{})) |> Map.delete(:boot)

    {:reply, %{nodes: Enum.sort_by(nodes, & &1.node), incidents: newest(state.incidents)}, state}
  end

  # A clean stop is followed by a disconnect. The first one counts.
  defp gone(state, node, reason) do
    case Map.pop(state.nodes, node) do
      {nil, _} ->
        state

      {info, nodes} ->
        {work, rest} = Map.pop(state.work, node, %{})
        work = Map.new(info.ids, &{&1, Map.take(work[&1] || %{}, [:waiting, :running])})
        pending = %{node: node, boot: info.boot, reason: reason, down_at: now(), work: work, due: mono() + @settle_ms}
        %{state | nodes: nodes, work: rest, pending: Map.put(state.pending, {node, info.boot}, pending)}
    end
  end

  # A last beat can arrive after the disconnect
  defp disconnected(state),
    do: (Map.keys(state.nodes) -- [node() | Node.list()]) |> Enum.reduce(state, &gone(&2, &1, :lost))

  # One server reports. If it goes down first, the next one still has it pending.
  defp report(state) do
    state = %{state | pending: Map.reject(state.pending, fn {_, p} -> Enum.any?(state.incidents, &reported?(&1, p)) end)}

    case leader?(state) do
      true -> state |> report_down(mono()) |> report_up()
      false -> report_down(state, mono() - @fallback_ms)
    end
  end

  defp reported?({_, i}, p), do: {i.node, i.boot} == {p.node, p.boot} and (is_nil(i.up_at) or i.up_at >= p.down_at)

  defp report_down(state, time) do
    {due, pending} = Map.split_with(state.pending, fn {_, p} -> p.due <= time end)

    for {_, p} <- due, reduce: %{state | pending: pending} do
      state ->
        id = "#{p.node}/#{p.boot}/#{p.down_at}"
        incident = p |> Map.delete(:due) |> Map.merge(%{id: id, up_at: nil, reported_by: node()})
        report(state, incident, :down)
    end
  end

  defp report_up(state) do
    up = [node() | Map.keys(state.nodes)]

    for {_, %{up_at: nil} = incident} <- state.incidents, incident.node in up, reduce: state do
      state -> report(state, %{incident | up_at: now()}, :up)
    end
  end

  defp report(state, incident, change) do
    state = put_in(state.incidents[incident.id], incident)
    share(state)

    # Handlers are the app's code, so they run outside this process
    Task.Supervisor.start_child(ImmQueue.Tasks, fn ->
      Telemetry.node(change, incident)
      for channel <- Config.all(), is_map_key(incident.work, channel.id), do: Telemetry.entry_node(channel, change, incident)
    end)

    state
  end

  defp share(state),
    do: Phoenix.PubSub.broadcast_from(ImmQueue.PubSub, self(), @topic, {:beat, state.me, state.incidents})

  # Runners know only their own entries, so other servers go first
  defp leader?(state) do
    {_, first} = Enum.min(for info <- [state.me | Map.values(state.nodes)], do: {info.runner?, info.node})
    first == node()
  end

  defp merge(mine, theirs), do: Map.merge(mine, theirs, fn _, a, b -> if a.up_at, do: a, else: b end)

  defp prune(state) do
    oldest = now() - 1000 * History.seconds(Config.dashboard()[:max_period])
    kept = for i <- state.incidents |> newest() |> Enum.take(@keep), i.down_at >= oldest, into: %{}, do: {i.id, i}
    %{state | incidents: kept}
  end

  defp newest(incidents), do: incidents |> Map.values() |> Enum.sort_by(& &1.down_at, :desc)

  # Tells a restart from a reconnect
  defp boot, do: "#{:erlang.system_info(:creation)}#{:erlang.pid_to_list(self())}"
  defp now, do: System.system_time(:millisecond)
  defp mono, do: System.monotonic_time(:millisecond)
end
