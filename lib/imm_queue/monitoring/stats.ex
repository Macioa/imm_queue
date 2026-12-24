defmodule ImmQueue.Stats do
  @moduledoc "Counts events on this server, shares a snapshot every second and polls backlogs."
  use GenServer

  alias ImmQueue.{Config, Handler, History, Telemetry}

  @topic "imm_queue:stats"
  @snapshot_ms 1_000
  @backlog_ms 5_000
  @events [
    [:publish, :stop],
    [:message, :start],
    [:message, :stop],
    [:message, :exception],
    [:message, :retry],
    [:message, :dead_letter],
    [:message, :lost],
    [:message, :recovered]
  ]

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Cluster totals: `%{{id, worker, metric} => count}`. Attempts and messages are separate metrics."
  def totals, do: GenServer.call(__MODULE__, :totals)

  @doc "Cluster-wide counts over a period, same keys as totals. See `ImmQueue.History.periods/0`."
  def totals(period), do: GenServer.call(__MODULE__, {:totals, period})

  @doc "Cluster-wide per-second rates, same keys as totals."
  def rates, do: GenServer.call(__MODULE__, :rates)

  @doc "`%{id => numbers | :not_available}`"
  def backlog, do: GenServer.call(__MODULE__, :backlog)

  @doc "p95 duration in ms from the histogram buckets in `totals`, nil without samples."
  def p95(totals, id) do
    buckets = for({{^id, _worker, {:bucket, b}}, n} <- totals, n > 0, do: {b, n}) |> Enum.sort()
    target = Enum.sum_by(buckets, &elem(&1, 1)) * 0.95

    Enum.reduce_while(buckets, 0, fn {bucket, n}, seen ->
      if seen + n >= target,
        do: {:halt, {:p95, :math.pow(2, bucket / 4)}},
        else: {:cont, seen + n}
    end)
    |> case do
      {:p95, ms} -> Float.round(ms, 1)
      _ -> nil
    end
  end

  @doc "Where each server broadcasts its snapshot."
  def topic, do: @topic

  @doc "Adds up maps of numbers, key by key."
  def sum(maps), do: Enum.reduce(maps, %{}, &Map.merge(&1, &2, fn _, a, b -> a + b end))

  @doc "Add to one counter on this server."
  def add(key, n \\ 1), do: :ets.update_counter(__MODULE__, key, n, {nil, 0})

  @impl true
  def init(_) do
    Process.flag(:trap_exit, true)
    table = :ets.new(__MODULE__, [:named_table, :public, write_concurrency: true])
    :telemetry.detach(__MODULE__)

    :telemetry.attach_many(
      __MODULE__,
      Enum.map(@events, &[:imm_queue | &1]),
      &__MODULE__.handle_event/4,
      table
    )

    Phoenix.PubSub.subscribe(ImmQueue.PubSub, @topic)
    :net_kernel.monitor_nodes(true)
    :timer.send_interval(@snapshot_ms, :snapshot)
    :timer.send_interval(@backlog_ms, :poll)
    Process.send_after(self(), :poll, 1_000)
    {:ok, %{table: table, nodes: %{}, previous: %{}, backlog: %{}, second: 0, history: History.new(), periods: %{}}}
  end

  @impl true
  def terminate(_reason, _state), do: :telemetry.detach(__MODULE__)

  def handle_event([:imm_queue | event], measurements, metadata, _config) do
    for metric <- metrics(event, measurements, metadata) do
      add({metadata.id, metadata.worker, metric})
    end
  end

  defp metrics([:publish, :stop], _, _), do: [:published]
  defp metrics([:message, :start], _, _), do: [:attempts]

  defp metrics([:message, :stop], %{duration: duration}, _),
    do: [:processed, :messages, {:bucket, bucket(duration)}]

  defp metrics([:message, :exception], %{duration: duration}, %{final: true}),
    do: [:failed, :messages, {:bucket, bucket(duration)}]

  defp metrics([:message, :exception], %{duration: duration}, _),
    do: [:failed, {:bucket, bucket(duration)}]

  defp metrics([:message, :retry], _, _), do: [:retried]
  defp metrics([:message, :dead_letter], _, _), do: [:dead]

  defp metrics([:message, outcome], _, _) when outcome in [:lost, :recovered], do: [outcome]

  # What the dashboard shows over a period
  defp shown?({:bucket, _}), do: true
  defp shown?(metric), do: metric in [:published, :processed, :failed, :dead, :lost, :recovered]

  defp bucket(duration) do
    ms = max(System.convert_time_unit(duration, :native, :microsecond) / 1000, 0.01)
    ceil(4 * :math.log2(ms))
  end

  @impl true
  def handle_info(:snapshot, state) do
    counters = local(state)
    max = Config.dashboard()[:max_period]
    second = state.second + 1
    shown = Map.filter(counters, fn {{_, _, metric}, _} -> shown?(metric) end)
    # Counted before adding, so that 1 second compares with the previous snapshot
    periods = Map.new(History.periods(max), &{&1, History.count(state.history, second, shown, &1)})
    state = %{state | second: second, history: History.add(state.history, second, shown, max)}
    state = put_in(state.periods[node()], periods)
    backlog = Map.filter(state.backlog, fn {{_id, node}, _} -> node == node() end)

    Phoenix.PubSub.broadcast_from(
      ImmQueue.PubSub,
      self(),
      @topic,
      {:snapshot, node(), counters, backlog, periods}
    )

    current = state.nodes |> Map.put(node(), counters) |> Map.values() |> sum()

    rates =
      Map.new(current, fn {key, n} ->
        {key, max(n - Map.get(state.previous, key, n), 0) * 1000 / @snapshot_ms}
      end)

    {:noreply, state |> Map.put(:previous, current) |> Map.put(:rates, rates)}
  end

  def handle_info({:snapshot, node, counters, backlog, periods}, state) do
    kept = Map.reject(state.backlog, fn {{_id, from}, _} -> from == node end)

    nodes = Map.put(state.nodes, node, counters)
    {:noreply, %{state | nodes: nodes, periods: Map.put(state.periods, node, periods), backlog: Map.merge(kept, backlog)}}
  end

  # Brokers can be slow, so polling happens outside this process
  def handle_info(:poll, state) do
    server = self()
    Task.Supervisor.start_child(ImmQueue.Tasks, fn -> send(server, {:polled, poll()}) end)
    {:noreply, state}
  end

  def handle_info({:polled, numbers}, state) do
    others = Map.reject(state.backlog, fn {{_id, from}, _} -> from == node() end)

    {:noreply, %{state | backlog: Map.merge(others, Map.new(numbers, fn {id, n} -> {{id, node()}, n} end))}}
  end

  def handle_info({:nodedown, node}, state) do
    backlog = Map.reject(state.backlog, fn {{_id, from}, _} -> from == node end)
    {:noreply, %{state | nodes: Map.delete(state.nodes, node), periods: Map.delete(state.periods, node), backlog: backlog}}
  end

  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def handle_call(:totals, _from, state),
    do: {:reply, state.nodes |> Map.put(node(), local(state)) |> Map.values() |> sum(), state}

  def handle_call({:totals, period}, _from, state),
    do: {:reply, state.periods |> Map.values() |> Enum.map(&Map.get(&1, period, %{})) |> sum(), state}

  def handle_call(:rates, _from, state), do: {:reply, Map.get(state, :rates, %{}), state}

  def handle_call(:backlog, _from, state) do
    grouped = Enum.group_by(state.backlog, fn {{id, _}, _} -> id end, &elem(&1, 1))
    {:reply, Map.new(Config.all(), &{&1.id, combine(grouped[&1.id] || [])}), state}
  end

  defp combine(numbers) do
    case Enum.filter(numbers, &is_map/1) do
      [] -> :not_available
      maps -> sum(maps)
    end
  end

  # Local channels report per server. Brokers are polled by one server.
  defp poll do
    for channel <- Config.all(), channel.handler == :phoenix_pubsub or leader?(), do: {channel.id, poll(channel)}
  end

  defp poll(channel) do
    numbers = Handler.stats(channel)
    if is_map(numbers), do: Telemetry.backlog(channel, Map.filter(numbers, fn {key, _} -> is_atom(key) end))
    numbers
  end

  defp leader?, do: [node() | Node.list()] |> Enum.filter(&stats?/1) |> Enum.min() == node()

  defp stats?(node),
    do: node == node() or :erpc.call(node, Process, :whereis, [__MODULE__], 1000) != nil

  defp local(state), do: Map.new(:ets.tab2list(state.table))
end
