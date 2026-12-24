defmodule ImmQueue.Dashboard.Data do
  @moduledoc "The numbers on the dashboard page, without how they look."

  alias ImmQueue.{Config, Handler, History, Nodes, Stats}

  @doc "The whole system at a glance, as `{label, number}`."
  def glance(data) do
    count = fn metric -> Enum.sum(for {{_, _, ^metric}, n} <- data.totals, do: n) end
    backlog = fn key -> Enum.sum(for {_, %{} = numbers} <- data.backlog, do: Map.get(numbers, key, 0)) end

    [{"nodes up", length(data.nodes.nodes)}, {"nodes down", length(open(data))}] ++
      for(key <- [:waiting, :running], do: {to_string(key), backlog.(key)}) ++
      for(metric <- [:published, :processed, :failed, :lost, :recovered], do: {to_string(metric), count.(metric)})
  end

  @doc "The incidents that are not over."
  def open(data), do: Enum.filter(data.nodes.incidents, &is_nil(&1.up_at))

  @doc "One `{type, columns, rows}` per type in the config, silent channels included."
  def groups(%{channels: channels} = data) do
    for type <- [:queue, :pub_sub, :logstream], of_type = Enum.filter(channels, &(&1.type == type)), of_type != [] do
      rows = Enum.map(of_type, &row(&1, data))
      {type, ["id" | Enum.map(hd(rows).values, &elem(&1, 0))], rows}
    end
  end

  @doc "Everything the page shows. A period longer than `max_period` falls back to 1 minute, or the longest kept."
  def snapshot(period) do
    periods = History.periods(Config.dashboard()[:max_period])
    period = if period in periods, do: period, else: Enum.find([:minute | periods], &(&1 in periods))
    channels = Enum.sort_by(Config.all(), & &1.id)
    rates = Stats.rates()

    %{
      channels: channels,
      periods: periods,
      nodes: Nodes.status(),
      period: period,
      totals: Stats.totals(period),
      backlog: Stats.backlog(),
      details: Map.new(channels, &{&1.id, Handler.details(&1, rates)})
    }
  end

  defp row(%{id: id} = channel, data) do
    counted = for metric <- [:published, :processed, :failed, :lost, :recovered], do: {to_string(metric), sum(data.totals, id, metric)}
    values = extra(channel, data) ++ counted ++ [{"p95 ms", Stats.p95(data.totals, id) || "-"}]

    %{
      id: id,
      handler: label(channel.handler),
      runs_on: channel.run_on || "broker",
      values: values,
      details: data.details[id],
      no_majority?: channel.handler == :ra and data.backlog[id] == :not_available
    }
  end

  defp extra(%{type: :queue, id: id}, data) do
    backlog = if is_map(data.backlog[id]), do: data.backlog[id], else: %{}
    numbers = for key <- [:waiting, :running, :retrying], do: {to_string(key), Map.get(backlog, key, "n/a")}
    numbers ++ [{"dead", sum(data.totals, id, :dead)}]
  end

  defp extra(%{type: :pub_sub, id: id, workers: workers}, data) do
    count = fn worker, metric -> Map.get(data.totals, {id, worker.id, metric}, 0) end

    [
      {"workers", Enum.map(workers, & &1.id)},
      {"delivered / failed", Enum.map(workers, &"#{count.(&1, :processed)} / #{count.(&1, :failed)}")}
    ]
  end

  defp extra(%{type: :logstream, id: id, workers: workers}, data) do
    [
      {"workers", Enum.map(workers, & &1.id)},
      {"lag", Enum.map(workers, &lag(&1.id, data.backlog[id]))},
      {"position", Enum.map(workers, &position(&1.id, data.backlog[id]))}
    ]
  end

  defp lag(worker, %{} = backlog), do: Enum.sum(for {{^worker, partition}, n} when is_integer(partition) <- backlog, do: n)
  defp lag(_worker, _), do: "n/a"
  defp position(worker, %{} = backlog), do: Enum.sum(for {{:position, ^worker, _}, n} <- backlog, do: n)
  defp position(_worker, _), do: "n/a"

  defp sum(counts, id, metric), do: Enum.sum(for {{^id, _, ^metric}, n} <- counts, do: n)

  defp label(:ra), do: "replicated"
  defp label(handler), do: handler
end
