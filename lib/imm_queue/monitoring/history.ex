defmodule ImmQueue.History do
  @moduledoc """
  Past counts, for totals over a period. Holds counts, not jobs, so its size depends on the number of
  queues and on `config :imm_queue, dashboard: [max_period: ...]`, not on volume.
  Longer periods use coarser steps: 1 second, 1 minute, 10 minutes, 1 hour.
  """

  @periods [
    second: {1, 1, "1 second"},
    minute: {60, 1, "1 minute"},
    hour: {3_600, 60, "1 hour"},
    six_hours: {21_600, 600, "6 hours"},
    twelve_hours: {43_200, 600, "12 hours"},
    day: {86_400, 600, "24 hours"},
    week: {604_800, 3_600, "1 week"},
    month: {2_592_000, 3_600, "1 month"}
  ]

  def periods, do: Keyword.keys(@periods)

  @doc "The periods up to and including `max`."
  def periods(max), do: Enum.take(periods(), Enum.find_index(periods(), &(&1 == max)) + 1)

  def seconds(period), do: elem(@periods[period], 0)

  def label(period) do
    {_seconds, _step, label} = @periods[period]
    label
  end

  @doc "`%{step => [{second, counts}]}`, newest first."
  def new, do: %{}

  @doc "Record the counts at this second since start."
  def add(history, second, counts, max) do
    for {step, length} <- steps(max), rem(second, step) == 0, reduce: history do
      history -> Map.update(history, step, [{second, counts}], &Enum.take([{second, counts} | &1], length))
    end
  end

  @doc "What was counted in the period. Everything since start, when that is shorter."
  def count(history, second, counts, period) do
    {seconds, step, _label} = @periods[period]

    case Enum.find(history[step] || [], fn {at, _} -> at <= second - seconds end) do
      nil -> counts
      {_, before} -> Map.new(counts, fn {key, n} -> {key, n - Map.get(before, key, 0)} end)
    end
  end

  # Each step keeps enough for its longest period
  defp steps(max) do
    max
    |> periods()
    |> Enum.map(&@periods[&1])
    |> Enum.group_by(&elem(&1, 1), &elem(&1, 0))
    |> Enum.map(fn {step, seconds} -> {step, div(Enum.max(seconds), step) + 2} end)
  end
end
