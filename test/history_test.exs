defmodule ImmQueue.HistoryTest do
  use ExUnit.Case
  alias ImmQueue.{Config, History}

  # One job a second
  defp run(seconds, max), do: Enum.reduce(1..seconds, History.new(), &History.add(&2, &1, %{a: &1}, max))

  test "counts over each period" do
    history = run(90_000, :month)
    count = fn period -> History.count(history, 90_000, %{a: 90_000}, period).a end
    assert {count.(:second), count.(:minute), count.(:hour)} == {1, 60, 3_600}
    assert {count.(:six_hours), count.(:twelve_hours), count.(:day)} == {21_600, 43_200, 86_400}
    # Shorter than the period: everything since start
    assert {count.(:week), count.(:month)} == {90_000, 90_000}
    assert History.count(History.new(), 1, %{a: 7}, :second).a == 7
  end

  test "p95 needs a job in the period" do
    assert ImmQueue.Stats.p95(%{{"a", "w", {:bucket, 4}} => 0}, "a") == nil
    assert ImmQueue.Stats.p95(%{{"a", "w", {:bucket, 4}} => 0, {"a", "w", {:bucket, 8}} => 3}, "a") == 4.0
  end

  test "a new key counts from zero" do
    history = History.add(History.new(), 1, %{a: 5}, :hour)
    assert History.count(history, 2, %{a: 6, b: 3}, :second) == %{a: 1, b: 3}
  end

  test "keeps only what max_period needs" do
    assert %{1 => seconds} = minute = run(5_000, :minute)
    assert Map.keys(minute) == [1]
    assert length(seconds) == 62
    hour = run(5_000, :hour)
    assert Map.keys(hour) == [1, 60]
    assert length(hour[60]) == 62
  end

  test "max_period" do
    on_exit(fn -> Application.delete_env(:imm_queue, :dashboard) end)
    assert Config.dashboard() == [max_period: :hour]
    Application.put_env(:imm_queue, :dashboard, max_period: :month)
    assert List.last(History.periods(Config.dashboard()[:max_period])) == :month

    for bad <- [[max_period: :year], [max_period: 5], [other: 1]] do
      Application.put_env(:imm_queue, :dashboard, bad)
      assert_raise ArgumentError, ~r/:dashboard/, fn -> Config.dashboard() end
    end
  end
end
