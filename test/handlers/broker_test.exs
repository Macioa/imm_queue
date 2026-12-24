defmodule ImmQueue.BrokerTest do
  @moduledoc "Every handler on real brokers: `mix test --include broker`. Ports are in test/support/brokers.ex."
  use ExUnit.Case
  import ImmQueue.Harness
  import ImmQueue.Plan, only: [get: 1]
  alias ImmQueue.{Brokers, Config, Peers, Stats}

  @moduletag :broker
  @moduletag timeout: 300_000

  setup_all do
    Brokers.setup()
  end

  setup do
    File.rm(snapshot())
    on_exit(&stop/0)
  end

  defp reset(entries), do: Brokers.reset(Enum.map(entries, &{&1[:handler], &1[:id]}))

  defp start!(entries) do
    reset(entries)
    fresh!(entries)
    Process.sleep(1000)
  end

  defp entry(handler, opts \\ []), do: [id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: handler] ++ opts
  defp gaps(starts), do: starts |> Enum.map(&elem(&1, 4)) |> Enum.chunk_every(2, 1, :discard) |> Enum.map(fn [a, b] -> b - a end)

  # The same config with short backoffs, so the suite is quick
  defp quick(entries) do
    Enum.map(entries, fn e ->
      if e[:resilience][:backoff_max_ms], do: put_in(e, [:resilience, :backoff_max_ms], 2_000), else: e
    end)
  end

  for {handler, config} <- [oban: :q5, sqs: :q6, rabbitmq: :q7, service_bus: :q9] do
    describe "#{handler}" do
      @describetag handler

      test "plan config: order per key, at most 5, both workers, two nodes" do
        config = get(unquote(config))
        start!(config)
        {_, node} = Peers.start()
        Peers.boot(node, config, Brokers.env())
        for n <- 1..40, do: send_message("emails", %{n: n, sleep: 60}, partition_key: "k#{rem(n, 8)}")
        runs = runs(6000)
        assert runs |> starts() |> payloads() |> Enum.sort() == Enum.to_list(1..40)
        assert ordered_per_key?(runs)
        assert max_parallel(runs) in 2..5
        assert by(runs, MyApp.SendEmailBackup) != []
        # RabbitMQ keeps order with one active consumer, the other node stands by
        if unquote(handler) != :rabbitmq, do: assert(runs |> Enum.map(&elem(&1, 3)) |> Enum.uniq() |> length() == 2)
      end

      test "plan config: 5 retries with growing delays, then the dead letter; the key stays in order" do
        config = quick(get(unquote(config)))
        start!(config)
        send_message("emails", %{n: 1, do: "fail"}, partition_key: "a")
        send_message("emails", %{n: 2}, partition_key: "a")
        runs = starts(runs(12_000))
        {failing, rest} = Enum.split_with(runs, &(elem(&1, 2).payload["n"] == 1 and elem(&1, 1) != MyApp.DeadEmail))
        assert length(failing) == 6
        [first | _] = gaps = gaps(failing)
        assert first in 900..2800
        assert Enum.all?(gaps, &(&1 in 900..4500))
        assert [_] = by(rest, MyApp.DeadEmail)
        [second] = Enum.filter(rest, &(elem(&1, 2).payload["n"] == 2))
        assert elem(second, 4) >= elem(List.last(failing), 4)
      end

      test "max_retries 0, and 5 immediate retries" do
        start!([entry(unquote(handler))])
        send_message("emails", %{do: "raise"})
        assert [_] = starts(runs(4000))
        start!([entry(unquote(handler), resilience: [max_retries: 5])])
        send_message("emails", %{do: "fail"})
        assert length(starts(runs(4000))) == 6
      end

      test "infinite retries" do
        start!([entry(unquote(handler), resilience: [max_retries: :infinite])])
        send_message("emails", %{do: "fail"})
        Process.sleep(22_000)
        assert 0 |> runs() |> starts() |> length() > 10
      end

      test "fixed and jitter backoff" do
        for backoff <- [[backoff: :fixed], [backoff: :jitter, backoff_max_ms: 3_000]] do
          start!([entry(unquote(handler), resilience: [max_retries: 3, backoff_ms: 1_000] ++ backoff)])
          send_message("emails", %{do: "fail"})
          starts = starts(runs(7000))
          assert length(starts) == 4
          assert Enum.all?(gaps(starts), &(&1 in 900..5500))
        end
      end

      test "killed worker: at_least_once runs again, at_most_once does not" do
        start!([entry(unquote(handler))])
        send_message("emails", %{do: "kill_once"})
        assert length(starts(runs(5000))) == 2
        start!([entry(unquote(handler), delivery: [guarantee: :at_most_once])])
        send_message("emails", %{do: "kill_once"})
        assert [_] = starts(runs(5000))
      end

      test "global_fifo, and concurrency 1, 5 and null" do
        for {delivery, max} <- [{[ordering: :global_fifo], 1}, {[], 1}, {[max_concurrency: 5], 5}, {[max_concurrency: nil], 12}] do
          start!([entry(unquote(handler), delivery: delivery)])
          for n <- 1..12, do: send_message("emails", %{n: n, sleep: 100}, partition_key: "k#{n}")
          runs = runs(4000)
          assert length(starts(runs)) == 12
          assert max_parallel(runs) <= max
          if max == 5, do: assert(max_parallel(runs) > 1)
          if delivery[:ordering], do: assert(runs |> starts() |> payloads() == Enum.to_list(1..12))
        end
      end

      test "ttl, delay, headers, survives a restart" do
        start!([entry(unquote(handler), delivery: [ttl_seconds: 3])])
        for n <- 1..3, do: send_message("emails", %{n: n, sleep: 3500})
        assert [_] = starts(runs(6000))

        config = [entry(unquote(handler))]
        start!(config)
        at = DateTime.add(DateTime.utc_now(), 3)
        sent = System.system_time(:millisecond)
        send_message("emails", %{n: 1}, delay_until: at, headers: %{"x" => "y"})
        assert [{:start, _, message, _, time}] = starts(runs(6000))
        assert time - sent >= 2900
        assert message.headers == %{"x" => "y"}

        for n <- 1..6, do: send_message("emails", %{n: n, sleep: 400})
        assert_receive {:start, _, _, _, _}, 5000
        stop()
        done = 0 |> runs() |> Enum.filter(&(elem(&1, 0) == :finish)) |> payloads()
        {:ok, _} = boot(config)
        again = runs(if(unquote(handler) == :sqs, do: 65_000, else: 5000)) |> starts() |> payloads()
        assert Enum.uniq(Enum.sort(done ++ again)) == Enum.to_list(1..6)
      end

      test "telemetry, counters, backlog, Broadway" do
        test = self()
        :telemetry.attach_many("t", ImmQueue.Telemetry.events(), fn e, m, meta, _ -> send(test, {:event, tl(e), m, meta}) end, nil)
        on_exit(fn -> :telemetry.detach("t") end)
        start!([entry(unquote(handler), resilience: [max_retries: 1])])
        send_message("emails", %{n: 1, secret: "hide"})
        send_message("emails", %{do: "fail"})
        runs(4000)
        totals = Stats.totals()
        count = fn metric -> Enum.sum(for {{"emails", _, ^metric}, n} <- totals, do: n) end
        assert {count.(:attempts), count.(:messages), count.(:failed), count.(:retried)} == {3, 2, 2, 1}
        assert_received {:event, [:message, :stop], %{duration: _}, meta}
        assert Enum.sort(Map.keys(meta)) == [:handler, :id, :node, :type, :worker]
        refute inspect(meta) =~ "hide"
        assert_received {:event, [:message, :retry], %{attempt: 1}, _}
        assert %{waiting: 0} = ImmQueue.Handler.stats(Config.fetch!("emails"))
        # a busy queue is not a false 0
        for n <- 1..5, do: send_message("emails", %{n: n, sleep: 1500})
        Process.sleep(1000)
        assert %{waiting: waiting} = ImmQueue.Handler.stats(Config.fetch!("emails"))
        if unquote(handler) == :oban, do: assert(waiting == 4)
        if unquote(handler) == :rabbitmq, do: assert(waiting > 0)

        if unquote(handler) != :oban do
          assert Broadway.topology(ImmQueue.Pipeline.name("emails"))[:processors]
        end

        runs(3000)
      end
    end
  end

  test "Q1 to Q7 and back, config only" do
    Enum.each([:q5, :q6, :q7], &reset(get(&1)))

    for step <- [:q1, :q2, :q3, :q4, :q5, :q6, :q7, :q1] do
      assert {:ok, _} = boot(get(step))
      Process.sleep(1000)
      for n <- 1..10, do: send_message("emails", %{n: n}, partition_key: "k#{rem(n, 3)}")
      runs = runs(3000)
      assert runs |> starts() |> payloads() |> Enum.sort() == Enum.to_list(1..10), "#{step}"
      if step not in [:q1, :q2], do: assert(ordered_per_key?(runs), "#{step}")
    end
  end

  test "P1 to P4 and back, config only" do
    reset(get(:p4))

    for step <- [:p1, :p2, :p3, :p4, :p1] do
      assert {:ok, _} = boot(get(step))
      Process.sleep(1000)
      for n <- 1..10, do: send_message("order_placed", %{n: n}, headers: %{"region" => if(rem(n, 2) == 0, do: "us", else: "eu")})
      runs = runs(2000)
      count = fn module -> runs |> by(module) |> starts() |> length() end
      expected = %{p1: {0, 0}, p2: {10, 10}, p3: {10, 5}, p4: {10, 5}}[step]
      assert {count.(MyApp.Welcome), count.(MyApp.Audit)} == expected, "#{step}"
    end
  end

  test "P4: a failing message is retried 5 times, 1 s apart, then dead-lettered, per worker" do
    start!(get(:p4))
    send_message("order_placed", %{n: 1, do: "fail"})
    runs = starts(runs(4000))

    for module <- [MyApp.Welcome, MyApp.Audit] do
      starts = by(runs, module)
      assert length(starts) == 6
      assert Enum.all?(gaps(starts), &(&1 in 900..1600))
    end

    assert length(by(runs, MyApp.DeadOrder)) == 2
  end

  test "options reach the handler" do
    start!([entry(:sqs, options: [wait_time_seconds: 2, broadway: [processors: [default: [concurrency: 3]]]])])
    assert [%{concurrency: 3}] = Broadway.topology(ImmQueue.Pipeline.name("emails"))[:processors]
    start!([entry(:oban, options: [priority: 3, dispatch_cooldown: 50])])
    send_message("emails", %{n: 1})
    assert [_] = starts(runs(3000))
    assert %{priority: 3} = Brokers.Repo.one(Oban.Job)
    start!([entry(:rabbitmq, options: [arguments: [{"x-max-priority", :long, 5}]])])
    send_message("emails", %{n: 1})
    assert [_] = starts(runs(3000))
  end
end
