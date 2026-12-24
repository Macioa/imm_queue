defmodule ImmQueue.LocalTest do
  use ExUnit.Case
  import ImmQueue.Harness
  import ImmQueue.Plan, only: [get: 1]
  alias ImmQueue.{Peers, Stats}

  setup do
    on_exit(&stop/0)
  end

  # The peer first: it is first by name, and starts a replicated group
  defp with_peer(config) do
    {_peer, node} = Peers.start()
    Peers.boot(node, config)
    fresh!(config)
    node
  end

  test "Q1: one worker, one at a time, no retry, this node only" do
    with_peer(get(:q1))
    for n <- 1..5, do: send_message("emails", %{n: n, sleep: 20})
    send_message("emails", %{do: "fail"})
    send_message("emails", %{do: "raise"})
    runs = runs()
    assert length(starts(runs)) == 7
    assert max_parallel(runs) == 1
    assert Enum.all?(runs, &(elem(&1, 3) == node()))
  end

  test "Q1 -> Q2: either node can run it" do
    with_peer(get(:q2))
    for n <- 1..30, do: send_message("emails", %{n: n, sleep: 10})
    runs = runs()
    assert runs |> starts() |> payloads() |> Enum.sort() == Enum.to_list(1..30)
    assert runs |> Enum.map(&elem(&1, 3)) |> Enum.uniq() |> length() == 2
    assert max_parallel(runs) == 1
  end

  test "Q3: ordered per key, at most 5, both publishers, both workers" do
    node = with_peer(get(:q3))
    for n <- 1..60, do: send_message("emails", %{n: n, sleep: 15}, partition_key: "k#{rem(n, 10)}")

    for n <- 61..90,
        do: :erpc.call(node, ImmQueue.Harness, :send_message, ["emails", %{n: n, sleep: 15}, [partition_key: "r#{rem(n, 10)}"]])

    runs = runs()
    assert length(starts(runs)) == 90
    assert ordered_per_key?(runs)
    assert max_parallel(runs) in 2..5
    assert by(runs, MyApp.SendEmailBackup) != []
    assert {:error, "partition_key is required"} = ImmQueue.send("emails", %{payload: 1})
  end

  test "P1, P2, P3" do
    fresh!(get(:p1))
    assert {:ok, _} = ImmQueue.send("order_placed", %{payload: 1})
    assert {:ok, _} = boot(get(:p2))
    send_message("order_placed", %{n: 1})
    assert runs() |> starts() |> Enum.map(&elem(&1, 1)) |> Enum.sort() == [MyApp.Audit, MyApp.Welcome]
    with_peer(get(:p3))
    for n <- 1..20, do: send_message("order_placed", %{n: n}, headers: %{region: if(rem(n, 2) == 0, do: "us", else: "eu")})
    runs = runs()
    assert runs |> by(MyApp.Welcome) |> starts() |> length() == 20
    assert runs |> by(MyApp.Audit) |> starts() |> payloads() |> Enum.sort() == Enum.to_list(2..20//2)
    assert runs |> Enum.map(&elem(&1, 3)) |> Enum.uniq() |> length() == 2
  end

  test "ordering and concurrency" do
    entry = fn delivery -> [[id: "emails", type: :queue, workers: [MyApp.SendEmail], delivery: delivery]] end

    for {delivery, parallel} <- [{[ordering: :global_fifo], 1}, {[max_concurrency: 5], 5}, {[max_concurrency: nil], 20}] do
      fresh!(entry.(delivery))
      for n <- 1..20, do: send_message("emails", %{n: n, sleep: 50}, partition_key: "k#{n}")
      runs = runs()
      assert length(starts(runs)) == 20
      assert max_parallel(runs) == parallel
      if parallel == 1, do: assert(runs |> starts() |> payloads() == Enum.to_list(1..20))
    end
  end

  test "killed worker: not run again" do
    fresh!(get(:q1))
    send_message("emails", %{do: "kill_once"})
    assert runs() |> starts() |> length() == 1
  end

  test "messages" do
    fresh!(get(:q1))
    assert {:ok, id} = ImmQueue.send("emails", payload: %{a: [1]}, headers: %{"x" => "y"})
    assert [{:start, _, message, _, _} | _] = runs()
    assert byte_size(id) == 32
    assert %{message_id: ^id, headers: %{"x" => "y"}, payload: %{"a" => [1]}, partition_key: nil} = message
    at = DateTime.add(DateTime.utc_now(), 700, :millisecond)
    send_message("emails", %{}, delay_until: at)
    assert runs(300) == []
    assert [_, _] = runs(800)
    assert {:error, _} = ImmQueue.send("emails", %{payload: self()})
    fresh!(get(:p2))
    assert {:error, _} = ImmQueue.send("order_placed", %{payload: 1, delay_until: DateTime.utc_now()})

    for handler <- [:google_pubsub, :kafka] do
      type = if handler == :kafka, do: :logstream, else: :queue
      [c] = ImmQueue.Config.validate!([[id: "x", type: type, handler: handler, workers: [A]]])
      assert {:error, _} = ImmQueue.Message.new(c, %{payload: 1, delay_until: DateTime.utc_now()})
    end
  end

  test "block and warn at startup" do
    fresh!(get(:q1))
    assert {:error, _} = boot([[id: "emails", type: :pub_sub, workers: [MyApp.SendEmail]]])
    assert {:ok, _} = boot(get(:q2))
  end

  test "telemetry, counters, backlog and the custom handler" do
    test = self()
    events = ImmQueue.Telemetry.events()
    :telemetry.attach_many("t", events, fn e, m, meta, _ -> send(test, {:event, tl(e), m, meta}) end, nil)
    on_exit(fn -> :telemetry.detach("t") end)
    # In memory: every server reports its own backlog
    node = with_peer(get(:q2m))
    for n <- 1..10, do: send_message("emails", %{n: n, secret: "hide"})
    for n <- 1..10, do: :erpc.call(node, ImmQueue.Harness, :send_message, ["emails", %{n: n}])
    send_message("emails", %{do: "fail"})
    runs()
    Process.sleep(6000)
    keys = fn totals, metric -> Enum.sum(for {{"emails", _, ^metric}, n} <- totals, do: n) end
    totals = Stats.totals()
    assert totals == :erpc.call(node, Stats, :totals, [])
    assert {keys.(totals, :published), keys.(totals, :attempts), keys.(totals, :messages), keys.(totals, :failed)} == {21, 21, 21, 1}
    assert is_float(Stats.p95(totals, "emails"))
    assert %{"emails" => %{waiting: 0, running: 0}} = Stats.backlog()
    assert_received {:event, [:publish, :stop], _, _}
    assert_received {:event, [:backlog], %{waiting: _}, _}
    assert_received {:event, [:message, :stop], %{duration: d}, meta} when is_integer(d)
    assert Enum.sort(Map.keys(meta)) == [:handler, :id, :node, :type, :worker]
    refute inspect(meta) =~ "hide"
  end
end
