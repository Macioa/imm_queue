defmodule ImmQueue.NodeFailureTest do
  @moduledoc "What happens to jobs and reports when a server goes down."
  use ExUnit.Case
  import ImmQueue.Harness
  alias ImmQueue.{Dashboard, Ledger, Nodes, Peers, Stats}
  alias ImmQueue.TestEvents.{Emails, Reports, Reporting, Shared}

  @moduletag timeout: 120_000

  setup do
    on_exit(fn ->
      stop()
      Application.put_env(:imm_queue, :nodes, ImmQueue.TestNodes.defaults())
      Application.delete_env(:imm_queue, :events)
    end)
  end

  defp entry(id, opts \\ []),
    do: [id: id, type: :queue, workers: [MyApp.SendEmail], run_on: :cluster, delivery: [durability: :memory, max_concurrency: nil]] ++ opts

  defp safe(id, delivery \\ [max_concurrency: nil]),
    do: Keyword.put(entry(id), :delivery, [durability: :memory, guarantee: :at_least_once] ++ delivery)

  # An id whose queue is held by `holder`
  defp held_by(holder, nodes),
    do: Enum.find(for(n <- 1..500, do: "q#{n}"), fn id -> Enum.max_by(nodes, &:erlang.phash2({id, &1})) == holder end)

  defp cluster(entries, nodes, extra \\ []) do
    fresh!(entries, extra)
    for node <- nodes, do: Peers.boot(node, entries, extra)
    wait(fn -> Enum.all?([node() | nodes], &(length(:erpc.call(&1, ImmQueue, :nodes, []).nodes) == 1 + length(nodes))) end)
  end

  defp peer, do: elem(Peers.start(), 1)
  defp halt(node), do: :erpc.cast(node, :erlang, :halt, [])

  defp wait(fun, tries \\ 100) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("timed out")
      true -> Process.sleep(100) && wait(fun, tries - 1)
    end
  end

  defp events(name, event, ms \\ 2500) do
    receive do
      {^name, ^event, measurements, metadata} -> [{measurements, metadata} | events(name, event, ms)]
    after
      ms -> []
    end
  end

  defp starts_on(n, acc \\ []) do
    if length(acc) == n do
      acc
    else
      assert_receive {:start, _, message, node, _}, 5000
      starts_on(n, [{message.payload["n"], node} | acc])
    end
  end

  defp count(metric), do: Enum.sum(for {{_, _, ^metric}, n} <- Stats.totals(), do: n)
  defp html, do: %{page: %{node: node()}, __changed__: nil} |> Dashboard.render() |> Phoenix.HTML.Safe.to_iodata() |> IO.iodata_to_binary()

  test "killed node: reported once, to the right handlers, on the dashboard; a late server knows; then it is back" do
    entries = [
      entry("emails", events: [handlers: [Emails, Reporting], custom: [:paged]]),
      entry("reports", events: [handlers: [Reports]])
    ]

    extra = [events: [handlers: [Shared]], dashboard: [max_period: :hour]]
    [a, b] = [peer(), peer()]
    cluster(entries, [a, b], extra)
    halt(a)

    assert [{%{waiting: 0, running: 0}, meta}] = events(Shared, [:node, :down])
    assert %{affected_node: ^a, reason: :lost, incident_id: id, id: nil} = meta
    shared = events(Shared, [:entry, :node_down], 300)
    assert shared |> Enum.map(&elem(&1, 1).id) |> Enum.sort() == ["emails", "reports"]
    assert [{_, %{id: "emails", incident_id: ^id}}] = events(Emails, [:entry, :node_down], 300)
    assert [{_, %{id: "reports"}}] = events(Reports, [:entry, :node_down], 300)
    assert events(Emails, [:node, :down], 100) == []
    # A handler's own report
    assert [{_, %{id: "emails", about: ^a}}] = events(Emails, [:custom, :paged], 300)

    assert Dashboard.menu_link(%{}, %{}) == {:ok, "Queues (1 DOWN)"}
    page = html()
    for text <- ["NODE DOWN: #{a}", "still down", ">up<", "recovered", "lost"], do: assert(page =~ text)

    c = peer()
    Peers.boot(c, entries, extra)
    wait(fn -> Enum.any?(:erpc.call(c, ImmQueue, :nodes, []).incidents, &(&1.id == id and is_nil(&1.up_at))) end)

    # The same server again
    [name, _] = a |> to_string() |> String.split("@")
    {:ok, _, ^a} = :peer.start_link(%{name: String.to_atom(name), host: ~c"127.0.0.1", longnames: true, args: [~c"-pa" | :code.get_path()]})
    {:ok, _} = :erpc.call(a, Application, :ensure_all_started, [:logger])
    Peers.boot(a, entries, extra)
    assert [{_, %{affected_node: ^a, incident_id: ^id}}] = events(Shared, [:node, :up])
    assert [{_, %{incident_id: ^id}}] = events(Emails, [:entry, :node_up], 300)
    assert Dashboard.menu_link(%{}, %{}) == {:ok, "Queues"}
    page = html()
    refute page =~ "NODE DOWN"
    assert page =~ "back 20"
  end

  test "stopped node" do
    a = peer()
    cluster([entry("emails")], [a], events: [handlers: [Shared]])
    :erpc.call(a, Supervisor, :stop, [ImmQueue])
    assert [{_, %{affected_node: ^a, reason: :stopped}}] = events(Shared, [:node, :down])
    assert html() =~ "NODE STOPPED: #{a}"
    halt(a)
    assert events(Shared, [:node, :down]) == []
  end

  test "the reporter goes down too" do
    peers = for _ <- 1..3, do: peer()
    cluster([entry("emails")], peers, events: [handlers: [Shared]])
    [first | _] = all = Enum.sort([node() | peers])
    # The first node that can go down, and the one that would report
    dying = all |> List.delete(node()) |> Enum.take(2)
    assert first in [node() | dying]
    Enum.each(dying, &halt/1)
    assert events(Shared, [:node, :down], 7000) |> Enum.map(&elem(&1, 1).affected_node) |> Enum.sort() == Enum.sort(dying)
  end

  test "a beat that arrives after the disconnect" do
    a = peer()
    cluster([entry("emails")], [a], events: [handlers: [Shared]])
    info = :sys.get_state(Nodes).nodes[a]
    halt(a)
    wait(fn -> a not in Node.list() end)
    send(Nodes, {:beat, info, %{}})
    assert [{_, %{affected_node: ^a}}] = events(Shared, [:node, :down], 4000)
  end

  test "the chosen reporter does not know: another server reports, once" do
    [a, b] = [peer(), peer()]
    cluster([entry("emails")], [a, b], events: [handlers: [Shared]])
    [first | _] = Enum.sort([node(), a, b])
    dying = Enum.find([a, b], &(&1 != first))
    :erpc.call(first, ImmQueue.LedgerProbe, :forget, [dying])
    halt(dying)
    assert [{_, %{affected_node: ^dying}}] = events(Shared, [:node, :down], 8000)
  end

  test "at_most_once: running jobs are lost and counted, not run again" do
    a = peer()
    id = held_by(node(), [node(), a])
    cluster([entry(id)], [a], events: [handlers: [Shared]])
    for n <- 1..10, do: send_message(id, %{n: n, sleep: 2000})
    there = for {n, ^a} <- starts_on(10), do: n
    assert there != []
    halt(a)
    assert runs(4000) |> starts() == []
    assert {count(:lost), count(:failed), count(:recovered)} == {length(there), length(there), 0}
    assert [{%{count: 1}, %{id: ^id, affected_node: ^a, worker: "MyApp.SendEmail"}} | _] = events(Shared, [:message, :lost], 100)
  end

  test "at_least_once: running jobs run again once, elsewhere; the others do not" do
    a = peer()
    id = held_by(node(), [node(), a])
    cluster([safe(id)], [a], nodes: [recover_after_ms: 500])
    for n <- 1..10, do: send_message(id, %{n: n, sleep: 1500})
    there = for {n, ^a} <- starts_on(10), do: n
    assert there != []
    halt(a)
    again = runs(4000)
    assert again |> starts() |> payloads() |> Enum.sort() == Enum.sort(there)
    finished = for {:finish, _, m, _, _} <- again, do: m.payload["n"]
    assert Enum.sort(finished) == Enum.to_list(1..10)
    assert {count(:recovered), count(:lost)} == {length(there), 0}
  end

  test "at_least_once: order per key and concurrency hold" do
    a = peer()
    id = held_by(node(), [node(), a])
    cluster([safe(id, ordering: :partitioned_fifo, max_concurrency: 4)], [a], nodes: [recover_after_ms: 1000])
    for n <- 1..24, do: send_message(id, %{n: n, sleep: 300}, partition_key: "k#{rem(n, 4)}")
    assert_receive {:start, _, _, ^a, _}, 5000
    halt(a)
    runs = runs(4000)
    finished = for {:finish, _, m, _, _} <- runs, do: m
    assert finished |> Enum.map(& &1.payload["n"]) |> Enum.uniq() |> Enum.sort() == Enum.to_list(1..24)
    for {_, ms} <- Enum.group_by(finished, & &1.partition_key, & &1.payload["n"]), do: assert(ms == Enum.sort(ms))
    assert count(:recovered) > 0
  end

  test "connection cut and back: runs once" do
    {:ok, _, a} =
      :peer.start_link(%{
        name: :"imm_cut_#{System.unique_integer([:positive])}",
        host: ~c"127.0.0.1",
        longnames: true,
        connection: :standard_io,
        args: [~c"-pa" | :code.get_path()]
      })

    Node.connect(a)
    {:ok, _} = :erpc.call(a, Application, :ensure_all_started, [:logger])
    id = held_by(node(), [node(), a])
    cluster([safe(id)], [a], nodes: [recover_after_ms: 4000])
    for n <- 1..10, do: send_message(id, %{n: n, sleep: 1500})
    assert Enum.any?(starts_on(10), &(elem(&1, 1) == a))
    Node.disconnect(a)
    Process.sleep(300)
    Node.connect(a)
    assert runs(7000) |> starts() == []
    assert {count(:recovered), count(:lost)} == {0, 0}
    assert count(:processed) == 10
  end

  test "a node gone during hand-out does not cost the waiting jobs" do
    a = peer()
    id = held_by(node(), [node(), a])
    cluster([entry(id)], [a])
    # Gone, but still listed
    :erpc.call(a, Supervisor, :terminate_child, [ImmQueue, ImmQueue.Tasks])
    for n <- 1..20, do: send_message(id, %{n: n})
    assert runs(1500) |> starts() |> Enum.map(&elem(&1, 3)) |> Enum.uniq() == [node()]
    assert count(:processed) == 20
  end

  describe "ledger" do
    setup do
      a = peer()
      cluster([entry("emails")], [a])

      wait(fn ->
        length(:pg.get_members(ImmQueue.Group, Ledger)) == 2 and length(:erpc.call(a, :pg, :get_members, [ImmQueue.Group, Ledger])) == 2
      end)

      %{a: a}
    end

    test "two nodes claim the same delivery at once, 50 times: one run each", %{a: a} do
      me = self()

      for n <- 1..50 do
        key = {"emails", "d#{n}"}
        for node <- [node(), a, node(), a], do: Node.spawn_monitor(node, ImmQueue.LedgerProbe, :once, [me, key, 20])
      end
      |> List.flatten()
      |> Enum.each(fn {_, ref} -> assert_receive {:DOWN, ^ref, _, _, :normal}, 10_000 end)

      assert length(drain([])) == 50
    end

    test "waits for a run in progress, skips when it settles, runs when it dies", %{a: a} do
      me = self()
      Node.spawn(a, ImmQueue.LedgerProbe, :once, [me, :k1, 800])
      assert_receive {:ran, :k1, ^a}, 2000
      assert Ledger.once(:k1, fn -> flunk("ran twice") end) == :ok

      second = Node.spawn(a, ImmQueue.LedgerProbe, :once, [me, :k2, 60_000])
      assert_receive {:ran, :k2, ^a}, 2000
      spawn(fn -> Process.sleep(300) && Process.exit(second, :kill) end)
      assert Ledger.once(:k2, fn -> :ran_again end) == :ran_again
    end

    test "settled survives the granting node, and reaches a new one", %{a: a} do
      for n <- 1..40, do: Ledger.once({"emails", n}, fn -> :ok end)
      b = peer()
      Peers.boot(b, [entry("emails")])
      wait(fn -> Enum.all?(1..40, &:erpc.call(b, Ledger, :settled?, [{"emails", &1}])) end)
      halt(a)
      wait(fn -> a not in Node.list() end)
      for n <- 1..40, do: assert(Ledger.once({"emails", n}, fn -> flunk("ran twice") end) == :ok)
    end

    test "held claim, its node goes down: the next claim runs", %{a: a} do
      Node.spawn(a, ImmQueue.LedgerProbe, :once, [self(), :k3, 60_000])
      assert_receive {:ran, :k3, ^a}, 2000
      halt(a)
      assert Ledger.once(:k3, fn -> :ran_again end) == :ran_again
    end

    defp drain(acc) do
      receive do
        {:ran, key, node} -> drain([{key, node} | acc])
      after
        300 -> acc
      end
    end
  end

  test "settled deliveries are forgotten after remember_ms" do
    fresh!([entry("emails")], nodes: [remember_ms: 1])
    Ledger.once(:old, fn -> :ok end)
    assert Ledger.settled?(:old)
    Process.sleep(20)
    send(Ledger, :sweep)
    :sys.get_state(Ledger)
    refute Ledger.settled?(:old)
  end

  test "config" do
    for bad <- [[recover_after_ms: 0], [remember_ms: -1], [other: 1]] do
      assert {:error, {error, _}} = boot([entry("emails")], nodes: bad)
      assert Exception.message(error) =~ ":nodes"
    end

    Application.put_env(:imm_queue, :nodes, ImmQueue.TestNodes.defaults())
    assert {:error, _} = boot([[id: "x", type: :queue, workers: [MyApp.SendEmail], delivery: [guarantee: :at_least_once]]])
  end
end
