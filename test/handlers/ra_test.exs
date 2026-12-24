defmodule ImmQueue.RaTest do
  @moduledoc "TEST_PLAN.md section 12. `run_on: :cluster` only. Three peers become members, this node does not."
  use ExUnit.Case
  import ImmQueue.Harness
  alias ImmQueue.Handlers.Ra, as: Handler
  alias ImmQueue.Handlers.Ra.Machine
  alias ImmQueue.{Config, Dashboard, Peers, Stats}

  @moduletag timeout: 300_000

  setup do
    dir = Path.join(System.tmp_dir!(), "imm_queue_ra_#{System.unique_integer([:positive])}_#{System.pid()}")

    on_exit(fn ->
      stop()
      Application.put_env(:imm_queue, :nodes, ImmQueue.TestNodes.defaults())
      File.rm_rf(dir)
    end)

    %{dir: dir}
  end

  defp entry(opts \\ []), do: [id: "emails", type: :queue, workers: [MyApp.SendEmail], run_on: :cluster] ++ opts
  defp dead, do: [id: "emails_dead", type: :queue, workers: [MyApp.DeadEmail], run_on: :cluster]

  defp peer(name) do
    # Not over distribution, or a peer that is cut off would stop
    args = [~c"-pa" | :code.get_path()]
    {:ok, _, node} = :peer.start(%{name: name, host: ~c"127.0.0.1", longnames: true, connection: :standard_io, args: args})
    true = Node.connect(node)
    {:ok, _} = :erpc.call(node, Application, :ensure_all_started, [:logger])
    :erpc.call(node, :logger, :set_primary_config, [:level, :error])
    node
  end

  defp name(node), do: node |> to_string() |> String.split("@") |> hd() |> String.to_atom()
  @settings [replicas: 3, form_after_ms: 30_000, replace_after_ms: 600_000, recover_after_ms: 1_000]
  defp extra(dir, settings), do: [nodes: Keyword.merge(@settings ++ [replica_dir: dir], settings)]

  # Peers are first by name, so they become the members
  defp cluster(entries, dir, n \\ 3, settings \\ []) do
    members = for _ <- 1..n, do: peer(:"imm_ra_#{System.unique_integer([:positive])}")
    on_exit(fn -> for m <- members, do: halt(m) end)
    extra = extra(dir, settings)
    for m <- members, do: Peers.boot(m, entries, extra)
    fresh!(entries, extra)
    for e <- entries, do: ready_id(e[:id])
    %{members: members, entries: entries, extra: extra}
  end

  defp back(%{entries: entries, extra: extra}, node) do
    wait(fn -> node not in Node.list() end)
    ^node = peer(name(node))
    Peers.boot(node, entries, extra)
    node
  end

  defp ready_id(id), do: wait(fn -> is_map(ImmQueue.Handler.stats(Config.fetch!(id))) end)
  defp stats(id \\ "emails"), do: ImmQueue.Handler.stats(Config.fetch!(id))
  defp halt(node), do: :erpc.cast(node, :erlang, :halt, [])

  defp leader(id \\ "emails") do
    {:ok, members, {_, leader}} = :ra.members(Handler.ids(Config.fetch!(id), id), 2000)
    {leader, for({_, m} <- members, m != leader, do: m)}
  end

  defp wait(fun, tries \\ 300) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("timed out")
      true -> Process.sleep(100) && wait(fun, tries - 1)
    end
  end

  defp finished(runs), do: for({:finish, _, m, _, _} <- runs, do: m)
  defp ns(messages), do: messages |> Enum.map(& &1.payload["n"])
  defp count(metric), do: Enum.sum(for {{_, _, ^metric}, n} <- Stats.totals(), do: n)

  # Until every job has finished at least once
  defp until_done(total, acc \\ [], ms \\ 40_000) do
    if acc |> finished() |> ns() |> Enum.uniq() |> length() >= total do
      Enum.reverse(acc) ++ runs(1500)
    else
      receive do
        {event, _, _, _, _} = run when event in [:start, :finish] -> until_done(total, [run | acc], ms)
      after
        ms -> flunk("only #{inspect(acc |> finished() |> ns() |> Enum.uniq() |> length())} of #{total}")
      end
    end
  end

  defp ordered?(messages),
    do:
      messages
      |> Enum.group_by(& &1.partition_key, & &1.payload["n"])
      |> Enum.all?(fn {_, ns} -> Enum.uniq(ns) == Enum.sort(Enum.uniq(ns)) end)

  describe "settings" do
    test "ordering, concurrency, every server runs jobs, ttl, delay, headers", %{dir: dir} do
      keyed = [delivery: [ordering: :partitioned_fifo, max_concurrency: 5]]
      %{members: members} = cluster([entry(keyed)], dir)
      assert {:error, "partition_key is required"} = ImmQueue.send("emails", %{payload: 1})
      for n <- 1..60, do: send_message("emails", %{n: n, sleep: 30}, partition_key: "k#{rem(n, 8)}")
      runs = until_done(60)
      assert length(starts(runs)) == 60
      assert ordered_per_key?(runs)
      assert max_parallel(runs) in 2..5
      assert runs |> Enum.map(&elem(&1, 3)) |> Enum.uniq() |> Enum.sort() == Enum.sort([node() | members])
      # From a member
      :erpc.call(hd(members), ImmQueue.Harness, :send_message, ["emails", %{n: 1}])
      assert [_] = starts(runs(1500))
      at = DateTime.add(DateTime.utc_now(), 2)
      sent = System.system_time(:millisecond)
      send_message("emails", %{n: 2}, delay_until: at, headers: %{"x" => "y"})
      assert [{:start, _, message, _, time}] = starts(runs(4000))
      assert time - sent >= 1900
      assert message.headers == %{"x" => "y"}
    end

    test "global_fifo, 1, nil, ttl, and changes applied on restart", %{dir: dir} do
      %{members: members, extra: extra} = cluster([entry()], dir)

      for {delivery, range} <- [{[ordering: :global_fifo], 1..1}, {[], 1..1}, {[max_concurrency: nil], 6..20}] do
        config = [entry(delivery: delivery)]
        for m <- members, do: :erpc.call(m, Supervisor, :stop, [ImmQueue])
        stop()
        for m <- members, do: Peers.boot(m, config, extra)
        boot!(config, extra)
        for n <- 1..20, do: send_message("emails", %{n: n, sleep: 150}, partition_key: "k#{n}")
        runs = until_done(20)
        assert length(starts(runs)) == 20
        assert max_parallel(runs) in range
        if delivery[:ordering], do: assert(runs |> starts() |> payloads() == Enum.to_list(1..20))
      end
    end

    test "ttl", %{dir: dir} do
      cluster([entry(delivery: [ttl_seconds: 2])], dir)
      for n <- 1..3, do: send_message("emails", %{n: n, sleep: 2500})
      assert [_] = starts(runs(4000))
    end

    test "retries, backoff, dead letter; the key stays in order", %{dir: dir} do
      opts = [
        delivery: [ordering: :partitioned_fifo, max_concurrency: 5],
        resilience: [max_retries: 3, backoff: :exponential, backoff_ms: 300, backoff_max_ms: 800, dead_letter_id: "emails_dead"]
      ]

      cluster([entry(opts), dead()], dir)
      ready_id("emails_dead")
      send_message("emails", %{n: 1, do: "fail"}, partition_key: "a")
      send_message("emails", %{n: 2}, partition_key: "a")
      runs = starts(runs(5000))
      failing = for {:start, MyApp.SendEmail, %{payload: %{"n" => 1}}, _, t} <- runs, do: t
      assert length(failing) == 4
      gaps = failing |> Enum.chunk_every(2, 1, :discard) |> Enum.map(fn [a, b] -> b - a end)
      assert Enum.zip(gaps, [300, 600, 800]) |> Enum.all?(fn {gap, ms} -> gap in ms..(ms + 900) end)
      assert [_] = by(runs, MyApp.DeadEmail)
      [second] = for {:start, _, %{payload: %{"n" => 2}}, _, t} <- runs, do: t
      assert second >= List.last(failing)
      assert {count(:dead), count(:retried)} == {1, 3}
    end

    test "killed worker", %{dir: dir} do
      %{members: members, extra: extra} = cluster([entry()], dir)
      send_message("emails", %{do: "kill_once"})
      assert length(starts(runs(3000))) == 2
      config = [entry(delivery: [guarantee: :at_most_once])]
      for m <- members, do: :erpc.call(m, Supervisor, :stop, [ImmQueue])
      stop()
      for m <- members, do: Peers.boot(m, config, extra)
      boot!(config, extra)
      send_message("emails", %{do: "kill_once"})
      assert [_] = starts(runs(3000))
    end

    test "pub_sub: every worker, filters", %{dir: dir} do
      audit = [module: MyApp.Audit, filter_pattern: ~s(attributes.region = "us")]
      cluster([[id: "order_placed", type: :pub_sub, run_on: :cluster, workers: [MyApp.Welcome, audit]]], dir)
      for n <- 1..10, do: send_message("order_placed", %{n: n}, headers: %{"region" => if(rem(n, 2) == 0, do: "us", else: "eu")})
      runs = starts(runs(3000))
      assert {length(by(runs, MyApp.Welcome)), length(by(runs, MyApp.Audit))} == {10, 5}
    end
  end

  describe "failures" do
    for role <- [:leader, :follower] do
      test "#{role} killed with jobs waiting and running", %{dir: dir} do
        cluster([entry(delivery: [ordering: :partitioned_fifo, max_concurrency: 6])], dir)
        for n <- 1..80, do: send_message("emails", %{n: n, sleep: 200}, partition_key: "k#{rem(n, 8)}")
        {leader, [follower | _]} = leader()
        dying = if unquote(role) == :leader, do: leader, else: follower
        assert_receive {:start, _, _, ^dying, _}, 10_000
        halt(dying)
        runs = until_done(80, [])
        messages = finished(runs)
        assert messages |> ns() |> Enum.uniq() |> Enum.sort() == Enum.to_list(1..80)
        assert ordered?(messages)
        assert Enum.frequencies(ns(messages)) |> Map.values() |> Enum.max() == 1
        wait(fn -> stats() == %{waiting: 0, running: 0, retrying: 0} end)
      end
    end

    test "no majority: refused and shown; back: waiting jobs run; all restarted: still there", %{dir: dir} do
      c = cluster([entry()], dir)
      for n <- 1..6, do: send_message("emails", %{n: n, sleep: 1500})
      # The leader stays: it must not report what it can no longer confirm
      {_leader, others} = leader()
      Enum.each(others, &halt/1)
      wait(fn -> Enum.all?(others, &(&1 not in Node.list())) end)
      assert {:error, :no_majority} = ImmQueue.send("emails", %{payload: %{n: 0}, partition_key: "k"})
      assert stats() == :not_available
      Process.sleep(7000)
      html = %{page: %{node: node()}, __changed__: nil} |> Dashboard.render() |> Phoenix.HTML.Safe.to_iodata() |> IO.iodata_to_binary()
      assert html =~ "no majority"
      Enum.each(others, &back(c, &1))
      ready_id("emails")
      # The refused send may have been saved on a minority
      assert Enum.to_list(1..6) -- (until_done(6) |> finished() |> ns()) == []

      for n <- 11..18, do: send_message("emails", %{n: n, sleep: 1500})
      assert_receive {:start, _, _, _, _}, 10_000
      stop()
      for m <- c.members, do: halt(m)
      done = runs(0) |> finished() |> ns()
      for m <- c.members, do: back(c, m)
      boot!(c.entries, c.extra)
      ready_id("emails")
      rest = until_done(8 - length(done)) |> finished() |> ns()
      assert Enum.sort(Enum.uniq(done ++ rest)) -- [0] == Enum.to_list(11..18)
    end

    test "crash before Ra notes the copy: it restarts from the copy, not as new", %{dir: dir} do
      c = cluster([entry(delivery: [max_concurrency: 1])], dir)
      for n <- 1..10, do: send_message("emails", %{n: n, sleep: 1000})
      {_, [a, b]} = leader()
      for m <- [a, b], do: :ok = :erpc.call(m, ImmQueue.RaProbe, :drop_note, ["emails"])
      Enum.each([a, b], &halt/1)
      Enum.each([a, b], &back(c, &1))
      ready_id("emails")
      for m <- [a, b], do: assert(:erpc.call(m, ImmQueue.Handlers.Ra.Member, :copy?, ["emails"]))
      assert until_done(10) |> finished() |> ns() |> Enum.uniq() |> Enum.sort() == Enum.to_list(1..10)
    end

    test "emptied disk: rejoins, then the others go down one at a time", %{dir: dir} do
      c = cluster([entry(delivery: [max_concurrency: 1])], dir)
      for n <- 1..30, do: send_message("emails", %{n: n, sleep: 1000})
      {_, [wiped | _]} = leader()
      halt(wiped)
      wait(fn -> wiped not in Node.list() end)
      wait(fn -> match?({:ok, _}, File.rm_rf(Path.join(dir, to_string(wiped)))) and not File.exists?(Path.join(dir, to_string(wiped))) end)
      back(c, wiped)
      server = {Handler.server("emails"), wiped}
      wait(fn -> match?({:ok, {_, %{waiting: n}}, _} when n > 3, :ra.local_query(server, {Machine, :stats, []}, 500)) end)

      for other <- c.members -- [wiped] do
        halt(other)
        wait(fn -> other not in Node.list() end)
        ready_id("emails")
        back(c, other)
        wait(fn -> match?({:ok, _, _}, :ra.members({Handler.server("emails"), other}, 500)) end)
      end

      assert until_done(30) |> finished() |> ns() |> Enum.uniq() |> Enum.sort() == Enum.to_list(1..30)
    end

    test "sends while the leader is killed", %{dir: dir} do
      cluster([entry(delivery: [max_concurrency: 10])], dir)
      {leader, _} = leader()
      me = self()

      sender =
        spawn_link(fn ->
          sent = for n <- 1..150, Process.sleep(20), match?({:ok, _}, ImmQueue.send("emails", %{payload: %{n: n}})), do: n
          send(me, {:sent, sent})
        end)

      Process.sleep(500)
      halt(leader)
      assert is_pid(sender)
      assert_receive {:sent, sent}, 60_000
      assert length(sent) > 100
      ran = runs(6000) |> finished() |> ns()
      assert sent -- ran == []
      assert Enum.max(Map.values(Enum.frequencies(ran))) == 1
    end

    test "at_most_once, a server running jobs killed: lost, not run again", %{dir: dir} do
      %{members: members} = cluster([entry(delivery: [guarantee: :at_most_once, max_concurrency: 8])], dir)
      for n <- 1..8, do: send_message("emails", %{n: n, sleep: 4000})
      started = for _ <- 1..8, do: assert_receive({:start, _, _, _, _}, 8000)
      # A member that runs some of them
      dying = started |> Enum.map(&elem(&1, 3)) |> Enum.find(&(&1 in members))
      there = for {:start, _, _, ^dying, _} = run <- started, do: run
      halt(dying)
      assert starts(runs(8000)) == []
      wait(fn -> count(:lost) == length(there) end)
    end

    test "connection cut and back: runs once", %{dir: dir} do
      c = cluster([entry(delivery: [max_concurrency: 8])], dir)
      settings = Keyword.put(c.extra[:nodes], :recover_after_ms, 5000)
      for m <- [node() | c.members], do: :erpc.call(m, Application, :put_env, [:imm_queue, :nodes, settings])
      {_, [cut | _]} = leader()
      for n <- 1..8, do: send_message("emails", %{n: n, sleep: 2500})
      for _ <- 1..8, do: assert_receive({:start, _, _, _, _}, 8000)
      for m <- c.members -- [cut], do: :erpc.call(m, Node, :disconnect, [cut])
      assert starts(runs(9000)) == []
      wait(fn -> stats() == %{waiting: 0, running: 0, retrying: 0} end)
      assert count(:processed) == 8
    end

    test "leader change while a retry waits", %{dir: dir} do
      cluster([entry(resilience: [max_retries: 3, backoff: :fixed, backoff_ms: 3000])], dir)
      send_message("emails", %{n: 1, do: "fail"})
      assert_receive {:start, _, _, _, first}, 5000
      wait(fn -> match?(%{retrying: 1}, stats()) end)
      {leader, _} = leader()
      halt(leader)
      runs = starts(runs(9000))
      assert length(runs) == 3
      assert elem(hd(runs), 4) - first >= 2800
    end

    test "rolling restart, and a log long enough for snapshots", %{dir: dir} do
      c = cluster([entry(delivery: [max_concurrency: 50])], dir)
      for n <- 1..2500, do: send_message("emails", %{n: n})
      assert until_done(2500) |> finished() |> ns() |> Enum.uniq() |> length() == 2500
      {leader, _} = leader()
      overview = fn -> :erpc.call(leader, :ra, :member_overview, [{Handler.server("emails"), leader}]) end
      wait(fn -> match?({:ok, %{log: %{snapshot_index: i}}, _} when is_integer(i) and i > 0, overview.()) end)
      for n <- 3001..3060, do: send_message("emails", %{n: n, sleep: 2500})

      for m <- c.members do
        :erpc.call(m, Supervisor, :stop, [ImmQueue])
        halt(m)
        back(c, m)
        wait(fn -> match?({:ok, _, _}, :ra.members({Handler.server("emails"), m}, 500)) end)
      end

      assert until_done(60) |> finished() |> ns() |> Enum.uniq() |> Enum.sort() == Enum.to_list(3001..3060)
    end
  end

  describe "machine" do
    defp machine, do: Machine.init(%{name: :test, machine_version: 0})
    defp run(state, commands), do: Enum.reduce(Enum.with_index(commands, 1), state, fn {{at, c}, i}, s -> apply_one(s, c, at, i) end)
    defp apply_one(state, command, at, i), do: Machine.apply(%{system_time: at, index: i}, command, state) |> elem(0)

    test "the same send twice, the same settle twice" do
      settings = %{max: 1, at_most_once: false, recover_ms: 100}
      state = run(machine(), [{1, {:push, "a", "{}", nil, nil}}, {2, {:push, "a", "{}", nil, nil}}, {3, {:attach, self(), settings}}])
      assert Machine.stats(state) == %{waiting: 0, running: 1, retrying: 0}
      state = run(state, [{4, {:settle, 1, 0, :done}}, {5, {:settle, 1, 0, :done}}, {6, {:push, "a", "{}", nil, nil}}])
      assert Machine.stats(state) == %{waiting: 0, running: 0, retrying: 0}
      # Forgotten after a minute
      assert Machine.stats(run(state, [{70_000, {:push, "a", "{}", nil, nil}}])).running == 1
    end

    test "random commands: same state twice, every job accounted for, limits hold" do
      for seed <- 1..40 do
        :rand.seed(:exsss, {seed, 1, 1})
        pids = for _ <- 1..3, do: spawn(fn -> :ok end)
        attach = fn pid -> {:attach, pid, %{max: 3, at_most_once: false, recover_ms: 50}} end

        commands =
          for n <- 1..400 do
            command =
              case :rand.uniform(10) do
                k when k <= 4 ->
                  {:push, "d#{n}", "{}", Enum.random([nil, "a", "b"]), Enum.random([nil, n + 20])}

                k when k <= 8 ->
                  {:settle, :rand.uniform(150), :rand.uniform(3) - 1, Enum.random([:done, :done, {:retry, 0}, {:retry, 15}, :redeliver])}

                9 ->
                  Enum.random([{:down, Enum.random(pids), Enum.random([:noconnection, :noproc])}, {:nodeup, node()}, {:timeout, :due}])

                10 ->
                  attach.(Enum.random(pids))
              end

            {n * 10, command}
          end

        a = run(machine(), commands)
        assert a == run(machine(), commands)
        %{waiting: w, running: r, retrying: t} = Machine.stats(a)
        assert w >= 0 and r <= 3 and w + r + t == map_size(a.jobs)
        # Everything left can still finish
        pid = self()
        drained = drain(run(a, [{100_000, attach.(pid)}, {100_001, {:timeout, :due}}]), 100_002)
        assert Machine.stats(drained) == %{waiting: 0, running: 0, retrying: 0}
        assert drained.lanes == %{}
      end
    end

    defp drain(state, at, left \\ 2000) do
      case Map.keys(state.running) do
        [] -> state
        _ when left == 0 -> state
        [seq | _] -> state |> apply_one({:settle, seq, state.jobs[seq].run, :done}, at, at) |> drain(at + 1, left - 1)
      end
    end
  end

  describe "members" do
    defp members(id \\ "emails") do
      {:ok, members, _} = :ra.members(Handler.ids(Config.fetch!(id), id), 2000)
      members |> Enum.map(&elem(&1, 1)) |> Enum.sort()
    end

    test "first start: the first 3 by name; the fourth sends and runs workers", %{dir: dir} do
      %{members: peers} = cluster([entry(delivery: [max_concurrency: 20])], dir)
      assert members() == Enum.sort(peers)
      refute ImmQueue.Handlers.Ra.Member.copy?("emails")
      for n <- 1..40, do: send_message("emails", %{n: n, sleep: 50})
      assert until_done(40) |> starts() |> Enum.map(&elem(&1, 3)) |> Enum.uniq() |> Enum.member?(node())
    end

    test "fewer servers: forms after form_after_ms", %{dir: dir} do
      started = System.monotonic_time(:millisecond)
      %{members: [peer]} = cluster([entry()], dir, 1, form_after_ms: 2_000)
      assert System.monotonic_time(:millisecond) - started >= 2_000
      assert members() == Enum.sort([peer, node()])
      send_message("emails", %{n: 1})
      assert [_] = starts(runs(2000))
    end

    test "a member down past replace_after_ms is replaced; back, it deletes its copy", %{dir: dir} do
      c = cluster([entry()], dir, 3, replace_after_ms: 3_000)
      {_, [gone | _]} = leader()
      halt(gone)
      wait(fn -> members() == Enum.sort([node() | c.members -- [gone]]) end)
      assert ImmQueue.Handlers.Ra.Member.copy?("emails")
      back(c, gone)
      wait(fn -> not :erpc.call(gone, ImmQueue.Handlers.Ra.Member, :copy?, ["emails"]) end)
      assert members() == Enum.sort([node() | c.members -- [gone]])
      send_message("emails", %{n: 1})
      assert [_] = starts(runs(2000))
    end

    test "memory and back: config only", %{dir: dir} do
      c = cluster(ImmQueue.Plan.get(:q2), dir)

      for {step, replicated?} <- [q2m: false, q2: true] do
        entries = ImmQueue.Plan.get(step)
        for m <- c.members, do: :erpc.call(m, Supervisor, :stop, [ImmQueue])
        for m <- c.members, do: Peers.boot(m, entries, c.extra)
        boot!(entries, c.extra)
        assert Config.fetch!("emails").handler == if(replicated?, do: :ra, else: :phoenix_pubsub)
        for n <- 1..10, do: send_message("emails", %{n: n})
        assert until_done(10) |> starts() |> payloads() |> Enum.sort() == Enum.to_list(1..10)
      end
    end
  end

  test "config, and what compiles" do
    for bad <- [[replicas: 0], [form_after_ms: 0], [replace_after_ms: -1], [replica_dir: 1]] do
      assert {:error, {error, _}} = boot([entry()], nodes: bad)
      assert Exception.message(error) =~ ":nodes"
    end

    Application.put_env(:imm_queue, :nodes, ImmQueue.TestNodes.defaults())

    assert [%{handler: :ra, run_on: :cluster, delivery: %{durability: :replicated, guarantee: :at_least_once}}] =
             Config.validate!([entry()])

    assert [%{handler: :phoenix_pubsub, delivery: %{durability: :memory, guarantee: :at_most_once}}] =
             Config.validate!([entry(delivery: [durability: :memory])])

    assert [%{handler: :ra}] = Config.validate!([entry(resilience: [max_retries: 2], delivery: [ttl_seconds: 5])])
    assert_raise ArgumentError, ~r/:handler/, fn -> Config.validate!([entry(handler: :ra)]) end

    for {entry, handler} <- [
          {entry(), :ra},
          {entry(delivery: [durability: :memory]), :phoenix_pubsub},
          {entry(run_on: :server), :phoenix_pubsub},
          {entry(handler: :oban), :oban},
          {[id: "l", type: :logstream, run_on: :cluster], :kafka}
        ],
        do: assert(ImmQueue.Compiled.handler(entry) == handler)

    a = Config.validate!([entry()]) |> Map.new(&{&1.id, &1})
    b = Config.validate!([entry(delivery: [ordering: :global_fifo])]) |> Map.new(&{&1.id, &1})
    assert [{:warn, warning}] = ImmQueue.Changes.compare(a, b)
    assert warning =~ ":ordering"
    m = Config.validate!([entry(delivery: [durability: :memory])]) |> Map.new(&{&1.id, &1})
    assert [{:warn, warning}] = ImmQueue.Changes.compare(m, a)
    assert warning =~ ":durability"
    refute warning =~ ~r/ra/i
  end
end
