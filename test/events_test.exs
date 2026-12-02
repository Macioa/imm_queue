defmodule ImmQueue.EventsTest do
  use ExUnit.Case
  import ImmQueue.Harness
  import ExUnit.CaptureLog
  alias ImmQueue.Peers

  alias ImmQueue.TestEvents.{Broken, Emails, Reports, Shared}

  setup do
    on_exit(fn ->
      stop()
      Application.delete_env(:imm_queue, :events)
    end)
  end

  defp entry(id, events), do: [id: id, type: :queue, workers: [MyApp.SendEmail], events: events]

  defp config,
    do: [
      entry("emails", custom: [:bounced], handlers: [Emails]),
      entry("reports", custom: [:delayed], handlers: [Reports]),
      [id: "plain", type: :queue, workers: [MyApp.SendEmail]],
      [id: "placed", type: :pub_sub, workers: [MyApp.Welcome], events: [custom: [:seen]]]
    ]

  defp shared, do: [events: [custom: [:flagged], handlers: [Shared]]]

  # {event, id} pairs a handler got
  defp got(name, acc \\ []) do
    receive do
      {^name, event, _, %{id: id}} -> got(name, [{event, id} | acc])
    after
      200 -> Enum.reverse(acc)
    end
  end

  test "built-in events: all queues to the shared handler, each queue's to its own" do
    fresh!(config(), shared())
    for id <- ~w(emails reports plain placed), do: send_message(id)
    send_message("emails", %{do: "fail"})
    runs()
    stop = [:message, :stop]
    all = got(Shared)
    for id <- ~w(emails reports plain placed), do: assert({stop, id} in all)
    assert {[:message, :exception], "emails"} in all
    emails = got(Emails)
    assert Enum.count(emails, &(&1 == {stop, "emails"})) == 1
    assert {[:message, :exception], "emails"} in emails
    assert Enum.all?(emails, &(elem(&1, 1) == "emails"))
    reports = got(Reports)
    assert {stop, "reports"} in reports
    assert Enum.all?(reports, &(elem(&1, 1) == "reports"))
  end

  test "custom events: shared ones everywhere, a queue's only there" do
    fresh!(config(), shared())
    for id <- ~w(emails reports plain placed), do: ImmQueue.event(id, :flagged)
    ImmQueue.event("emails", :bounced)
    ImmQueue.event("reports", :delayed)
    ImmQueue.event("placed", :seen)

    for {id, name} <- [{"reports", :bounced}, {"emails", :delayed}, {"plain", :bounced}, {"emails", :nope}] do
      assert_raise ArgumentError, ~r/no custom event/, fn -> ImmQueue.event(id, name) end
    end

    custom = fn name -> for {[:custom, event], id} <- got(name), do: {event, id} end

    assert custom.(Shared) == [
             flagged: "emails",
             flagged: "reports",
             flagged: "plain",
             flagged: "placed",
             bounced: "emails",
             delayed: "reports",
             seen: "placed"
           ]

    assert custom.(Emails) == [flagged: "emails", bounced: "emails"]
    assert custom.(Reports) == [flagged: "reports", delayed: "reports"]
  end

  test "custom measurements and metadata; the library's metadata wins" do
    fresh!(config(), shared())
    ImmQueue.event("emails", :bounced, %{count: 2}, %{reason: "full", id: "fake"})
    assert_received {Emails, [:custom, :bounced], %{count: 2}, metadata}
    assert metadata == %{reason: "full", id: "emails", type: :queue, handler: :phoenix_pubsub, worker: nil, node: node()}
  end

  test "a failing handler" do
    log =
      capture_log(fn ->
        fresh!([entry("emails", custom: [:bounced], handlers: [Broken, Emails])])
        for n <- 1..2, do: send_message("emails", %{n: n})
        assert runs() |> starts() |> payloads() == [1, 2]
        for _ <- 1..2, do: ImmQueue.event("emails", :bounced)
      end)

    assert log =~ "broken handler"
    events = got(Emails)
    for event <- [[:message, :stop], [:custom, :bounced]], do: assert(Enum.count(events, &(&1 == {event, "emails"})) == 2)
  end

  test "a restart takes the new config, and none attaches nothing" do
    fresh!(config(), shared())
    boot!([entry("emails", custom: [:bounced])], events: [])
    ImmQueue.event("emails", :bounced)
    assert got(Emails) == [] and got(Shared) |> Enum.filter(&match?({[:custom, _], _}, &1)) == []
    boot!([entry("emails", custom: [:renamed], handlers: [Reports])])
    assert_raise ArgumentError, fn -> ImmQueue.event("emails", :bounced) end
    ImmQueue.event("emails", :renamed)
    assert_received {Reports, [:custom, :renamed], _, _}
  end

  test "bad config stops startup" do
    for events <- [[handlers: [NotThere]], [handlers: [Enum]], [custom: ["text"]], [other: 1]] do
      Application.delete_env(:imm_queue, :events)
      assert {:error, {error, _}} = boot([entry("emails", events)])
      assert Exception.message(error) =~ "emails"
      assert {:error, {error, _}} = boot([entry("emails", [])], events: events)
      assert Exception.message(error) =~ ":events"
    end
  end

  test "an event happens on the server that runs the job" do
    config = [entry("emails", custom: [:bounced], handlers: [Emails]) ++ [run_on: :cluster]]
    fresh!(config)
    {_peer, node} = Peers.start()
    Peers.boot(node, config)
    for n <- 1..10, do: send_message("emails", %{n: n, sleep: 20})
    ran = runs() |> starts() |> Enum.map(&elem(&1, 3)) |> Enum.frequencies()

    stops = fn stops, acc ->
      receive do
        {Emails, [:message, :stop], _, %{node: at}} -> stops.(stops, [at | acc])
      after
        300 -> acc
      end
    end

    assert Enum.frequencies(stops.(stops, [])) == ran
    :erpc.call(node, ImmQueue, :event, ["emails", :bounced])
    assert_receive {Emails, [:custom, :bounced], _, %{node: ^node}}
  end

  test "Q1 to Q3, then dedicated and back: same events and handlers" do
    events = [events: [custom: [:bounced], handlers: [Emails]]]
    name = node() |> to_string() |> String.split("@") |> hd()
    [q1] = ImmQueue.Plan.get(:q1)
    dedicated = Keyword.merge(q1, run_on: :dedicated_phoenix, options: [query: {name, "localhost"}])
    steps = [q1] ++ ImmQueue.Plan.get(:q2) ++ ImmQueue.Plan.get(:q3) ++ [dedicated, q1]

    fresh!([q1 ++ events], shared())

    for step <- steps do
      boot!([step ++ events], shared())
      Process.sleep(500)
      send_message("emails", %{n: 1})
      runs()
      ImmQueue.event("emails", :bounced)
      ImmQueue.event("emails", :flagged)
      expected = [{[:message, :stop], "emails"}, {[:custom, :bounced], "emails"}, {[:custom, :flagged], "emails"}]
      for name <- [Emails, Shared], do: assert(expected -- got(name) == [])
    end
  end
end
