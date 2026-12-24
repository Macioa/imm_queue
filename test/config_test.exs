defmodule ImmQueue.ConfigTest do
  use ExUnit.Case
  alias ImmQueue.Config

  @base [id: "c", type: :queue, workers: [MyApp.SendEmail]]
  @dead [id: "d", type: :queue, workers: [MyApp.DeadEmail]]
  @topic [id: "t", type: :pub_sub]
  @log [id: "l", type: :logstream, workers: [MyApp.Order]]

  test "minimum configs fill in every default" do
    [q, p, l] = Config.validate!([@base, @topic, @log])
    assert {q.handler, q.run_on, q.options} == {:phoenix_pubsub, :server, []}
    assert q.delivery == %{ordering: :unordered, durability: :memory, guarantee: :at_most_once, max_concurrency: 1, ttl_seconds: nil}
    assert q.resilience == %{max_retries: 0, backoff: nil, backoff_ms: 1000, backoff_max_ms: 600_000, dead_letter_id: nil}
    assert {p.handler, p.run_on, p.workers} == {:phoenix_pubsub, :server, []}
    assert {l.handler, l.run_on, l.delivery.guarantee} == {:kafka, nil, :at_least_once}
    assert [%{id: "MyApp.Order", start_from: :latest, filter_pattern: nil}] = l.workers
    [g, o] = Config.validate!([@base ++ [handler: :google_pubsub], @dead ++ [handler: :oban]])
    assert {g.resilience.max_retries, g.resilience.backoff_ms} == {:infinite, 10_000}
    assert o.run_on == :cluster
  end

  test "a dedicated queue runs only on the named server" do
    [own, other] = node() |> to_string() |> String.split("@") |> hd() |> then(&[&1, "other"])
    channel = fn name -> hd(Config.validate!([@base ++ [run_on: :dedicated_phoenix, options: [query: {name, "x.internal"}]]])) end
    assert ImmQueue.Channel.runs_here?(channel.(own))
    refute ImmQueue.Channel.runs_here?(channel.(other))
  end

  describe "runner" do
    @dedicated [[id: "c", type: :queue, workers: [A], run_on: :dedicated_phoenix, options: [query: {"other", "localhost"}]], @topic]

    defp as_runner(opts) do
      Application.put_env(:imm_queue, :runner, opts)
      on_exit(fn -> Application.delete_env(:imm_queue, :runner) end)
    end

    test "children: everything, or only ImmQueue and start" do
      children = [Repo, {PubSub, name: X}, %{id: Cache, start: {Cache, :start_link, []}}, ImmQueue, Endpoint]
      assert ImmQueue.children(children) == children
      as_runner(queues: ["c"])
      assert ImmQueue.children(children) == [ImmQueue]
      as_runner(queues: ["c"], start: [Repo, PubSub])
      assert ImmQueue.children(children) == [Repo, {PubSub, name: X}, ImmQueue]
      as_runner(queues: ["c"], start: [Missing])
      assert_raise ArgumentError, ~r/Missing/, fn -> ImmQueue.children(children) end
    end

    test "runs its queues whatever its node name, and leaves shared queues alone" do
      [dedicated, topic] = Config.validate!(@dedicated)
      refute ImmQueue.Channel.runs_here?(dedicated)
      as_runner(queues: ["c"])
      assert ImmQueue.Channel.runs_here?(dedicated)
      assert ImmQueue.Channel.starts_here?(topic, Config.runner())
      [shared] = Config.validate!([@base ++ [run_on: :cluster]])
      refute ImmQueue.Channel.starts_here?(shared, Config.runner())
    end

    test "refused" do
      channels = Config.validate!(@dedicated)

      for opts <- [[], [queues: "c"], [queues: ["c"], start: "Repo"], [queues: ["c"], other: 1]] do
        as_runner(opts)
        assert_raise ArgumentError, ~r/:runner/, fn -> Config.runner() end
      end

      for queues <- [[], ["nope"], ["t"]] do
        assert_raise ArgumentError, ~r/:runner, :queues/, fn -> Config.check_runner!(channels, queues: queues, start: []) end
      end
    end
  end

  test "accepts every config in the plan" do
    for {_, entries} <- ImmQueue.Plan.configs(), do: assert([_ | _] = Config.validate!(entries))
  end

  q = fn extra -> quote(do: [@base ++ unquote(extra)]) end
  on = fn handler, extra -> quote(do: [@base ++ [handler: unquote(handler)] ++ unquote(extra), @dead ++ [handler: unquote(handler)]]) end

  refused = [
    {:id, quote(do: [[type: :queue, workers: [A]]])},
    {:id, quote(do: [@base, @base])},
    {:dead_letter_id, on.(:oban, resilience: [dead_letter_id: "nope"])},
    {:workers, quote(do: [[id: "c", type: :queue]])},
    {:workers, quote(do: [[id: "c", type: :logstream]])},
    {:filter_pattern, quote(do: [[id: "c", type: :queue, handler: :sqs, workers: [[module: A, filter_pattern: "attributes:x"]]]])},
    {:start_from, quote(do: [[id: "c", type: :pub_sub, workers: [[module: A, start_from: :earliest]]]])},
    {:run_on, q.(handler: :oban, run_on: :server)},
    {:run_on, q.(run_on: :dedicated_phoenix)},
    {:run_on, q.(run_on: :dedicated_phoenix, options: [query: "handler.internal"])},
    {:run_on, q.(handler: :oban, run_on: :dedicated_phoenix)},
    {:guarantee, q.(delivery: [guarantee: :at_least_once])},
    {:ttl_seconds, q.(delivery: [ttl_seconds: 10])},
    {:durability, q.(delivery: [durability: :replicated])},
    {:durability, q.(run_on: :dedicated_phoenix, options: [query: {"a", "b"}], delivery: [durability: :replicated])},
    {:durability, q.(handler: :oban, delivery: [durability: :memory])},
    {:ttl_seconds, q.(run_on: :cluster, delivery: [durability: :memory, ttl_seconds: 10])},
    {:resilience, q.(run_on: :cluster, delivery: [durability: :memory], resilience: [max_retries: 1])},
    {:handler, q.(handler: :ra)},
    {:resilience, q.(resilience: [max_retries: 1])},
    {:max_concurrency, q.(delivery: [ordering: :global_fifo, max_concurrency: 2])},
    {:ordering, q.(handler: :google_pubsub, delivery: [ordering: :global_fifo])},
    {:guarantee, q.(handler: :oban, delivery: [guarantee: :exactly_once])},
    {:resilience, q.(handler: :oban, delivery: [guarantee: :at_most_once], resilience: [max_retries: 1])},
    {:backoff, q.(handler: :oban, resilience: [backoff: :fixed])},
    {:backoff, q.(handler: :oban, resilience: [max_retries: 0, backoff: :fixed])},
    {:backoff_ms, q.(handler: :oban, resilience: [max_retries: 1, backoff_ms: 5])},
    {:backoff_max_ms, q.(handler: :oban, resilience: [max_retries: 1, backoff: :fixed, backoff_max_ms: 5])},
    {:backoff_ms, q.(handler: :oban, resilience: [max_retries: 1, backoff: :jitter, backoff_ms: 50, backoff_max_ms: 5])},
    {:dead_letter_id, on.(:oban, resilience: [max_retries: :infinite, dead_letter_id: "d"])},
    {:max_retries, on.(:google_pubsub, resilience: [max_retries: 3, dead_letter_id: "d"])},
    {:max_retries, on.(:google_pubsub, resilience: [max_retries: 100, dead_letter_id: "d"])},
    {:dead_letter_id, on.(:google_pubsub, resilience: [max_retries: 5])},
    {:backoff, on.(:google_pubsub, resilience: [backoff: :fixed])},
    {:backoff, on.(:google_pubsub, resilience: [backoff: :jitter])},
    {:backoff_max_ms, on.(:google_pubsub, resilience: [backoff: :exponential, backoff_max_ms: 600_001])},
    {:ttl_seconds, q.(handler: :google_pubsub, delivery: [ttl_seconds: 599])},
    {:ttl_seconds, q.(handler: :google_pubsub, delivery: [ttl_seconds: 2_678_401])},
    {:dead_letter_id, quote(do: [@base ++ [handler: :oban, resilience: [max_retries: 1, dead_letter_id: "t"]], @topic])},
    {:max_concurrency, q.(delivery: [max_concurrency: 1.5])},
    {:max_retries, q.(handler: :oban, resilience: [max_retries: "5"])},
    {:ttl_seconds, q.(handler: :oban, delivery: [ttl_seconds: 1.0])}
  ]

  handlers =
    for(
      {:pub_sub, hs} <- [pub_sub: [:oban, :sqs, :service_bus, :kafka]],
      h <- hs,
      do: {:handler, quote(do: [@topic ++ [handler: unquote(h)]])}
    ) ++
      [{:handler, q.(handler: :kafka)}] ++
      for(
        h <- [:phoenix_pubsub, :oban, :sqs, :rabbitmq, :google_pubsub, :service_bus],
        do: {:handler, quote(do: [@log ++ [handler: unquote(h)]])}
      ) ++
      for(h <- [:sqs, :rabbitmq, :google_pubsub, :service_bus], do: {:run_on, q.(handler: h, run_on: :cluster)}) ++
      [{:run_on, quote(do: [@log ++ [run_on: :cluster]])}]

  for {{setting, entries}, index} <- Enum.with_index(refused ++ handlers) do
    test "refuses #{index}: #{setting}" do
      error = assert_raise ArgumentError, fn -> Config.validate!(unquote(entries)) end
      assert error.message =~ inspect(unquote(setting))
    end
  end

  test "filters" do
    ok? = fn text, headers ->
      {:ok, ast} = ImmQueue.Filter.parse(text)
      ImmQueue.Filter.allows?(ast, headers)
    end

    us = %{"region" => "us"}
    assert ok?.(~s(attributes.region = "us"), us)
    refute ok?.(~s(attributes.region = "us"), %{})
    assert ok?.(~s(attributes.region != "eu" AND attributes:region), us)
    assert ok?.(~s[hasPrefix(attributes.region, "u") AND NOT (attributes:x OR attributes:y)], us)
    refute ok?.(~s(-attributes:region), us)
    assert {:error, _} = ImmQueue.Filter.parse("attributes.region = ")
    assert {:error, _} = ImmQueue.Filter.parse("a b c")
  end
end
