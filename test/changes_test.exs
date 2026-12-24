defmodule ImmQueue.ChangesTest do
  use ExUnit.Case, async: true
  alias ImmQueue.{Changes, Config}

  @q [id: "c", type: :queue, workers: [A]]
  @d [[id: "d", type: :queue, workers: [A], handler: :rabbitmq]]
  @g [[id: "d", type: :queue, workers: [A], handler: :google_pubsub]]
  @log [id: "c", type: :logstream, workers: [A]]
  @ps [id: "c", type: :pub_sub, workers: [A]]

  def on(handler, extra \\ []), do: Keyword.merge(@q, [handler: handler] ++ extra)

  defp compare(old, new, rest \\ []) do
    load = fn entry -> [entry | rest] |> Config.validate!() |> Map.new(&{&1.id, &1}) end
    Changes.compare(load.(old), load.(new))
  end

  defp check(expected, setting, old, new, rest \\ []) do
    found = compare(old, new, rest)
    assert Enum.any?(found, fn {kind, text} -> kind == expected and text =~ ~s("c" #{inspect(setting)}) end), inspect(found)
  end

  test "blocked" do
    check(:block, :type, @q, Keyword.put(@ps, :workers, [A]))
    for h <- [:sqs, :google_pubsub, :service_bus], do: check(:block, :ordering, on(h), on(h, delivery: [ordering: :partitioned_fifo]))
    global = on(:rabbitmq, delivery: [ordering: :global_fifo])
    check(:block, :ordering, on(:rabbitmq), global)
    check(:block, :ordering, global, on(:rabbitmq))
    check(:block, :ordering, @log ++ [delivery: [ordering: :partitioned_fifo]], @log ++ [delivery: [ordering: :global_fifo]])
    filtered = fn f -> (@ps ++ [handler: :google_pubsub]) |> Keyword.put(:workers, [[module: A, filter_pattern: f]]) end
    check(:block, :filter_pattern, filtered.("attributes:a"), filtered.("attributes:b"))
    check(:block, :filter_pattern, filtered.("attributes:a"), filtered.(nil))
    check(:block, :dead_letter_id, on(:rabbitmq), on(:rabbitmq, resilience: [dead_letter_id: "d"]), @d)
    check(:block, :ttl_seconds, on(:rabbitmq), on(:rabbitmq, delivery: [ttl_seconds: 5]))
    check(:block, :arguments, on(:rabbitmq), on(:rabbitmq, options: [arguments: [{"x-max-priority", :long, 5}]]))
    check(:block, :guarantee, on(:google_pubsub), on(:google_pubsub, delivery: [guarantee: :exactly_once]))
    check(:block, :guarantee, on(:google_pubsub, delivery: [guarantee: :exactly_once]), on(:google_pubsub))
  end

  test "warned" do
    check(:warn, :id, @q, Keyword.put(@q, :id, "renamed"))
    check(:warn, :handler, @q, on(:oban))
    check(:warn, :ordering, @log, @log ++ [delivery: [ordering: :partitioned_fifo]])
    policy = [options: [policy: true]]
    check(:warn, :ttl_seconds, on(:rabbitmq, policy), on(:rabbitmq, policy ++ [delivery: [ttl_seconds: 5]]))
    check(:warn, :dead_letter_id, on(:rabbitmq, policy), on(:rabbitmq, policy ++ [resilience: [dead_letter_id: "d"]]), @d)
    renamed = [[module: A, id: "other"]]
    check(:warn, :worker_id, @log, Keyword.put(@log, :workers, renamed))

    for h <- [:google_pubsub, :rabbitmq],
        do: check(:warn, :worker_id, @ps ++ [handler: h], Keyword.put(@ps, :workers, renamed) ++ [handler: h])

    check(:warn, :worker_module, on(:oban), on(:oban, workers: [B]))
    check(:warn, :start_from, @log, Keyword.put(@log, :workers, [[module: A, start_from: :earliest]]))
    check(:warn, :max_retries, on(:oban), on(:oban, resilience: [max_retries: 2]))
    check(:warn, :ttl_seconds, on(:sqs, delivery: [ttl_seconds: 100]), on(:sqs, delivery: [ttl_seconds: 70]))
  end

  test "durability: warned, also from a snapshot older than the setting" do
    assert [{:warn, w}] = compare(@q, @q ++ [run_on: :cluster])
    assert w =~ ":durability: memory to replicated"
    [old] = ImmQueue.Config.validate!([@q])
    old = %{old | delivery: Map.delete(old.delivery, :durability)}
    [new] = ImmQueue.Config.validate!([@q ++ [run_on: :cluster]])
    assert [{:warn, _}] = ImmQueue.Changes.compare(%{"c" => old}, %{"c" => new})
  end

  test "applied silently" do
    assert [] = compare(@q, @q ++ [run_on: :cluster, delivery: [durability: :memory]])

    for h <- [:phoenix_pubsub, :oban, :sqs, :rabbitmq, :google_pubsub, :service_bus],
        do: assert([] = compare(on(h), on(h, delivery: [max_concurrency: 5])))

    backoff = fn b, ms, max -> on(:oban, resilience: [max_retries: 2, backoff: b, backoff_ms: ms] ++ max) end
    assert [] = compare(backoff.(:fixed, 5, []), backoff.(:jitter, 6, backoff_max_ms: 9))
    assert [] = compare(@log, @log ++ [delivery: [ttl_seconds: 900]])
    assert [] = compare(on(:google_pubsub), on(:google_pubsub, delivery: [ttl_seconds: 900]))
    assert [] = compare(on(:google_pubsub), on(:google_pubsub, resilience: [max_retries: 5, dead_letter_id: "d"]), @g)
    assert [] = compare(on(:sqs, delivery: [ttl_seconds: 70]), on(:sqs, delivery: [ttl_seconds: 100]))
  end
end
