defmodule ImmQueue.Plan do
  @moduledoc "The configs the tests share."

  @emails [id: "emails", type: :queue, workers: [MyApp.SendEmail, MyApp.SendEmailBackup]]
  @five [ordering: :partitioned_fifo, max_concurrency: 5]
  @retry [max_retries: 5, backoff: :exponential, backoff_ms: 1_000, backoff_max_ms: 60_000, dead_letter_id: "emails_dead"]
  @us ~s(attributes.region = "us")
  @placed [id: "order_placed", type: :pub_sub, workers: [MyApp.Welcome, [module: MyApp.Audit, filter_pattern: @us]]]
  @orders [id: "orders", type: :logstream]
  @replay [module: MyApp.Replay, id: "replay", start_from: :earliest]
  @stream @orders ++ [workers: [MyApp.Order, @replay ++ [filter_pattern: @us]], delivery: @five ++ [ttl_seconds: 604_800]]

  def configs do
    %{
      q1: [[id: "emails", type: :queue, workers: [MyApp.SendEmail]]],
      q2: [[id: "emails", type: :queue, workers: [MyApp.SendEmail], run_on: :cluster]],
      q2m: [[id: "emails", type: :queue, workers: [MyApp.SendEmail], run_on: :cluster, delivery: [durability: :memory]]],
      q3: [@emails ++ [run_on: :cluster, delivery: @five]],
      q4: [@emails ++ [handler: :oban, delivery: @five]],
      q5: durable(:oban),
      q6: durable(:sqs),
      q7: durable(:rabbitmq),
      q9: durable(:service_bus),
      q8: [
        [
          id: "emails",
          type: :queue,
          handler: :google_pubsub,
          workers: [[module: MyApp.SendEmail, filter_pattern: @us], MyApp.SendEmailBackup],
          delivery: @five ++ [guarantee: :exactly_once, ttl_seconds: 86_400],
          resilience: [max_retries: 5, backoff: :exponential, dead_letter_id: "emails_dead"]
        ],
        dead(:google_pubsub)
      ],
      p1: [[id: "order_placed", type: :pub_sub]],
      p2: [[id: "order_placed", type: :pub_sub, workers: [MyApp.Welcome, MyApp.Audit]]],
      p3: [@placed ++ [run_on: :cluster]],
      p4: [
        @placed ++ [handler: :rabbitmq, resilience: [max_retries: 5, backoff: :fixed, backoff_ms: 1_000, dead_letter_id: "orders_dead"]],
        [id: "orders_dead", type: :queue, workers: [MyApp.DeadOrder], handler: :rabbitmq]
      ],
      p5: [
        @placed ++
          [
            handler: :google_pubsub,
            delivery: @five ++ [ttl_seconds: 86_400],
            resilience: [max_retries: 5, backoff: :exponential, dead_letter_id: "orders_dead_events"]
          ],
        [id: "orders_dead_events", type: :pub_sub, workers: [MyApp.DeadOrder], handler: :google_pubsub]
      ],
      l1: [@orders ++ [workers: [MyApp.Order]]],
      l2: [@orders ++ [workers: [MyApp.Order, @replay]]],
      l3: [@stream],
      l4: [
        @stream ++
          [resilience: [max_retries: 5, backoff: :jitter, backoff_ms: 1_000, backoff_max_ms: 60_000, dead_letter_id: "orders_dead_log"]],
        [id: "orders_dead_log", type: :logstream, workers: [MyApp.DeadOrder]]
      ],
      o1: [[id: "emails", type: :queue, workers: [MyApp.SendEmail], handler: :sqs, options: [wait_time_seconds: 20]]]
    }
  end

  def get(name), do: Map.fetch!(configs(), name)

  defp durable(handler), do: [@emails ++ [handler: handler, delivery: @five ++ [ttl_seconds: 86_400], resilience: @retry], dead(handler)]
  defp dead(handler), do: [id: "emails_dead", type: :queue, workers: [MyApp.DeadEmail], handler: handler]
end
