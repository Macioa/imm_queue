defmodule ImmQueue.Compiled do
  @moduledoc "Which handlers to compile: those the config uses, when their dependency is present."

  @entries Application.compile_env(:imm_queue, :queues_and_streams, [])
  @default_handlers %{queue: :phoenix_pubsub, pub_sub: :phoenix_pubsub, logstream: :kafka}
  @dependencies %{
    oban: Oban,
    ra: :ra,
    sqs: BroadwaySQS.Producer,
    rabbitmq: BroadwayRabbitMQ.Producer,
    google_pubsub: BroadwayCloudPubSub.Producer,
    kafka: BroadwayKafka.Producer
  }
  @used @entries |> Enum.map(&(&1[:handler] || @default_handlers[&1[:type]])) |> Enum.uniq()
  @brokers [:sqs, :rabbitmq, :google_pubsub, :kafka]

  def handler?(handler), do: Enum.member?(@used, handler) and Code.ensure_loaded?(Map.fetch!(@dependencies, handler))
  def broadway?, do: Enum.any?(@brokers, &handler?/1)
  def default_handler(type), do: Map.get(@default_handlers, type)
end
