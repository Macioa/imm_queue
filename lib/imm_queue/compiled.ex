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
  @brokers [:sqs, :rabbitmq, :google_pubsub, :kafka]

  @doc "The handler an entry runs on. Clustered phoenix_pubsub entries are replicated, on Ra."
  def handler(entry) do
    entry = Map.new(entry)
    delivery = entry[:delivery] || []

    cond do
      entry[:type] == :logstream -> entry[:handler] || :kafka
      entry[:handler] in [nil, :phoenix_pubsub] and entry[:run_on] == :cluster and delivery[:durability] != :memory -> :ra
      true -> entry[:handler] || @default_handlers[entry[:type]]
    end
  end

  def handler?(handler), do: Enum.member?(used(), handler) and Code.ensure_loaded?(Map.fetch!(@dependencies, handler))
  defp used, do: @entries |> Enum.map(&handler/1) |> Enum.uniq()

  def broadway?, do: Enum.any?(@brokers, &handler?/1)
  def default_handler(type), do: Map.get(@default_handlers, type)
end
