defmodule ImmQueue.Compiled do
  @moduledoc "Which handlers to compile: those the config uses, when their dependency is present."

  @entries Application.compile_env(:imm_queue, :queues_and_streams, [])
  @default_handlers %{queue: :phoenix_pubsub, pub_sub: :phoenix_pubsub, logstream: :kafka}
  # What a handler needs to compile. SQS, Pub/Sub and Service Bus publish without Broadway
  @dependencies %{
    oban: Oban,
    ra: :ra,
    sqs: Req,
    rabbitmq: BroadwayRabbitMQ.Producer,
    google_pubsub: Goth,
    service_bus: :amqp10_client,
    kafka: BroadwayKafka.Producer
  }
  # What consuming on a server needs on top
  @producers %{sqs: BroadwaySQS.Producer, google_pubsub: BroadwayCloudPubSub.Producer, service_bus: Broadway}
  # Only the producers present when this library was compiled
  @consuming for {handler, producer} <- @producers, Code.ensure_loaded?(producer), do: handler
  @packages %{
    oban: [:oban],
    ra: [:ra],
    sqs: [:req, :jason, :aws_credentials, :broadway_sqs],
    rabbitmq: [:broadway_rabbitmq],
    google_pubsub: [:goth, :finch, :jason, :broadway_cloud_pub_sub],
    service_bus: [:amqp10_client, :broadway, :req],
    kafka: [:broadway_kafka]
  }
  @platform_packages %{lambda: [:req], cloud_run: [:bandit, :plug], container_app: []}
  @brokers [:sqs, :rabbitmq, :google_pubsub, :service_bus, :kafka]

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

  @doc "Whether the handler was compiled with what consuming on a server needs."
  def consumer?(handler), do: not Map.has_key?(@producers, handler) or handler in @consuming

  @doc """
  The optional packages a release needs: those of the handlers in use, and of the function
  `platforms` (`:lambda`, `:cloud_run`, `:container_app`) its workers run on. A build that drops unused packages keeps them.
  """
  def packages(platforms \\ []) do
    (Enum.flat_map(used(), &Map.get(@packages, &1, [])) ++ Enum.flat_map(platforms, &Map.get(@platform_packages, &1, []))) |> Enum.uniq()
  end

  defp used, do: @entries |> Enum.map(&handler/1) |> Enum.uniq()

  def broadway?, do: Enum.any?(@brokers, &(handler?(&1) and consumer?(&1)))
  def default_handler(type), do: Map.get(@default_handlers, type)
end
