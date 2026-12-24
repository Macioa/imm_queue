defmodule ImmQueue.Catalog do
  @moduledoc """
  What the library knows about each handler and each function platform. A new handler starts here.

  | Handler key | Meaning |
  |---|---|
  | `module` | Implements `ImmQueue.Handler` |
  | `types` | The entry types it runs. Empty when config can't name it |
  | `dependency` | The module that must be present to compile it |
  | `producer` | What consuming on a server needs on top. Without it only publishing is compiled |
  | `broker?` | Does it consume through Broadway? |
  | `packages` | The optional packages a release needs for it |
  | `partitions` | How many partitions it makes when the options don't say |

  | Platform key | Meaning |
  |---|---|
  | `handler` | The only handler it can consume |
  | `env` | The environment variable that is set there |
  | `runtime` | The process that takes its messages |
  | `packages` | The optional packages a release needs for it |
  """

  @handlers [
    phoenix_pubsub: %{module: ImmQueue.Handlers.PhoenixPubSub, types: [:queue, :pub_sub], packages: []},
    oban: %{module: ImmQueue.Handlers.Oban, types: [:queue], dependency: Oban, packages: [:oban]},
    sqs: %{
      module: ImmQueue.Handlers.SQS,
      types: [:queue],
      dependency: Req,
      producer: BroadwaySQS.Producer,
      broker?: true,
      packages: [:req, :jason, :aws_credentials, :broadway_sqs]
    },
    rabbitmq: %{
      module: ImmQueue.Handlers.RabbitMQ,
      types: [:queue, :pub_sub],
      dependency: BroadwayRabbitMQ.Producer,
      broker?: true,
      packages: [:broadway_rabbitmq],
      partitions: 8
    },
    google_pubsub: %{
      module: ImmQueue.Handlers.GooglePubSub,
      types: [:queue, :pub_sub],
      dependency: Goth,
      producer: BroadwayCloudPubSub.Producer,
      broker?: true,
      packages: [:goth, :finch, :jason, :broadway_cloud_pub_sub]
    },
    service_bus: %{
      module: ImmQueue.Handlers.ServiceBus,
      types: [:queue],
      dependency: :amqp10_client,
      producer: Broadway,
      broker?: true,
      packages: [:amqp10_client, :broadway, :req]
    },
    kafka: %{
      module: ImmQueue.Handlers.Kafka,
      types: [:logstream],
      dependency: BroadwayKafka.Producer,
      broker?: true,
      packages: [:broadway_kafka],
      partitions: 12
    },
    # A phoenix_pubsub entry with `run_on: :cluster`
    ra: %{module: ImmQueue.Handlers.Ra, types: [], dependency: :ra, packages: [:ra]}
  ]

  @platforms [
    lambda: %{handler: :sqs, env: "AWS_LAMBDA_RUNTIME_API", runtime: ImmQueue.Function.Lambda, packages: [:req]},
    cloud_run: %{handler: :google_pubsub, env: "K_SERVICE", runtime: ImmQueue.Function.Http, packages: [:bandit, :plug]},
    container_app: %{handler: :service_bus, env: "CONTAINER_APP_NAME", runtime: ImmQueue.Function.ContainerApp, packages: []}
  ]

  @default_handlers %{queue: :phoenix_pubsub, pub_sub: :phoenix_pubsub, logstream: :kafka}

  @doc "Every handler's name."
  def handlers, do: Keyword.keys(@handlers)

  @doc "The handlers an entry can name."
  def configurable, do: for({name, %{types: [_ | _]}} <- @handlers, do: name)

  @doc "The handlers that consume through Broadway."
  def brokers, do: for({name, %{broker?: true}} <- @handlers, do: name)

  @doc "What is known about a handler."
  def handler(name), do: Keyword.fetch!(@handlers, name)

  @doc "The handler of an entry that names none."
  def default_handler(type), do: @default_handlers[type]

  @doc "Every function platform's name."
  def platforms, do: Keyword.keys(@platforms)

  @doc "What is known about a function platform."
  def platform(name), do: Keyword.fetch!(@platforms, name)

  @doc "The optional packages of these handlers and platforms. Unknown names have none."
  def packages(names), do: names |> Enum.flat_map(&packages_of/1) |> Enum.uniq()

  defp packages_of(name), do: get_in(@handlers ++ @platforms, [name, :packages]) || []
end
