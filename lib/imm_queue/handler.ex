defmodule ImmQueue.Handler do
  @moduledoc "Contract for handlers. Only configured handlers are compiled."

  @callback child_specs(ImmQueue.Channel.t()) :: [Supervisor.child_spec()]
  @callback publish(ImmQueue.Channel.t(), ImmQueue.Message.t()) :: :ok | {:error, term}
  @callback stats(ImmQueue.Channel.t()) :: map | :not_available
  @callback details(ImmQueue.Channel.t(), rates :: map) :: [String.t()]
  @optional_callbacks stats: 1, details: 2

  @modules %{
    phoenix_pubsub: ImmQueue.Handlers.PhoenixPubSub,
    oban: ImmQueue.Handlers.Oban,
    ra: ImmQueue.Handlers.Ra,
    sqs: ImmQueue.Handlers.SQS,
    rabbitmq: ImmQueue.Handlers.RabbitMQ,
    google_pubsub: ImmQueue.Handlers.GooglePubSub,
    kafka: ImmQueue.Handlers.Kafka
  }

  # Only the configured handlers exist
  @compile {:no_warn_undefined, Map.values(@modules)}

  def module(%{handler: handler}), do: Map.fetch!(@modules, handler)
  def child_specs(channel), do: module(channel).child_specs(channel)
  def publish(channel, message), do: module(channel).publish(channel, message)

  def stats(channel) do
    if function_exported?(module(channel), :stats, 1),
      do: module(channel).stats(channel),
      else: :not_available
  rescue
    _ -> :not_available
  catch
    :exit, _ -> :not_available
  end

  @doc "Lines for the dashboard's detail panel."
  def details(channel, rates) do
    if function_exported?(module(channel), :details, 2), do: module(channel).details(channel, rates), else: []
  rescue
    _ -> []
  catch
    :exit, _ -> []
  end
end
