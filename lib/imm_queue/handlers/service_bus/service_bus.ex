if ImmQueue.Compiled.handler?(:service_bus) do
  defmodule ImmQueue.Handlers.ServiceBus do
    @moduledoc """
    Azure Service Bus queues, over AMQP 1.0. Ordered channels use sessions, and delayed messages are scheduled.
    Set `config :imm_queue, service_bus: [connection_string: ...]`. `name_prefix: "staging-"` starts every queue's name.

    Queues are created at startup when the connection string has the Manage right.
    """
    @behaviour ImmQueue.Handler

    alias ImmQueue.Handlers.ServiceBus.{Client, Publisher}

    @impl true
    def child_specs(channel), do: [setup_spec(channel) | publish_specs(channel)] ++ consumer_specs(channel)

    @impl true
    def publish_specs(channel), do: [Publisher.child_spec(channel)]

    @impl true
    def publish(channel, message), do: Publisher.publish(channel, message)

    @impl true
    # Service Bus counts a running message as active, so it is among the waiting
    def stats(channel) do
      %{"Active" => active, "Scheduled" => scheduled, "DeadLetter" => dead} = Client.counts(channel)
      %{waiting: active + scheduled, dead: dead}
    end

    @doc "Creates the queue. Runs once, before the pipeline."
    def setup(channel) do
      Client.put_queue(channel)
      :ignore
    end

    defp setup_spec(channel), do: %{id: {__MODULE__, :setup, channel.id}, start: {__MODULE__, :setup, [channel]}, restart: :temporary}

    # Consuming, on a server or in a container app. Without Broadway only publishing is compiled
    if ImmQueue.Compiled.consumer?(:service_bus) do
      alias Broadway.Message, as: BroadwayMessage
      alias ImmQueue.{Channel, Message, Pipeline}
      alias ImmQueue.Handlers.ServiceBus.Producer

      # A held message must be given back before its five-minute lock ends
      @max_hold_ms 240_000

      @doc "The channel's pipeline, when one of its workers is in this release."
      def consumer_specs(channel) do
        for {name, workers} <- Channel.running_consumers(channel),
            do: %{id: {__MODULE__, name}, type: :supervisor, start: {__MODULE__, :start_link, [channel, name, workers]}}
      end

      def start_link(channel, name, workers) do
        Pipeline.start_link(
          name: name,
          channel: channel,
          workers: workers,
          producer: {Producer, channel: channel},
          # On an ordered queue each producer works one key
          producers: if(Channel.ordered?(channel), do: Pipeline.concurrency(channel), else: 1),
          decode: &{Message.decode(&1.data), &1.metadata.attempt},
          retry: fn message, _decoded, _attempt, ms -> hold(message, ms) end,
          wait: fn message, _decoded, ms -> hold(message, ms) end
        )
      end

      @impl true
      def details(channel, rates), do: Pipeline.Load.details(channel, rates)

      defp hold(message, ms), do: BroadwayMessage.configure_ack(message, on_failure: {:nack, min(ceil(ms), @max_hold_ms)})
    else
      def consumer_specs(_channel), do: []
    end
  end
end
