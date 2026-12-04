if ImmQueue.Compiled.handler?(:rabbitmq) do
  defmodule ImmQueue.Handlers.RabbitMQ do
    @moduledoc """
    RabbitMQ on BroadwayRabbitMQ. Each channel is a direct exchange. Unordered consumers have one queue.
    Ordered ones have a queue per partition (`options: [partitions: 8]`) with a single active consumer.
    Connect with `config :imm_queue, rabbitmq: [connection: ...]`.
    """
    @behaviour ImmQueue.Handler

    alias Broadway.Message, as: BroadwayMessage
    alias ImmQueue.{Channel, Config, Message, Pipeline}
    alias ImmQueue.Handlers.RabbitMQ.Publisher

    @own_options [:policy, :partitions, :arguments, :broadway]
    @partitions 8
    # Queue arguments are 32-bit. Longer delays take several steps.
    @max_delay_ms 3_000_000_000
    @attempt "imm-attempt"

    @impl true
    def child_specs(channel) do
      publisher = %{id: {Publisher, channel.id}, start: {Publisher, :start_link, [channel]}}

      consumers =
        for {name, workers} <- Channel.running_consumers(channel) do
          %{id: {__MODULE__, name}, type: :supervisor, start: {__MODULE__, :start_link, [channel, name, workers]}}
        end

      [publisher | consumers]
    end

    def start_link(channel, name, workers) do
      queues = queues(channel, name)
      ordered? = Channel.ordered?(channel)
      concurrency = if ordered?, do: length(queues), else: Pipeline.concurrency(channel)

      producer =
        [qos: [prefetch_count: if(ordered?, do: 1, else: concurrency)]]
        |> Keyword.merge(channel |> Config.options() |> Keyword.drop([:declare | @own_options]))
        |> Keyword.merge(
          queue: hd(queues),
          metadata: [:headers, :routing_key],
          on_failure: :reject_and_requeue,
          after_connect: &declare(channel, &1),
          merge_options: fn index -> [queue: Enum.at(queues, index)] end
        )

      Pipeline.start_link(
        [
          name: name,
          channel: channel,
          workers: workers,
          producer: {BroadwayRabbitMQ.Producer, producer},
          producers: length(queues),
          concurrency: concurrency,
          decode: &decode/1,
          # RabbitMQ has no ordered retry, so ordered messages wait in place
          in_place: ordered?,
          retry: fn message, decoded, attempt, ms -> retry(channel, name, message, decoded, attempt, ms) end,
          wait: fn message, decoded, ms -> retry(channel, name, message, decoded, 0, ms) end
        ] ++ if(ordered?, do: [partition_by: &partition_index/1], else: [])
      )
    end

    @impl true
    def details(channel, rates), do: Pipeline.Load.details(channel, rates)

    @impl true
    def publish(channel, message) do
      case Message.wait_ms(message) do
        0 -> Publisher.publish(channel, channel.id, partition(channel, message), Message.encode(message), [])
        ms -> delay(channel, queue(channel, channel.id, message), message, 1, ms)
      end
    end

    @impl true
    def stats(channel) do
      counts = for {name, _} <- Channel.consumers(channel), queue <- queues(channel, name), do: Publisher.message_count(channel, queue)
      if Enum.all?(counts, &is_integer/1), do: %{waiting: Enum.sum(counts)}, else: :not_available
    end

    @doc "Creates the exchange, and every consumer's queues, so nothing published is lost."
    def declare(channel, amqp) do
      :ok = AMQP.Exchange.declare(amqp, channel.id, :direct, durable: true)

      for {name, _} <- Channel.consumers(channel), {queue, key} <- Enum.zip(queues(channel, name), partitions(channel)) do
        {:ok, _} = AMQP.Queue.declare(amqp, queue, declaration(channel))
        :ok = AMQP.Queue.bind(amqp, queue, channel.id, routing_key: key)
      end

      :ok
    end

    def declare_delay(amqp, queue, ms) do
      name = "#{queue}.delay.#{ms}"

      {:ok, _} =
        AMQP.Queue.declare(amqp, name,
          durable: true,
          arguments: [
            {"x-message-ttl", :long, ms},
            {"x-expires", :long, ms + 60_000},
            {"x-dead-letter-exchange", :longstr, ""},
            {"x-dead-letter-routing-key", :longstr, queue}
          ]
        )

      name
    end

    defp declaration(channel) do
      options = Config.options(channel)
      declare = options[:declare] || []

      ttl =
        if channel.delivery.ttl_seconds && !options[:policy], do: [{"x-message-ttl", :long, channel.delivery.ttl_seconds * 1000}], else: []

      single = if Channel.ordered?(channel), do: [{"x-single-active-consumer", :bool, true}], else: []
      arguments = ttl ++ single ++ (options[:arguments] || []) ++ (declare[:arguments] || [])
      [durable: true] |> Keyword.merge(declare) |> Keyword.put(:arguments, arguments)
    end

    defp partitions(%{delivery: %{ordering: :unordered}}), do: ["all"]
    defp partitions(%{delivery: %{ordering: :global_fifo}}), do: ["global"]
    defp partitions(channel), do: Enum.map(1..partition_count(channel), &to_string(&1 - 1))

    defp partition_count(channel), do: Config.options(channel)[:partitions] || @partitions

    defp partition(%{delivery: %{ordering: :partitioned_fifo}} = channel, message),
      do: to_string(:erlang.phash2(message.partition_key, partition_count(channel)))

    defp partition(channel, _message), do: hd(partitions(channel))

    defp queues(%{delivery: %{ordering: :unordered}}, name), do: [name]
    defp queues(channel, name), do: Enum.map(partitions(channel), &"#{name}.#{&1}")

    defp queue(%{delivery: %{ordering: :unordered}}, name, _message), do: name
    defp queue(channel, name, message), do: "#{name}.#{partition(channel, message)}"

    # The routing key is the partition, or the queue name after a delay
    defp partition_index(%{metadata: %{routing_key: key}}) do
      case key |> String.split(".") |> List.last() |> Integer.parse() do
        {index, ""} -> index
        _ -> 0
      end
    end

    defp decode(%{data: data, metadata: %{headers: headers}}) do
      attempt = if is_list(headers), do: Enum.find_value(headers, 1, fn {key, _, value} -> key == @attempt && value end), else: 1
      {Message.decode(data), attempt}
    end

    # Immediate redelivery stays in RabbitMQ. A delayed one moves to a delay queue, and this copy is acked.
    defp retry(channel, name, broadway_message, message, attempt, ms) do
      case delay(channel, queue(channel, name, message), message, attempt + 1, ms) do
        :ok -> BroadwayMessage.configure_ack(broadway_message, on_failure: :ack)
        _ -> BroadwayMessage.configure_ack(broadway_message, on_failure: :reject_and_requeue)
      end
    end

    defp delay(channel, queue, message, attempt, ms) do
      headers = [{@attempt, :long, attempt}]
      # Rounded so that few delay queues exist
      ms = min(ceil(ms / 100) * 100, @max_delay_ms)

      case ms do
        0 -> Publisher.publish(channel, "", queue, Message.encode(message), headers: headers)
        ms -> Publisher.publish_delayed(channel, queue, ms, Message.encode(message), headers: headers)
      end
    end
  end
end
