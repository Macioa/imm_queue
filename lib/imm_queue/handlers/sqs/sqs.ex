if ImmQueue.Compiled.handler?(:sqs) do
  defmodule ImmQueue.Handlers.SQS do
    @moduledoc """
    SQS queues on BroadwaySQS. Queues are created at startup. Ordered channels use FIFO queues.
    Set `config: [region: ...]` as for BroadwaySQS, and `endpoint:` for anything but AWS.
    `name_prefix: "staging-"` starts every queue's name on AWS.
    """
    @behaviour ImmQueue.Handler

    alias ImmQueue.{Channel, Config, Message}
    alias ImmQueue.Handlers.SQS.{Client, Event}

    @default_retention 345_600

    @impl true
    # Nothing to start when none of the queue's workers is in this release
    def child_specs(channel) do
      if Channel.running_consumers(channel) == [],
        do: [],
        else: [%{id: {__MODULE__, channel.id}, type: :supervisor, start: {__MODULE__, :start_link, [channel]}}]
    end

    # Consuming on a server. Without Broadway (every queue on a function) only publishing is compiled
    if ImmQueue.Compiled.consumer?(:sqs) do
      alias Broadway.Message, as: BroadwayMessage
      alias ImmQueue.Pipeline

      @own_options [:endpoint, :broadway, :name_prefix]
      @max_hide_seconds 43_200

      def start_link(channel) do
        [{name, workers}] = Channel.running_consumers(channel)
        url = setup(channel)

        producer =
          [
            receive_interval: 200,
            wait_time_seconds: 1,
            visibility_timeout: 60,
            # One at a time: a FIFO queue hands out several messages of a group together, which breaks order on retry
            max_number_of_messages: if(Channel.ordered?(channel), do: 1, else: 10)
          ]
          |> Keyword.merge(channel |> Config.options() |> Keyword.drop(@own_options))
          |> Keyword.merge(queue_url: url, attribute_names: :all, config: producer_config(channel))

        Pipeline.start_link(
          name: name,
          channel: channel,
          workers: workers,
          producer: {BroadwaySQS.Producer, producer},
          decode: &decode/1,
          retry: fn message, _decoded, _attempt, ms -> hide(message, ms) end,
          wait: fn message, _decoded, ms -> hide(message, ms) end
        )
      end

      @impl true
      def details(channel, rates), do: Pipeline.Load.details(channel, rates)

      defp decode(%{data: data, metadata: %{attributes: attributes}}) do
        message = Message.decode(data)
        {message, Event.attempt(message, attributes["approximate_receive_count"])}
      end

      defp hide(message, ms), do: BroadwayMessage.configure_ack(message, on_failure: {:nack, min(ceil(ms / 1000), @max_hide_seconds)})

      defp producer_config(channel), do: Keyword.put(Config.options(channel)[:config] || [], :endpoint, endpoint(channel))
    end

    @impl true
    def publish(channel, message) do
      lane = Channel.lane(channel, message)
      fifo = if lane, do: %{"MessageGroupId" => group(lane), "MessageDeduplicationId" => group(message.message_id)}, else: %{}

      case call(channel, "SendMessage", Map.merge(%{"QueueUrl" => url(channel), "MessageBody" => Message.encode(message)}, fifo)) do
        {:ok, _} -> :ok
        error -> error
      end
    end

    @impl true
    def stats(channel) do
      names = ~w(ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible ApproximateNumberOfMessagesDelayed)

      {:ok, %{"Attributes" => numbers}} =
        call(channel, "GetQueueAttributes", %{"QueueUrl" => url(channel), "AttributeNames" => names})

      [waiting, running, delayed] = Enum.map(names, &String.to_integer(numbers[&1] || "0"))
      %{waiting: waiting + delayed, running: running}
    end

    defp setup(channel) do
      fifo = if Channel.ordered?(channel), do: %{"FifoQueue" => "true"}, else: %{}
      {:ok, %{"QueueUrl" => url}} = call(channel, "CreateQueue", %{"QueueName" => queue_name(channel), "Attributes" => fifo})
      retention = channel.delivery.ttl_seconds || @default_retention

      {:ok, _} =
        call(channel, "SetQueueAttributes", %{
          "QueueUrl" => url,
          "Attributes" => %{"MessageRetentionPeriod" => to_string(retention |> max(60) |> min(1_209_600))}
        })

      :persistent_term.put({__MODULE__, channel.id}, url)
      url
    end

    defp url(channel), do: :persistent_term.get({__MODULE__, channel.id}, nil) || setup(channel)

    defp call(channel, action, payload),
      do: Client.call(action, payload, endpoint(channel), Config.options(channel)[:config] || [])

    defp endpoint(channel) do
      options = Config.options(channel)
      options[:endpoint] || "https://sqs.#{options[:config][:region] || System.get_env("AWS_REGION")}.amazonaws.com"
    end

    defp queue_name(channel), do: Event.queue_name(channel)

    # 128 characters, limited set
    defp group(text), do: if(text =~ ~r/^[\w.-]{1,128}$/, do: text, else: :crypto.hash(:sha256, text) |> Base.encode16())
  end
end
