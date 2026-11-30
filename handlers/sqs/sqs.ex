defmodule ImmQueue.Handlers.SQS do
  @moduledoc """
  SQS queues on BroadwaySQS. Queues are created at startup. Ordered channels use FIFO queues.
  Set `config: [region: ...]` as for BroadwaySQS, and `endpoint:` for anything but AWS.
  """
  @behaviour ImmQueue.Handler

  alias BroadwaySQS.ReqClient.Request
  alias Broadway.Message, as: BroadwayMessage
  alias ImmQueue.{Channel, Config, Message, Pipeline}

  @own_options [:endpoint, :broadway]
  @max_hide_seconds 43_200
  @default_retention 345_600

  @impl true
  def child_specs(channel), do: [%{id: {__MODULE__, channel.id}, type: :supervisor, start: {__MODULE__, :start_link, [channel]}}]

  def start_link(channel) do
    [{name, workers}] = Channel.consumers(channel)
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

  defp decode(%{data: data, metadata: %{attributes: attributes}}) do
    message = Message.decode(data)
    {message, max(attributes["approximate_receive_count"] - delay_receives(message), 1)}
  end

  # A delayed message is received once per 12 hours before it is due
  defp delay_receives(%{delay_until: nil}), do: 0

  defp delay_receives(%{delay_until: iso, published_at: published}) do
    {:ok, at, _} = DateTime.from_iso8601(iso)
    ceil(max(DateTime.to_unix(at, :millisecond) - published, 0) / (@max_hide_seconds * 1000))
  end

  defp hide(message, ms), do: BroadwayMessage.configure_ack(message, on_failure: {:nack, min(ceil(ms / 1000), @max_hide_seconds)})

  defp call(channel, action, payload), do: Request.call("AmazonSQS." <> action, payload, request_options(channel))

  defp request_options(channel) do
    options = Config.options(channel)
    config = options[:config] || []
    {credentials, config} = Keyword.split(config, [:access_key_id, :secret_access_key, :token])
    config = Keyword.put(config, :endpoint, endpoint(channel))
    if credentials == [], do: config, else: Keyword.put(config, :credentials, credentials)
  end

  defp endpoint(channel) do
    options = Config.options(channel)
    options[:endpoint] || "https://sqs.#{options[:config][:region] || System.get_env("AWS_REGION")}.amazonaws.com"
  end

  defp producer_config(channel), do: Keyword.put(Config.options(channel)[:config] || [], :endpoint, endpoint(channel))

  defp queue_name(channel) do
    name = String.replace(channel.id, ~r/[^\w-]/, "-")
    if Channel.ordered?(channel), do: name <> ".fifo", else: name
  end

  # 128 characters, limited set
  defp group(text), do: if(text =~ ~r/^[\w.-]{1,128}$/, do: text, else: :crypto.hash(:sha256, text) |> Base.encode16())
end
