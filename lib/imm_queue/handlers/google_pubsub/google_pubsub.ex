if ImmQueue.Compiled.handler?(:google_pubsub) do
  defmodule ImmQueue.Handlers.GooglePubSub do
    @moduledoc """
    Google Pub/Sub on BroadwayCloudPubSub. Retries, backoff and dead letters are the subscription's own.
    Set `config :imm_queue, google_pubsub: [project: ..., goth: MyApp.Goth]`. Without `goth`, the token comes from the
    platform's metadata server. `name_prefix: "staging-"` starts every topic's and subscription's name.
    """
    @behaviour ImmQueue.Handler

    alias ImmQueue.{Channel, Config, Message}

    @base_url "https://pubsub.googleapis.com"
    @default_retention 604_800

    @impl true
    def child_specs(channel) do
      consumers =
        for {name, workers} <- Channel.running_consumers(channel) do
          %{id: {__MODULE__, name}, type: :supervisor, start: {__MODULE__, :start_link, [channel, name, workers]}}
        end

      [Supervisor.child_spec({Finch, name: finch(channel)}, id: {Finch, channel.id}) | [setup_spec(channel) | consumers]]
    end

    @impl true
    # Terraform owns the topic and the push subscription, so only the HTTP pool starts
    def publish_specs(channel), do: [Supervisor.child_spec({Finch, name: finch(channel)}, id: {Finch, channel.id})]

    defp setup_spec(channel), do: %{id: {__MODULE__, :setup, channel.id}, start: {__MODULE__, :setup, [channel]}, restart: :temporary}

    @doc "Creates the topic and subscriptions. Runs once, before the pipelines."
    def setup(channel) do
      target = channel.resilience.dead_letter_id && Config.fetch!(channel.resilience.dead_letter_id)
      if target, do: create(channel, target, false)
      create(channel, channel, true)
      :ignore
    end

    # Consuming on a server. Without Broadway (every queue on a function) only publishing is compiled
    if ImmQueue.Compiled.consumer?(:google_pubsub) do
      alias Broadway.Message, as: BroadwayMessage
      alias ImmQueue.Pipeline

      @own_options [:project, :name_prefix, :broadway, :subscription_settings, :topic_settings]

      def start_link(channel, name, workers) do
        ordered? = Channel.ordered?(channel)

        producer =
          [receive_interval: 200, max_number_of_messages: if(ordered?, do: 1, else: 10)]
          |> Keyword.merge(channel |> Config.options() |> Keyword.drop(@own_options))
          |> Keyword.merge(subscription: path(channel, "subscriptions", name), on_failure: {:nack, 0}, finch: finch(channel))

        Pipeline.start_link(
          [
            name: name,
            channel: channel,
            workers: workers,
            producer: {BroadwayCloudPubSub.Producer, producer},
            native_dead_letter: true,
            decode: &decode(channel, &1),
            # The subscription's retry policy sets the delay
            retry: fn message, _decoded, _attempt, _ms -> BroadwayMessage.configure_ack(message, on_failure: {:nack, 0}) end
          ] ++ if(ordered?, do: [partition_by: &:erlang.phash2(&1.metadata.orderingKey)], else: [])
        )
      end

      @impl true
      def details(channel, rates), do: Pipeline.Load.details(channel, rates)

      # publishTime, because Google's own dead-lettering republishes the original body
      defp decode(channel, %{data: data, metadata: metadata}) do
        published = metadata.publishTime && DateTime.to_unix(metadata.publishTime, :millisecond)
        message = Message.decode(data)
        message = %{message | channel: channel.id, published_at: published || message.published_at}
        {message, max(metadata.deliveryAttempt || 1, 1)}
      end
    end

    @impl true
    def publish(channel, message) do
      body = %{data: Base.encode64(Message.encode(message)), attributes: message.headers}
      body = if Channel.ordered?(channel), do: Map.put(body, :orderingKey, message.partition_key), else: body

      case request(channel, :post, "/v1/" <> path(channel, "topics", channel.id) <> ":publish", %{messages: [body]}) do
        {:ok, 200, _} -> :ok
        other -> {:error, other}
      end
    end

    # Cloud Monitoring holds the backlog, so stats/1 is not implemented and the backlog is "not available"

    defp create(client, channel, update?) do
      settings = Config.options(channel)[:topic_settings] || %{}
      expect(request(client, :put, "/v1/" <> path(channel, "topics", channel.id), settings), [200, 409])

      for {name, workers} <- Channel.consumers(channel) do
        url = "/v1/" <> path(channel, "subscriptions", name)
        mutable = if update?, do: mutable(channel), else: %{}
        fixed = fixed(channel, workers)

        with {:ok, 409, _} <- expect(request(client, :put, url, Map.merge(fixed, mutable)), [200, 409]), true <- update? do
          fields = Enum.join(Map.keys(mutable) ++ (["retryPolicy", "deadLetterPolicy"] -- Map.keys(mutable)), ",")
          body = %{subscription: Map.put(mutable, :name, path(channel, "subscriptions", name)), updateMask: fields}
          expect(request(client, :patch, url, body), [200])
        end
      end
    end

    defp fixed(channel, workers) do
      filter = if channel.type == :pub_sub, do: hd(workers).filter_pattern

      %{topic: path(channel, "topics", channel.id), ackDeadlineSeconds: 60, enableMessageOrdering: Channel.ordered?(channel)}
      |> Map.merge(if(filter, do: %{filter: filter}, else: %{}))
      |> Map.merge(if(channel.delivery.guarantee == :exactly_once, do: %{enableExactlyOnceDelivery: true}, else: %{}))
      |> Map.merge(Config.options(channel)[:subscription_settings] || %{})
    end

    defp mutable(%{resilience: resilience} = channel) do
      retry =
        case resilience.backoff do
          nil -> %{}
          _ -> %{"retryPolicy" => %{minimumBackoff: seconds(resilience.backoff_ms), maximumBackoff: seconds(resilience.backoff_max_ms)}}
        end

      dead =
        case resilience.dead_letter_id do
          nil -> %{}
          id -> %{"deadLetterPolicy" => %{deadLetterTopic: path(channel, "topics", id), maxDeliveryAttempts: resilience.max_retries + 1}}
        end

      %{"messageRetentionDuration" => "#{channel.delivery.ttl_seconds || @default_retention}s"} |> Map.merge(retry) |> Map.merge(dead)
    end

    defp seconds(ms), do: "#{ms / 1000}s"

    defp expect({:ok, status, _} = response, statuses) do
      if status in statuses, do: response, else: raise("google_pubsub: #{inspect(response)}")
    end

    defp expect(error, _statuses), do: raise("google_pubsub: #{inspect(error)}")

    defp request(channel, method, url, body) do
      options = Config.options(channel)
      {:ok, token} = token(options)
      headers = [{"authorization", "Bearer #{token}"}, {"content-type", "application/json"}]

      case method |> Finch.build((options[:base_url] || @base_url) <> url, headers, Jason.encode!(body)) |> Finch.request(finch(channel)) do
        {:ok, %{status: status, body: body}} -> {:ok, status, body}
        error -> error
      end
    end

    defp token(options) do
      case options[:token_generator] do
        {module, function, args} -> apply(module, function, args)
        nil -> goth(options[:goth])
      end
    end

    # No Goth configured: the platform's own service account, from the metadata server (Cloud Run, GKE, GCE)
    defp goth(nil), do: with({:ok, %{token: token}} <- Goth.Token.fetch(%{source: {:metadata, []}}), do: {:ok, token})
    defp goth(name), do: with({:ok, %{token: token}} <- Goth.fetch(name), do: {:ok, token})

    # Names must start with a letter and have no spaces
    defp path(channel, kind, name) do
      project = Config.options(channel)[:project] || raise "set config :imm_queue, google_pubsub: [project: ...]"
      "projects/#{project}/#{kind}/#{Config.cloud_name(channel, name)}"
    end

    defp finch(channel), do: Module.concat(ImmQueue.Finch, channel.id)
  end
end
