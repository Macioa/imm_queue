if ImmQueue.Compiled.handler?(:kafka) do
  defmodule ImmQueue.Handlers.Kafka do
    @moduledoc """
    Kafka on BroadwayKafka. Each worker is its own consumer group. Topics are created at startup with
    12 partitions (`options: [num_partitions: ..., replication_factor: ...]`), or one for `global_fifo`.
    Connect with `config :imm_queue, kafka: [hosts: ...]`.
    """
    @behaviour ImmQueue.Handler

    alias ImmQueue.{Channel, Config, Message, Pipeline}

    @own_options [:num_partitions, :replication_factor, :topic_config, :broadway]
    @partitions 12
    @hosts [localhost: 9092]

    @impl true
    def child_specs(channel) do
      client = %{id: {__MODULE__, :client, channel.id}, start: {__MODULE__, :start_client, [channel]}}

      consumers =
        for {name, workers} <- Channel.running_consumers(channel) do
          %{id: {__MODULE__, name}, type: :supervisor, start: {__MODULE__, :start_link, [channel, name, workers]}}
        end

      [client | consumers]
    end

    def start_client(channel) do
      create_topic(channel)
      :brod.start_link_client(hosts(channel), client(channel), [auto_start_producers: true] ++ client_config(channel))
    end

    def start_link(channel, name, [worker] = workers) do
      producer =
        [hosts: hosts(channel), receive_interval: 100]
        |> Keyword.merge(channel |> Config.options() |> Keyword.drop(@own_options))
        |> Keyword.merge(group_id: name, topics: [channel.id], offset_reset_policy: worker.start_from)

      # Positions exist from the first start, so a partition without messages yet loses none across a restart
      save_positions(channel, name, worker)

      Pipeline.start_link(
        name: name,
        channel: channel,
        workers: workers,
        producer: {BroadwayKafka.Producer, producer},
        # A partition waits in place, so each needs its own processor. The limiter holds max_concurrency.
        concurrency: partition_count(channel),
        in_place: true,
        decode: &{Message.decode(&1.data), 1}
      )
    end

    @impl true
    def details(channel, rates), do: Pipeline.Load.details(channel, rates)

    @impl true
    def publish(channel, message) do
      key = Channel.lane(channel, message) || ""
      partition = if key == "", do: :random, else: :hash

      case :brod.produce_sync(client(channel), channel.id, partition, key, Message.encode(message)) do
        :ok -> :ok
        {:error, reason} -> {:error, reason}
      end
    end

    @impl true
    def stats(channel) do
      count = partitions(channel)

      lags =
        for {name, [worker]} <- Channel.consumers(channel),
            {partition, position} <- positions(channel, name),
            partition < count,
            into: %{} do
          {:ok, last} = :brod.resolve_offset(hosts(channel), channel.id, partition, :latest, client_config(channel))
          {{worker.id, partition}, max(last - position, 0)}
        end

      positions =
        for {name, [worker]} <- Channel.consumers(channel), {partition, position} <- positions(channel, name), into: %{} do
          {{:position, worker.id, partition}, position}
        end

      lags |> Map.merge(positions) |> Map.put(:lag, lags |> Map.values() |> Enum.sum())
    end

    defp create_topic(channel) do
      ttl = channel.delivery.ttl_seconds
      configs = if ttl, do: [%{name: "retention.ms", value: to_string(ttl * 1000)}], else: []

      topic = %{
        name: channel.id,
        num_partitions: partition_count(channel),
        replication_factor: Config.options(channel)[:replication_factor] || 1,
        assignments: [],
        configs: configs ++ (Config.options(channel)[:topic_config] || [])
      }

      case :brod.create_topics(hosts(channel), [topic], %{timeout: 10_000}, client_config(channel)) do
        :ok -> :ok
        {:error, :topic_already_exists} -> :ok
        {:error, message} when is_binary(message) -> if message =~ "exist", do: :ok, else: raise("kafka: #{message}")
        {:error, reason} -> raise "kafka: #{inspect(reason)}"
      end
    end

    defp save_positions(channel, group, worker) do
      saved = positions(channel, group)
      missing = for p <- 0..(partitions(channel) - 1), not Map.has_key?(saved, p), do: p

      offsets =
        for p <- missing do
          {:ok, offset} = :brod.resolve_offset(hosts(channel), channel.id, p, worker.start_from, client_config(channel))
          {p, offset}
        end

      if offsets != [] and map_size(saved) == 0 do
        :brod_cg_commits.run(client(channel),
          id: group,
          topic: channel.id,
          offsets: offsets,
          retention: -1,
          # As in BroadwayKafka's own groups
          protocol: :roundrobin_v2
        )
      end
    end

    defp positions(channel, group) do
      {:ok, responses} = :brod.fetch_committed_offsets(hosts(channel), client_config(channel), group)

      for %{name: topic, partitions: partitions} <- responses,
          topic == channel.id,
          %{partition_index: p, committed_offset: offset} <- partitions,
          offset >= 0,
          into: %{},
          do: {p, offset}
    end

    defp partitions(channel) do
      {:ok, count} = :brod.get_partitions_count(client(channel), channel.id)
      count
    end

    defp partition_count(%{delivery: %{ordering: :global_fifo}}), do: 1
    defp partition_count(channel), do: Config.options(channel)[:num_partitions] || @partitions

    defp hosts(channel), do: Config.options(channel)[:hosts] || @hosts
    defp client_config(channel), do: Config.options(channel)[:client_config] || []
    defp client(channel), do: Module.concat(ImmQueue.Brod, channel.id)
  end
end
