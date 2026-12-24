defmodule ImmQueue.Changes do
  @moduledoc """
  Compares the config with the last one this server started with (`config :imm_queue, snapshot_path:`,
  default `.imm_queue/<node>.snapshot`). Unsafe changes refuse to start, risky ones are logged.
  """
  require Logger

  alias ImmQueue.Config

  # x-max-priority, x-queue-type and the other declaration settings
  @rabbit_declaration [:declare, :arguments, :partitions]

  def check!(channels) do
    current = Map.new(channels, &{&1.id, &1})
    previous = read()
    findings = compare(previous, current)

    case for {:block, reason} <- findings, do: reason do
      [] ->
        :ok

      blocked ->
        raise ArgumentError, "imm_queue config change refused:\n" <> Enum.join(blocked, "\n")
    end

    for {:warn, reason} <- findings, do: Logger.warning("imm_queue config change: " <> reason)
    write(current)
  end

  def compare(previous, current) do
    removed = Map.keys(previous) -- Map.keys(current)
    added = Map.keys(current) -- Map.keys(previous)

    renamed =
      for id <- removed, removed != [] and added != [] do
        {:warn, "#{inspect(id)} :id: removed while #{inspect(added)} was added. If this is a rename, old messages stay behind"}
      end

    renamed ++
      for {id, old} <- previous, new = current[id], finding <- channel(old, new), do: finding
  end

  defp channel(%{type: a} = old, %{type: b}) when a != b,
    do: [block(old, :type, "#{a} to #{b}. Recreate the channel under a new id")]

  defp channel(%{handler: a} = old, %{handler: b}) when a != b and :ra in [a, b] and :phoenix_pubsub in [a, b],
    do: [
      warn(
        old,
        :durability,
        "#{Map.get(old.delivery, :durability, :memory)} to #{if b == :ra, do: :replicated, else: :memory}. Waiting messages are not moved"
      )
    ]

  defp channel(%{handler: a} = old, %{handler: b}) when a != b,
    do: [warn(old, :handler, "#{a} to #{b}. Messages still waiting on #{a} are not moved")]

  defp channel(old, new), do: ordering(old, new) ++ settings(old, new) ++ workers(old, new)

  # ------------------------------------------------------------ ordering

  defp ordering(%{delivery: %{ordering: same}}, %{delivery: %{ordering: same}}), do: []

  defp ordering(%{handler: handler} = old, _new) when handler in [:sqs, :google_pubsub, :service_bus],
    do: [block(old, :ordering, "is fixed on #{handler}")]

  defp ordering(%{handler: :rabbitmq} = old, new) do
    if :global_fifo in [old.delivery.ordering, new.delivery.ordering],
      do: [block(old, :ordering, "global_fifo is fixed on rabbitmq")],
      else: [
        warn(
          old,
          :ordering,
          "uses different rabbitmq queues. Messages in the old ones are not moved"
        )
      ]
  end

  defp ordering(%{handler: :kafka} = old, %{delivery: %{ordering: :global_fifo}}) do
    if partitions(old) > 1,
      do: [block(old, :ordering, "global_fifo needs one partition")],
      else: [warn(old, :ordering, "changed")]
  end

  defp ordering(%{handler: :kafka} = old, _new),
    do: [warn(old, :ordering, "messages already written keep their partition")]

  defp ordering(%{handler: :ra} = old, _new), do: [warn(old, :ordering, "waiting jobs keep their old order")]

  defp ordering(_old, _new), do: []

  defp partitions(%{delivery: %{ordering: :global_fifo}}), do: 1
  defp partitions(channel), do: Config.options(channel)[:num_partitions] || 12

  # ------------------------------------------------------------ settings

  defp settings(%{handler: :google_pubsub} = old, new) do
    if :exactly_once in [old.delivery.guarantee, new.delivery.guarantee] and
         old.delivery.guarantee != new.delivery.guarantee,
       do: [block(old, :guarantee, "is fixed on google_pubsub")],
       else: []
  end

  defp settings(%{handler: :rabbitmq} = old, new) do
    fixed =
      for {setting, a, b} <- rabbit_arguments(old, new),
          a != b,
          do: rabbit_argument(old, new, setting)

    declared =
      for key <- @rabbit_declaration,
          old.options[key] != new.options[key],
          do: block(old, key, "is fixed when the rabbitmq queue is declared")

    fixed ++ declared
  end

  defp settings(%{handler: :oban} = old, new) do
    if old.resilience.max_retries != new.resilience.max_retries,
      do: [warn(old, :max_retries, "waiting jobs keep their old limit")],
      else: []
  end

  defp settings(%{handler: :sqs, delivery: %{ttl_seconds: a}} = old, %{
         delivery: %{ttl_seconds: b}
       }) do
    if b && (is_nil(a) or b < a),
      do: [warn(old, :ttl_seconds, "lowering it can delete waiting messages")],
      else: []
  end

  defp settings(_old, _new), do: []

  defp rabbit_arguments(old, new) do
    [
      {:ttl_seconds, old.delivery.ttl_seconds, new.delivery.ttl_seconds},
      {:dead_letter_id, old.resilience.dead_letter_id, new.resilience.dead_letter_id}
    ]
  end

  defp rabbit_argument(old, new, setting) do
    if old.options[:policy] && new.options[:policy],
      do: warn(old, setting, "change the rabbitmq policy to match"),
      else:
        block(
          old,
          setting,
          "is a rabbitmq queue argument. Recreate the queue, or use options: [policy: true]"
        )
  end

  # ------------------------------------------------------------ workers

  defp workers(old, new),
    do:
      Enum.flat_map(old.workers, &worker(old, &1, new.workers)) ++
        worker_ids(old, new) ++ oban_modules(old, new)

  defp worker(channel, worker, workers) do
    case Enum.find(workers, &(&1.id == worker.id)) do
      nil -> []
      same -> filter(channel, worker, same) ++ start_from(channel, worker, same)
    end
  end

  defp filter(%{handler: :google_pubsub} = channel, %{filter_pattern: a, id: id}, %{
         filter_pattern: b
       })
       when a != b,
       do: [block(channel, :filter_pattern, "on worker #{id} is fixed on google_pubsub")]

  defp filter(_channel, _a, _b), do: []

  defp start_from(%{handler: :kafka} = channel, %{start_from: a, id: id}, %{start_from: b})
       when a != b,
       do: [warn(channel, :start_from, "on worker #{id} is ignored once it has a saved position")]

  defp start_from(_channel, _a, _b), do: []

  # One shared queue has no per-worker resources, so only channels with a consumer per worker are at risk
  defp worker_ids(%{handler: handler, type: type} = old, new)
       when handler in [:kafka, :google_pubsub, :rabbitmq] do
    missing = Enum.map(old.workers, & &1.id) -- Enum.map(new.workers, & &1.id)

    if missing != [] and (type != :queue or handler == :google_pubsub),
      do: [
        warn(
          old,
          :worker_id,
          "#{Enum.join(missing, ", ")} is gone. Its position or backlog stays behind"
        )
      ],
      else: []
  end

  defp worker_ids(_old, _new), do: []

  defp oban_modules(%{handler: :oban} = old, new) do
    missing = Enum.map(old.workers, & &1.module) -- Enum.map(new.workers, & &1.module)

    if missing == [],
      do: [],
      else: [
        warn(old, :worker_module, "waiting jobs may have been meant for #{inspect(missing)}")
      ]
  end

  defp oban_modules(_old, _new), do: []

  defp block(channel, setting, reason),
    do: {:block, "#{inspect(channel.id)} #{inspect(setting)}: #{reason}"}

  defp warn(channel, setting, reason),
    do: {:warn, "#{inspect(channel.id)} #{inspect(setting)}: #{reason}"}

  # ------------------------------------------------------------ snapshot

  defp path,
    do:
      Application.get_env(:imm_queue, :snapshot_path) ||
        Path.join(".imm_queue", "#{node()}.snapshot")

  defp read do
    case File.read(path()) do
      {:ok, binary} -> :erlang.binary_to_term(binary)
      {:error, :enoent} -> %{}
    end
  end

  defp write(current) do
    File.mkdir_p!(Path.dirname(path()))
    File.write!(path(), :erlang.term_to_binary(current))
  end
end
