if ImmQueue.Compiled.broadway?() do
  defmodule ImmQueue.Pipeline do
    @moduledoc "The Broadway pipeline every broker handler runs on."
    use Broadway

    alias Broadway.Message
    alias ImmQueue.{Channel, Config, Runner}

    @doc """
    Options: `name`, `channel`, `workers`, `producer` (`{module, opts}`), `decode` (Broadway message to
    `{message, attempt}`), `retry` (how to fail a message that runs again in `ms`), and optionally `in_place`,
    `native_dead_letter`, `wait` (how to postpone a message that is not due), `concurrency`, `producers`,
    `partition_by`. `options: [broadway: [...]]` passes through to `Broadway.start_link/2`.
    """
    def start_link(opts) do
      channel = opts[:channel]
      # A function has no stats to add to
      unless Channel.function?(channel), do: ImmQueue.Pipeline.Load.attach()

      processor =
        [concurrency: opts[:concurrency] || concurrency(channel), max_demand: 1] ++
          if(opts[:partition_by], do: [partition_by: opts[:partition_by]], else: [])

      Broadway.start_link(
        __MODULE__,
        deep_merge(
          [
            name: name(opts[:name]),
            producer: [module: opts[:producer], concurrency: opts[:producers] || 1],
            processors: [default: processor],
            context: Map.new(opts)
          ],
          Config.options(channel)[:broadway] || []
        )
      )
    end

    def name(name), do: Module.concat(ImmQueue.Pipelines, name)

    def concurrency(channel), do: Channel.max_concurrency(channel) || System.schedulers_online() * 2

    @impl true
    def handle_message(_processor, broadway_message, context) do
      {message, attempt} = context.decode.(broadway_message)

      case ImmQueue.Message.wait_ms(message) do
        0 -> handle_due(broadway_message, message, attempt, context)
        ms -> broadway_message |> Message.failed(:not_due) |> context.wait.(message, ms)
      end
    end

    defp handle_due(broadway_message, message, attempt, %{channel: channel} = context) do
      broadway_message = if Channel.at_most_once?(channel), do: Message.ack_immediately(broadway_message), else: broadway_message
      run = if context[:in_place], do: &Runner.run_in_place/4, else: &Runner.run/4
      opts = [attempt: attempt, limit: context.name, native_dead_letter: context[:native_dead_letter]]

      case run.(channel, context.workers, message, opts) do
        :done -> broadway_message
        :failed -> broadway_message |> ack_failure() |> Message.failed(:failed)
        {:retry, ms} -> broadway_message |> Message.failed(:retry) |> context.retry.(message, attempt, ms)
        :redeliver -> broadway_message |> Message.failed(:redeliver) |> context.retry.(message, attempt - 1, 0)
      end
    end

    # Kafka always moves on and has nothing to configure
    defp ack_failure(%{acknowledger: {BroadwayKafka.Acknowledger, _, _}} = message), do: message
    defp ack_failure(%{acknowledger: {Broadway.NoopAcknowledger, _, _}} = message), do: message
    defp ack_failure(message), do: Message.configure_ack(message, on_failure: :ack)

    defp deep_merge(left, right) do
      Keyword.merge(left, right, fn _key, a, b ->
        if Keyword.keyword?(a) and Keyword.keyword?(b), do: deep_merge(a, b), else: b
      end)
    end
  end
end
