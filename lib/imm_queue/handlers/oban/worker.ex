if ImmQueue.Compiled.handler?(:oban) do
  defmodule ImmQueue.Handlers.Oban.Worker do
    @moduledoc false
    use Oban.Worker

    alias ImmQueue.{Config, Message, Retry, Runner}
    alias ImmQueue.Handlers.Oban, as: Handler

    @poll_ms 25
    @polls 20

    @impl true
    def perform(job), do: wait_turn(job, @polls)

    # Recorded errors, not Oban attempts: a server that died mid-message is not a failure
    @impl true
    def backoff(job) do
      channel = Config.fetch!(job.args["channel"])
      ceil(Retry.delay_ms(channel.resilience, length(job.errors) + 1) / 1000)
    end

    # Running jobs finish soon, so wait briefly. Otherwise give the slot back.
    defp wait_turn(job, polls) do
      case Handler.blocked_by(job) do
        nil ->
          run(job)

        "executing" when polls > 0 ->
          Process.sleep(@poll_ms)
          wait_turn(job, polls - 1)

        _ ->
          {:snooze, 1}
      end
    end

    defp run(job) do
      message = Message.from_map(job.args)
      channel = Config.fetch!(message.channel)

      case Runner.run(channel, channel.workers, message, attempt: length(job.errors) + 1, limit: channel.id) do
        :done -> :ok
        :failed -> {:cancel, :failed}
        {:retry, _ms} -> {:error, :retry}
        :redeliver -> {:snooze, 1}
      end
    end
  end
end
