defmodule ImmQueue.TestWorker do
  @moduledoc "Records every run with the collector. Payload `do` says how to behave."
  @behaviour ImmQueue.Worker

  defmacro __using__(_) do
    quote do
      @behaviour ImmQueue.Worker
      def perform(message), do: ImmQueue.TestWorker.run(__MODULE__, message)
    end
  end

  @impl true
  def perform(message), do: run(__MODULE__, message)

  def run(module, %{payload: payload} = message) do
    collector = :global.whereis_name(:imm_collector)
    note = fn event -> send(collector, {event, module, message, node(), System.monotonic_time(:millisecond)}) end
    note.(:start)
    Process.sleep(payload["sleep"] || 0)
    result = behave(payload["do"], message, collector)
    note.(:finish)
    result
  end

  defp behave(nil, _, _), do: :ok
  defp behave("fail", _, _), do: {:error, :told_to}
  defp behave("raise", _, _), do: raise("told to")

  defp behave("kill_once", message, collector) do
    send(collector, {:killed?, message.message_id, self()})

    receive do
      true -> :ok
      false -> Process.exit(self(), :kill)
    end
  end
end

for name <- [SendEmail, SendEmailBackup, DeadEmail, Welcome, Audit, DeadOrder, Order, Replay] do
  defmodule Module.concat(MyApp, name) do
    use ImmQueue.TestWorker
  end
end
