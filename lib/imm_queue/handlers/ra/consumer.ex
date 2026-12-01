if ImmQueue.Compiled.handler?(:ra) do
  defmodule ImmQueue.Handlers.Ra.Consumer do
    @moduledoc "Runs the jobs the queue gives this server."
    use GenServer

    alias ImmQueue.{Channel, Config, Ledger, Message, Runner}
    alias ImmQueue.Handlers.Ra, as: Handler

    @attach_ms 15_000
    @retry_ms 500

    def start_link({_channel, _name, _workers} = args), do: GenServer.start_link(__MODULE__, args)

    @impl true
    def init({channel, name, workers}) do
      attach(%{channel: channel, name: name})
      {:ok, %{channel: channel, name: name, workers: workers, running: %{}, refs: %{}}}
    end

    @impl true
    def handle_info({:imm_queue_job, seq, run, attempt, encoded}, state) do
      key = {seq, run}

      # A new leader repeats what is running
      if is_map_key(state.running, key) do
        {:noreply, state}
      else
        args = [state.channel, state.name, state.workers, seq, run, attempt, encoded]
        task = Task.Supervisor.async_nolink(ImmQueue.Tasks, __MODULE__, :run, args)
        {:noreply, %{state | running: Map.put(state.running, key, true), refs: Map.put(state.refs, task.ref, key)}}
      end
    end

    # The attach task is not in refs
    def handle_info({ref, _result}, state) when is_map_key(state.refs, ref) do
      Process.demonitor(ref, [:flush])
      {:noreply, forget(state, ref)}
    end

    # It could not settle, for example because the dead letter queue refused
    def handle_info({:DOWN, ref, :process, _, _reason}, state) when is_map_key(state.refs, ref) do
      {seq, run} = state.refs[ref]
      Task.Supervisor.start_child(ImmQueue.Tasks, __MODULE__, :settle, [state.channel, state.name, seq, run, {:again, 1_000}])
      {:noreply, forget(state, ref)}
    end

    def handle_info(:attach, state) do
      attach(state)
      {:noreply, state}
    end

    def handle_info(_, state), do: {:noreply, state}

    defp forget(state, ref) do
      {key, refs} = Map.pop(state.refs, ref)
      %{state | refs: refs, running: Map.delete(state.running, key)}
    end

    # Outside this process, so that jobs can arrive. Repeated, in case the queue forgot this server.
    defp attach(%{channel: channel, name: name}) do
      consumer = self()

      settings = %{
        max: Channel.max_concurrency(channel),
        at_most_once: Channel.at_most_once?(channel),
        recover_ms: Config.nodes()[:recover_after_ms]
      }

      Task.Supervisor.start_child(ImmQueue.Tasks, fn ->
        case Handler.command(channel, name, {:attach, consumer, settings}, 1) do
          :ok -> Process.send_after(consumer, :attach, @attach_ms)
          _ -> Process.send_after(consumer, :attach, @retry_ms)
        end
      end)
    end

    @doc "One run, once. A repeat gets the first run's outcome."
    def run(channel, name, workers, seq, run, attempt, encoded) do
      message = Message.decode(encoded)
      outcome = Ledger.once({name, message.delivery_id, run}, fn -> Runner.run(channel, workers, message, attempt: attempt) end)
      settle(channel, name, seq, run, outcome)
    end

    # Until a majority has it
    def settle(channel, name, seq, run, outcome) do
      case Handler.command(channel, name, {:settle, seq, run, outcome}) do
        :ok -> :ok
        _ -> settle(channel, name, seq, run, outcome)
      end
    end
  end
end
