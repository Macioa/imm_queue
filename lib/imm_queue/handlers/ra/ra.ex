if ImmQueue.Compiled.handler?(:ra) do
  defmodule ImmQueue.Handlers.Ra do
    @moduledoc """
    Replicated queues: `run_on: :cluster`. One Raft group per consumer, members found from the connected
    servers that run it (`ImmQueue.Handlers.Ra.Member`). A majority must be up. Every one of them can send and run workers.
    """
    @behaviour ImmQueue.Handler

    alias ImmQueue.{Channel, Config, Message, Telemetry}
    alias ImmQueue.Handlers.Ra.{Consumer, Machine, Member}

    @system :imm_queue_ra
    @try_ms 2_000
    @tries 5

    @impl true
    def child_specs(channel) do
      # Every release holds its copy (Member); only one holding the workers runs them (Consumer)
      members =
        for {name, workers} <- Channel.consumers(channel), do: Supervisor.child_spec({Member, {channel, name, workers}}, id: {Member, name})

      consumers =
        for {name, workers} <- Channel.running_consumers(channel),
            do: Supervisor.child_spec({Consumer, {channel, name, workers}}, id: {Consumer, name})

      members ++ consumers
    end

    @impl true
    def publish(channel, message) do
      lane = Channel.lane(channel, message)
      due = if message.delay_until, do: Message.now() + Message.wait_ms(message)
      push = {:push, message.delivery_id, Message.encode(message), lane, due}

      channel
      |> Channel.consumers()
      |> Enum.reduce_while(:ok, fn {name, _}, :ok ->
        case command(channel, name, push) do
          :ok -> {:cont, :ok}
          error -> {:halt, error}
        end
      end)
    end

    @impl true
    def stats(channel) do
      channel
      |> Channel.consumers()
      |> Enum.map(fn {name, _} ->
        # Only with a majority: a leader that lost it still answers its own queries
        {:ok, numbers, _} = :ra.consistent_query(ids(channel, name), {Machine, :stats, []}, 1_000)
        numbers
      end)
      |> Enum.reduce(%{waiting: 0, running: 0, retrying: 0}, &Map.merge(&1, &2, fn _, a, b -> a + b end))
    end

    @impl true
    def details(channel, _rates) do
      for {name, _} <- Channel.consumers(channel) do
        case :ra.members(ids(channel, name), 1_000) do
          {:ok, members, {_, leader}} -> "#{name}: leader #{leader}, members #{Enum.map_join(members, ", ", &elem(&1, 1))}"
          _ -> "#{name}: no majority"
        end
      end
    end

    @doc "Sends are safe to repeat: the queue knows the delivery."
    def command(channel, name, command, tries \\ @tries) do
      case :ra.process_command(ids(channel, name), command, @try_ms) do
        {:ok, :ok, _leader} ->
          :ok

        _ when tries > 1 ->
          Process.sleep(200)
          command(channel, name, command, tries - 1)

        _ ->
          {:error, :no_majority}
      end
    end

    @doc false
    def interrupted(encoded, outcome, node) do
      Task.Supervisor.start_child(ImmQueue.Tasks, fn ->
        message = Message.decode(encoded)
        channel = Config.fetch!(message.channel)
        worker = Channel.pick_worker(channel.workers, message)
        channel |> Telemetry.metadata(worker) |> Telemetry.interrupted(outcome, node)
      end)
    end

    def system, do: @system
    @doc "The servers that run the consumer, this one first. Those without a copy pass a command on."
    def ids(_channel, name) do
      ImmQueue.Group
      |> :pg.get_members(group(name))
      |> Enum.map(&node/1)
      |> Enum.uniq()
      |> Enum.sort_by(&(&1 != node()))
      |> Enum.map(&{server(name), &1})
    end

    def group(name), do: {__MODULE__, name}

    # Ids come from config, so this makes one atom per consumer
    def server(name), do: String.to_atom("imm_queue_ra_" <> name)
  end
end
