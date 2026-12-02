if ImmQueue.Compiled.handler?(:ra) do
  defmodule ImmQueue.Handlers.Ra do
    @moduledoc """
    Replicated queues (Raft), one group per consumer. `config :imm_queue, ra: [nodes: [...]]` names the members.
    A majority of them must be up. Any connected server can send and run workers.
    """
    @behaviour ImmQueue.Handler

    alias ImmQueue.{Channel, Config, Message, Telemetry}
    alias ImmQueue.Handlers.Ra.{Consumer, Machine, Member}

    @system :imm_queue_ra
    @try_ms 2_000
    @tries 5

    @impl true
    def child_specs(channel) do
      for {name, workers} <- Channel.consumers(channel), module <- [Member, Consumer] do
        Supervisor.child_spec({module, {channel, name, workers}}, id: {module, name})
      end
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
    def nodes(channel), do: Config.options(channel)[:nodes]

    # The nearest member first
    def ids(channel, name), do: channel |> nodes() |> Enum.sort_by(&(&1 != node())) |> Enum.map(&{server(name), &1})

    # Ids come from config, so this makes one atom per consumer
    def server(name), do: String.to_atom("imm_queue_ra_" <> name)
  end
end
