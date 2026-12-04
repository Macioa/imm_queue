defmodule ImmQueue.Handlers.PhoenixPubSub do
  @moduledoc """
  In-memory queues over Phoenix.PubSub. `run_on: :server` keeps work on the publishing node.
  `run_on: :cluster` gives each consumer one coordinating node, which spreads the work over all nodes.
  `run_on: :dedicated_phoenix` runs only on the servers named in `options: [query: {node_name, dns_name}]`.
  """
  @behaviour ImmQueue.Handler

  alias ImmQueue.{Channel, Config, Message}
  alias ImmQueue.Handlers.PhoenixPubSub.Coordinator

  @compile {:no_warn_undefined, DNSCluster}
  @discovery_options [:query, :interval, :connect_timeout, :resolver]

  @impl true
  def child_specs(channel) do
    coordinators =
      for {name, workers} <- Channel.running_consumers(channel), Channel.runs_here?(channel) do
        Supervisor.child_spec({Coordinator, {channel, name, workers}}, id: {Coordinator, name})
      end

    discovery(channel) ++ coordinators
  end

  # DNSCluster connects the servers, and reconnects them
  defp discovery(%{run_on: :dedicated_phoenix, id: id, options: options}) do
    opts =
      options
      |> Keyword.take(@discovery_options)
      |> Keyword.put(:name, Module.concat(DNSCluster, id))
      |> Keyword.put_new(:resolver, ImmQueue.Resolver)

    [Supervisor.child_spec({DNSCluster, opts}, id: {DNSCluster, id})]
  end

  defp discovery(_channel), do: []

  @impl true
  def details(channel, _rates), do: for({state, n} <- stats(channel), do: "#{state} messages: #{n}")

  @impl true
  def publish(channel, message) do
    dispatcher = Config.options(channel)[:dispatcher] || Phoenix.PubSub

    Enum.each(Channel.consumers(channel), fn {name, _workers} ->
      event = {:imm_queue_message, Message.encode(message)}

      case channel.run_on do
        :server ->
          Phoenix.PubSub.local_broadcast(ImmQueue.PubSub, topic(name), event, dispatcher)

        _ ->
          Phoenix.PubSub.direct_broadcast!(
            owner(name),
            ImmQueue.PubSub,
            topic(name),
            event,
            dispatcher
          )
      end
    end)
  end

  @impl true
  def stats(channel) do
    channel
    |> Channel.consumers()
    |> Enum.map(fn {name, _} -> Coordinator.stats(name) end)
    |> Enum.reduce(%{waiting: 0, running: 0}, &Map.merge(&1, &2, fn _, a, b -> a + b end))
  end

  def topic(name), do: "imm_queue:" <> name

  @doc "The node every publisher agrees on for this consumer."
  def owner(name) do
    case :pg.get_members(ImmQueue.Group, name) |> Enum.map(&node/1) |> Enum.uniq() do
      [] -> node()
      nodes -> Enum.max_by(nodes, &:erlang.phash2({name, &1}))
    end
  end
end
