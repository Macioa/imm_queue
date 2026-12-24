if ImmQueue.Compiled.handler?(:service_bus) and ImmQueue.Compiled.consumer?(:service_bus) do
  defmodule ImmQueue.Handlers.ServiceBus.Producer do
    @moduledoc """
    Takes messages from a queue as Broadway asks for them, each locked until it is settled.

    An ordered queue has a Service Bus session per key. The producer then holds one session at a time, takes its
    messages one by one, and moves to the next session with messages when it is empty.

    A message to retry later is held here, still locked, and given back when its time comes. Service Bus counts each
    delivery, so its own limit on deliveries holds too.
    """
    use GenStage
    require Logger

    alias ImmQueue.Channel
    alias ImmQueue.Handlers.ServiceBus.Client

    @behaviour Broadway.Producer
    @behaviour Broadway.Acknowledger

    @reconnect_ms 1_000
    # How long an empty session is kept, and how long Service Bus looks for one with messages
    @idle_ms 500
    @next_session_ms 30_000
    @session_filter "com.microsoft:session-filter"
    @session_filter_code 0x137000000C
    # Failed, and may be delivered again
    @give_back {:modified, true, false, %{}}

    @impl true
    def init(opts) do
      channel = opts[:channel]
      Process.flag(:trap_exit, true)
      send(self(), :connect)

      {:producer,
       %{
         channel: channel,
         ordered?: Channel.ordered?(channel),
         open: nil,
         link: nil,
         attached?: false,
         demand: 0,
         busy?: false,
         turn: 0,
         held: %{},
         draining?: false
       }}
    end

    @impl true
    def handle_demand(demand, state), do: {:noreply, [], ask(%{state | demand: state.demand + demand})}

    @impl true
    def handle_info(:connect, %{open: nil, draining?: false} = state) do
      case Client.connect(state.channel) do
        {:ok, %{session: session} = open} ->
          Process.monitor(session)
          {:noreply, [], attach(%{state | open: open})}

        {:error, reason} ->
          Logger.warning("imm_queue #{inspect(state.channel.id)}: no connection to Service Bus: #{inspect(reason)}")
          {:noreply, [], reconnect(state)}
      end
    end

    def handle_info({:amqp10_event, {:link, link, :attached}}, %{link: link} = state), do: {:noreply, [], ask(%{state | attached?: true})}
    def handle_info({:amqp10_event, {:link, link, {:detached, reason}}}, %{link: link} = state), do: {:noreply, [], detached(state, reason)}

    def handle_info({:amqp10_msg, link, message}, %{link: link} = state) do
      event = %Broadway.Message{
        data: :amqp10_msg.body_bin(message),
        metadata: %{attempt: :amqp10_msg.header(:delivery_count, message) + 1},
        acknowledger: {__MODULE__, {self(), link}, %{message: message, on_failure: {:nack, 0}}}
      }

      {:noreply, [event], %{state | demand: max(state.demand - 1, 0), busy?: state.ordered?, turn: state.turn + 1}}
    end

    def handle_info({:give_back, key}, state) do
      {{link, message}, held} = Map.pop(state.held, key)
      {:noreply, [], settle(%{state | held: held}, link, message, @give_back)}
    end

    # Nothing came from this session since it was asked: leave it to others and take the next
    def handle_info({:idle, turn}, %{turn: turn, attached?: true, busy?: false, draining?: false} = state) do
      :amqp10_client.detach_link(state.link)
      {:noreply, [], attach(state)}
    end

    def handle_info({:DOWN, _ref, :process, session, _reason}, %{open: %{session: session}} = state), do: {:noreply, [], reconnect(state)}
    def handle_info(_event, state), do: {:noreply, [], state}

    @impl true
    def handle_cast({:settle, link, message, :ack}, state), do: {:noreply, [], settle(state, link, message, :accepted)}
    def handle_cast({:settle, link, message, {:nack, 0}}, state), do: {:noreply, [], settle(state, link, message, @give_back)}

    def handle_cast({:settle, link, message, {:nack, ms}}, state) do
      key = make_ref()
      Process.send_after(self(), {:give_back, key}, ms)
      {:noreply, [], put_in(state.held[key], {link, message})}
    end

    @impl true
    def prepare_for_draining(state) do
      if state.attached?, do: :amqp10_client.stop_receiver_link(state.link)
      {:noreply, [], %{state | draining?: true}}
    end

    @impl true
    def terminate(_reason, state) do
      for {_key, {link, message}} <- state.held, do: :amqp10_client.settle_msg(link, message, @give_back)
      if state.open, do: Client.close(state.open)
    end

    @impl true
    def ack({producer, link}, successful, failed) do
      for %{acknowledger: {_, _, %{message: message}}} <- successful, do: GenStage.cast(producer, {:settle, link, message, :ack})

      for %{acknowledger: {_, _, %{message: message, on_failure: outcome}}} <- failed,
          do: GenStage.cast(producer, {:settle, link, message, outcome})

      :ok
    end

    @impl true
    def configure(_ref, data, options), do: {:ok, Map.merge(data, Map.new(options))}

    defp settle(state, link, message, outcome) do
      :amqp10_client.settle_msg(link, message, outcome)
      if link == state.link, do: ask(%{state | busy?: false}), else: state
    end

    defp ask(%{attached?: true, busy?: false, draining?: false, demand: demand} = state) when demand > 0 do
      :amqp10_client.flow_link_credit(state.link, if(state.ordered?, do: 1, else: demand), :never)
      if state.ordered?, do: Process.send_after(self(), {:idle, state.turn}, @idle_ms)
      state
    end

    defp ask(state), do: state

    defp attach(%{channel: channel, open: %{session: session}} = state) do
      {filter, properties} = if state.ordered?, do: next_session(), else: {%{}, %{}}
      name = "receive-#{System.unique_integer([:positive])}"

      {:ok, link} =
        :amqp10_client.attach_receiver_link(session, name, Client.queue_name(channel), :unsettled, :none, filter, properties)

      %{state | link: link, attached?: false, busy?: false}
    end

    defp next_session,
      do: {%{@session_filter => {:filter, @session_filter_code, :null}}, %{"com.microsoft:timeout" => {:uint, @next_session_ms}}}

    # Before it opened, an ordered link closes when no session had messages in time
    defp detached(%{ordered?: true, attached?: false, draining?: false} = state, _reason), do: attach(state)

    defp detached(state, reason) do
      Logger.info("imm_queue #{inspect(state.channel.id)}: Service Bus closed the link: #{inspect(reason)}")
      Client.close(state.open)
      reconnect(state)
    end

    defp reconnect(state) do
      Process.send_after(self(), :connect, @reconnect_ms)
      %{state | open: nil, link: nil, attached?: false, busy?: false}
    end
  end
end
