if ImmQueue.Compiled.handler?(:service_bus) do
  defmodule ImmQueue.Handlers.ServiceBus.Publisher do
    @moduledoc """
    One sending link per queue. It opens on the first message, and again after Service Bus closes it for being idle.
    A send is answered once Service Bus has the message.
    """
    use GenServer

    alias ImmQueue.{Channel, Message}
    alias ImmQueue.Handlers.ServiceBus.Client

    @send_ms 30_000
    @credit_ms 10_000
    # The longest session id Service Bus takes
    @max_session_id 128

    def child_spec(channel), do: %{id: {__MODULE__, channel.id}, start: {__MODULE__, :start_link, [channel]}}
    def start_link(channel), do: GenServer.start_link(__MODULE__, channel, name: name(channel))

    def publish(channel, message) do
      GenServer.call(name(channel), {:send, message}, @send_ms)
    catch
      :exit, reason -> {:error, reason}
    end

    @impl true
    def init(channel), do: {:ok, %{channel: channel, open: nil, waiting: %{}}}

    @impl true
    def handle_call({:send, message}, from, state) do
      tag = Integer.to_string(System.unique_integer([:positive]))

      case open(state) do
        {:ok, state} -> transfer(state, from, tag, amqp(state.channel, message, tag))
        {:error, reason} -> {:reply, {:error, reason}, state}
      end
    end

    @impl true
    def handle_info({:amqp10_disposition, {outcome, tag}}, state) do
      {from, waiting} = Map.pop(state.waiting, tag)
      if from, do: GenServer.reply(from, if(outcome == :accepted, do: :ok, else: {:error, outcome}))
      {:noreply, %{state | waiting: waiting}}
    end

    def handle_info({:amqp10_event, {:link, link, {:detached, reason}}}, %{open: %{link: link}} = state) do
      Client.close(state.open)
      {:noreply, lost(state, reason)}
    end

    def handle_info({:DOWN, _ref, :process, session, reason}, %{open: %{session: session}} = state), do: {:noreply, lost(state, reason)}
    def handle_info(_event, state), do: {:noreply, state}

    defp name(channel), do: {:via, Registry, {ImmQueue.Registry, {__MODULE__, channel.id}}}

    defp open(%{open: nil, channel: channel} = state) do
      with {:ok, %{session: session} = open} <- Client.connect(channel) do
        Process.monitor(session)
        attached(state, open, :amqp10_client.attach_sender_link_sync(session, "send", Client.queue_name(channel), :unsettled))
      end
    end

    defp open(state), do: {:ok, state}

    defp attached(state, open, {:ok, link}), do: {:ok, %{state | open: Map.put(open, :link, link)}}

    defp attached(_state, open, reason) do
      Client.close(open)
      {:error, reason}
    end

    defp transfer(%{open: %{link: link}} = state, from, tag, amqp) do
      case send_msg(link, amqp) do
        :ok -> {:noreply, put_in(state.waiting[tag], from)}
        {:error, reason} -> {:reply, {:error, reason}, state}
      end
    end

    # Service Bus says how many messages a link may send, first just after it opens
    defp send_msg(link, amqp) do
      with {:error, reason} when reason in [:insufficient_credit, :half_attached] <- :amqp10_client.send_msg(link, amqp) do
        receive do
          {:amqp10_event, {:link, ^link, :credited}} -> :amqp10_client.send_msg(link, amqp)
        after
          @credit_ms -> {:error, reason}
        end
      end
    end

    defp lost(state, reason) do
      for {_tag, from} <- state.waiting, do: GenServer.reply(from, {:error, reason})
      %{state | open: nil, waiting: %{}}
    end

    defp amqp(channel, message, tag) do
      amqp = :amqp10_msg.new(tag, Message.encode(message), false)
      amqp = :amqp10_msg.set_headers(%{durable: true}, amqp)
      amqp = :amqp10_msg.set_properties(properties(Channel.lane(channel, message), message), amqp)
      schedule(amqp, Message.wait_ms(message))
    end

    defp properties(nil, message), do: %{message_id: message.message_id}
    defp properties(lane, message), do: %{message_id: message.message_id, group_id: session_id(lane)}

    defp schedule(amqp, 0), do: amqp

    defp schedule(amqp, ms),
      do: :amqp10_msg.set_message_annotations(%{"x-opt-scheduled-enqueue-time" => {:timestamp, Message.now() + ceil(ms)}}, amqp)

    defp session_id(lane), do: if(String.length(lane) <= @max_session_id, do: lane, else: :crypto.hash(:sha256, lane) |> Base.encode16())
  end
end
