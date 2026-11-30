if ImmQueue.Compiled.handler?(:rabbitmq) do
  defmodule ImmQueue.Handlers.RabbitMQ.Publisher do
    @moduledoc "One confirmed AMQP channel per config entry. Connects on first use and after a failure."
    use GenServer

    alias ImmQueue.Config
    alias ImmQueue.Handlers.RabbitMQ

    @timeout 15_000

    def start_link(channel), do: GenServer.start_link(__MODULE__, channel, name: via(channel))

    def publish(channel, exchange, key, body, options),
      do: call(channel, fn amqp -> confirmed(amqp, exchange, key, body, options) end)

    def publish_delayed(channel, queue, ms, body, options),
      do: call(channel, fn amqp -> confirmed(amqp, "", RabbitMQ.declare_delay(amqp, queue, ms), body, options) end)

    def message_count(channel, queue), do: call(channel, &AMQP.Queue.message_count(&1, queue))

    defp call(channel, fun) do
      GenServer.call(via(channel), {:with_channel, fun}, @timeout)
    catch
      :exit, reason -> {:error, reason}
    end

    defp via(channel), do: {:via, Registry, {ImmQueue.Registry, {__MODULE__, channel.id}}}

    defp confirmed(amqp, exchange, key, body, options) do
      with :ok <- AMQP.Basic.publish(amqp, exchange, key, body, [persistent: true] ++ options) do
        if AMQP.Confirm.wait_for_confirms(amqp, 10_000) == true, do: :ok, else: {:error, :not_confirmed}
      end
    end

    @impl true
    def init(channel) do
      Process.flag(:trap_exit, true)
      {:ok, %{channel: channel, connection: nil, amqp: nil}, {:continue, :connect}}
    end

    @impl true
    def handle_continue(:connect, state), do: {:noreply, connect(state)}

    @impl true
    def handle_call({:with_channel, fun}, _from, state) do
      state = if state.amqp, do: state, else: connect(state)

      if state.amqp do
        try do
          {:reply, fun.(state.amqp), state}
        catch
          kind, reason -> {:reply, {:error, {kind, reason}}, disconnect(state)}
        end
      else
        {:reply, {:error, :not_connected}, state}
      end
    end

    @impl true
    def handle_info({:DOWN, _, :process, pid, _}, %{amqp: %{pid: pid}} = state), do: {:noreply, disconnect(state)}
    def handle_info(_, state), do: {:noreply, state}

    @impl true
    def terminate(_reason, state), do: disconnect(state)

    defp connect(state) do
      options = Config.options(state.channel)

      with {:ok, connection} <- open(options[:connection] || []),
           {:ok, amqp} <- AMQP.Channel.open(connection) do
        Process.monitor(amqp.pid)
        :ok = AMQP.Confirm.select(amqp)
        :ok = RabbitMQ.declare(state.channel, amqp)
        %{state | connection: connection, amqp: amqp}
      else
        _ -> state
      end
    end

    defp open(connection), do: AMQP.Connection.open(connection)

    defp disconnect(state) do
      if state.connection && Process.alive?(state.connection.pid), do: AMQP.Connection.close(state.connection)
      %{state | connection: nil, amqp: nil}
    catch
      _, _ -> %{state | connection: nil, amqp: nil}
    end
  end
end
