defmodule ImmQueue.Handlers.PhoenixPubSub.Coordinator do
  @moduledoc "One consumer's waiting messages. Enforces order per lane, concurrency and delays."
  use GenServer

  alias ImmQueue.{Channel, Message, Runner}
  alias ImmQueue.Handlers.PhoenixPubSub, as: Handler

  def start_link({_channel, name, _workers} = args),
    do: GenServer.start_link(__MODULE__, args, name: via(name))

  def stats(name), do: GenServer.call(via(name), :stats, 1000)

  defp via(name), do: {:via, Registry, {ImmQueue.Registry, name}}

  @impl true
  def init({channel, name, workers}) do
    Phoenix.PubSub.subscribe(ImmQueue.PubSub, Handler.topic(name))
    :pg.join(ImmQueue.Group, name, self())
    # lanes: messages waiting behind each busy or ready lane. ready: lanes that can start.
    {:ok,
     %{
       channel: channel,
       name: name,
       workers: workers,
       lanes: %{},
       ready: :queue.new(),
       running: %{},
       delayed: 0
     }}
  end

  @impl true
  def handle_info({:imm_queue_message, encoded}, state),
    do: {:noreply, accept(state, Message.decode(encoded))}

  def handle_info({:due, message}, state),
    do: {:noreply, accept(%{state | delayed: state.delayed - 1}, message)}

  # The task's reply, then its end
  def handle_info({ref, _result}, state) when is_reference(ref), do: {:noreply, state}

  def handle_info({:DOWN, ref, :process, _pid, _reason}, state) do
    {lane, running} = Map.pop(state.running, ref)
    {:noreply, %{state | running: running} |> release(lane) |> start_ready()}
  end

  @impl true
  def handle_call(:stats, _from, state) do
    waiting = state.lanes |> Map.values() |> Enum.sum_by(&:queue.len/1)
    {:reply, %{waiting: waiting + state.delayed, running: map_size(state.running)}, state}
  end

  defp accept(state, message) do
    case Message.wait_ms(message) do
      0 ->
        state |> enqueue(message) |> start_ready()

      ms ->
        Process.send_after(self(), {:due, message}, min(ms, 4_000_000_000))
        %{state | delayed: state.delayed + 1}
    end
  end

  defp enqueue(state, message) do
    lane = Channel.lane(state.channel, message) || make_ref()

    case state.lanes do
      %{^lane => queue} ->
        %{state | lanes: %{state.lanes | lane => :queue.in(message, queue)}}

      lanes ->
        %{
          state
          | lanes: Map.put(lanes, lane, :queue.from_list([message])),
            ready: :queue.in(lane, state.ready)
        }
    end
  end

  defp release(state, lane) do
    case :queue.is_empty(state.lanes[lane]) do
      true -> %{state | lanes: Map.delete(state.lanes, lane)}
      false -> %{state | ready: :queue.in(lane, state.ready)}
    end
  end

  defp start_ready(state) do
    max = Channel.max_concurrency(state.channel)

    with true <- is_nil(max) or map_size(state.running) < max,
         {{:value, lane}, ready} <- :queue.out(state.ready) do
      {{:value, message}, rest} = :queue.out(state.lanes[lane])
      task = start_task(state, message)

      state = %{
        state
        | ready: ready,
          lanes: %{state.lanes | lane => rest},
          running: Map.put(state.running, task.ref, lane)
      }

      start_ready(state)
    else
      _ -> state
    end
  end

  defp start_task(%{channel: channel, name: name, workers: workers}, message),
    do:
      Task.Supervisor.async_nolink({ImmQueue.Tasks, run_node(channel, name)}, Runner, :run, [
        channel,
        workers,
        message
      ])

  defp run_node(%{run_on: :server}, _name), do: node()

  defp run_node(%{run_on: :cluster}, name),
    do:
      ImmQueue.Group |> :pg.get_members(name) |> Enum.map(&node/1) |> Enum.uniq() |> Enum.random()
end
