defmodule ImmQueue.Handlers.PhoenixPubSub.Coordinator do
  @moduledoc "One consumer's waiting messages. Enforces order per lane, concurrency and delays."
  use GenServer

  alias ImmQueue.{Channel, Config, Ledger, Message, Runner, Telemetry}
  alias ImmQueue.Handlers.PhoenixPubSub, as: Handler

  # A message that takes its server down every time must stop
  @max_recoveries 5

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

  # The task's reply: it ran
  def handle_info({ref, _result}, state) when is_map_key(state.running, ref) do
    Process.demonitor(ref, [:flush])
    {:noreply, finish(state, ref)}
  end

  # Its end without a reply: its server went down, or stopped
  def handle_info({:DOWN, ref, :process, pid, reason}, state) when is_map_key(state.running, ref) do
    job = state.running[ref]

    cond do
      node(pid) == node() ->
        {:noreply, finish(state, ref)}

      recoverable?(state.channel) ->
        # A lost connection can come back with the job done
        wait = if reason == :noconnection, do: Config.nodes()[:recover_after_ms], else: 0
        Process.send_after(self(), {:recover, ref}, wait)
        {:noreply, state}

      true ->
        interrupted(state, job, :lost)
        {:noreply, finish(state, ref)}
    end
  end

  def handle_info({:recover, ref}, state) when is_map_key(state.running, ref) do
    job = state.running[ref]

    cond do
      Ledger.settled?(key(state, job.message)) ->
        {:noreply, finish(state, ref)}

      job.recoveries >= @max_recoveries ->
        interrupted(state, job, :lost)
        {:noreply, finish(state, ref)}

      true ->
        interrupted(state, job, :recovered)
        # Keeps its lane and its place
        running = Map.delete(state.running, ref)
        {:noreply, start_task(%{state | running: running}, job.lane, job.message, job.recoveries + 1)}
    end
  end

  def handle_info(_late, state), do: {:noreply, state}

  @impl true
  def handle_call(:stats, _from, state) do
    waiting = state.lanes |> Map.values() |> Enum.sum_by(&:queue.len/1)
    {:reply, %{waiting: waiting + state.delayed, running: map_size(state.running)}, state}
  end

  defp finish(state, ref) do
    {job, running} = Map.pop(state.running, ref)
    %{state | running: running} |> release(job.lane) |> start_ready()
  end

  defp recoverable?(channel), do: not Channel.at_most_once?(channel)
  defp key(%{name: name}, message), do: {name, message.delivery_id}

  defp interrupted(%{channel: channel, workers: workers}, job, outcome),
    do: channel |> Telemetry.metadata(Channel.pick_worker(workers, job.message)) |> Telemetry.interrupted(outcome, job.node)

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
      state = %{state | ready: ready, lanes: %{state.lanes | lane => rest}}
      state |> start_task(lane, message, 0) |> start_ready()
    else
      _ -> state
    end
  end

  defp start_task(state, lane, message, recoveries) do
    task = state.channel |> run_node(state.name) |> task(state, message)
    job = %{lane: lane, message: message, node: node(task.pid), recoveries: recoveries}
    put_in(state.running[task.ref], job)
  end

  # A server can go down before this one hears of it. The job has not started there, so it runs here.
  defp task(node, state, message) do
    async(node, state, message)
  catch
    :exit, _ when node != node() -> async(node(), state, message)
  end

  defp async(node, %{channel: channel, workers: workers} = state, message),
    do: Task.Supervisor.async_nolink({ImmQueue.Tasks, node}, __MODULE__, :run, [channel, workers, message, key(state, message)])

  @doc "One delivery, on the server that runs it."
  def run(channel, workers, message, key) do
    if recoverable?(channel),
      do: Ledger.once(key, fn -> Runner.run_in_place(channel, workers, message) end),
      else: Runner.run(channel, workers, message)
  end

  defp run_node(%{run_on: :server}, _name), do: node()

  defp run_node(_channel, name),
    do: ImmQueue.Group |> :pg.get_members(name) |> Enum.map(&node/1) |> Enum.uniq() |> Enum.random()
end
