defmodule ImmQueue.Ledger do
  @moduledoc """
  Runs each delivery once. Asking again gives the first run's result. A delivery is `{consumer, delivery_id}`, the same on every copy of a message.
  One server, picked from the key, grants each claim. Every server keeps a copy, so any of them can take over.
  """
  use GenServer

  alias ImmQueue.Config

  @sweep_ms 60_000
  @retries 50

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Run `fun` unless the delivery is settled. Waits for a run that is still going."
  def once(key, fun) do
    case claim(key) do
      :granted ->
        result = fun.()
        settle(key, result)
        result

      {:settled, result} ->
        result
    end
  end

  @doc "Has any server this one knows of settled it?"
  def settled?(key), do: match?([{_, {:settled, _}, _}], :ets.lookup(__MODULE__, key))

  defp claim(key, dead \\ nil) do
    case call(key, {:claim, key, self(), dead}) do
      {:running, pid} ->
        ref = Process.monitor(pid)

        receive do
          {:DOWN, ^ref, :process, ^pid, _} -> claim(key, pid)
        end

      granted_or_settled ->
        granted_or_settled
    end
  end

  # Also sent from here: the granting server can go down before it shares
  defp settle(key, result) do
    :ok = call(key, {:settle, key, result})
    for pid <- members(), do: send(pid, {:merge, [{key, {:settled, result}, now()}]})
  end

  # The granting server can go down meanwhile. The next one has a copy.
  defp call(key, request, retries \\ @retries) do
    GenServer.call(arbiter(key), request)
  catch
    :exit, _ when retries > 0 ->
      Process.sleep(100)
      call(key, request, retries - 1)
  end

  defp arbiter(key) do
    case members() do
      [] -> __MODULE__
      pids -> Enum.max_by(pids, &:erlang.phash2({key, node(&1)}))
    end
  end

  defp members, do: :pg.get_members(ImmQueue.Group, __MODULE__)

  @impl true
  def init(_) do
    :ets.new(__MODULE__, [:named_table, :protected, read_concurrency: true])
    {_ref, pids} = :pg.monitor(ImmQueue.Group, __MODULE__)
    :pg.join(ImmQueue.Group, __MODULE__, self())
    share(pids)
    :timer.send_interval(@sweep_ms, :sweep)
    {:ok, Config.nodes()[:remember_ms]}
  end

  @impl true
  def handle_call({:claim, key, pid, dead}, _from, state) do
    case :ets.lookup(__MODULE__, key) do
      [{_, {:settled, _} = settled, _}] -> {:reply, settled, state}
      [{_, {:running, other}, _}] when other not in [pid, dead] -> {:reply, {:running, other}, state}
      _ -> {:reply, replicate(key, {:running, pid}, :granted), state}
    end
  end

  def handle_call({:settle, key, result}, _from, state), do: {:reply, replicate(key, {:settled, result}, :ok), state}

  @impl true
  def handle_info({:merge, entries}, state) do
    Enum.each(entries, &merge/1)
    {:noreply, state}
  end

  # Servers that connect exchange what they know
  def handle_info({_ref, :join, __MODULE__, pids}, state) do
    share(pids)
    {:noreply, state}
  end

  def handle_info(:sweep, remember_ms) do
    old = now() - remember_ms
    :ets.select_delete(__MODULE__, [{{:_, {:settled, :_}, :"$1"}, [{:<, :"$1", old}], [true]}])
    for {key, {:running, pid}, at} <- :ets.tab2list(__MODULE__), at < old, gone?(pid), do: :ets.delete(__MODULE__, key)
    {:noreply, remember_ms}
  end

  def handle_info(_, state), do: {:noreply, state}

  defp gone?(pid) when node(pid) == node(), do: not Process.alive?(pid)
  defp gone?(pid), do: node(pid) not in Node.list()

  defp share(pids) do
    entries = :ets.tab2list(__MODULE__)
    for pid <- pids, pid != self(), entries != [], do: send(pid, {:merge, entries})
  end

  defp replicate(key, status, reply) do
    entry = {key, status, now()}
    :ets.insert(__MODULE__, entry)
    for pid <- members(), pid != self(), do: send(pid, {:merge, [entry]})
    reply
  end

  # Settled wins, then the newest claim
  defp merge({key, status, at} = entry) do
    case :ets.lookup(__MODULE__, key) do
      [{_, {:settled, _}, _}] -> :ok
      [{_, {:running, _}, newer}] when newer >= at and elem(status, 0) == :running -> :ok
      _ -> :ets.insert(__MODULE__, entry)
    end
  end

  defp now, do: System.system_time(:millisecond)
end
