if ImmQueue.Compiled.handler?(:ra) do
  defmodule ImmQueue.Handlers.Ra.Machine do
    @moduledoc """
    One consumer's queue, the same on every member. Must stay deterministic: time comes from the log.

    A job is waiting in its lane, running on a server, or due later. Only the first job of a lane runs.
    """
    @behaviour :ra_machine

    # A message that takes its server down every time must stop
    @max_losses 5
    # How long a finished send is remembered, for sends that are retried
    @sent_ms 60_000
    @snapshot_every 1_000

    @impl true
    def init(%{name: name}) do
      %{
        name: name,
        settings: %{max: 1, recover_ms: 5_000, at_most_once: false},
        seq: 0,
        jobs: %{},
        lanes: %{},
        ready: :queue.new(),
        running: %{},
        due: :gb_sets.new(),
        consumers: %{},
        suspects: %{},
        sent: %{},
        finished: :queue.new(),
        applied: 0,
        members: []
      }
    end

    @impl true
    def version, do: 0

    @impl true
    def which_module(0), do: __MODULE__

    @impl true
    def apply(%{system_time: now, index: index}, command, state) do
      {state, reply, effects} = command(command, forget(state, now), now)
      {state, started} = start_ready(state, [])
      {state, snapshot} = snapshot(%{state | applied: state.applied + 1}, index)
      {state, reply, effects ++ Enum.reverse(started) ++ timer(state, now) ++ snapshot}
    end

    # The new leader watches, and repeats what the old one may not have sent
    @impl true
    def state_enter(:leader, state) do
      watch = for pid <- Map.keys(state.consumers), effect <- watch(pid), do: effect
      sends = for {seq, pid} <- state.running, not is_map_key(state.suspects, pid), do: send_job(state, seq, pid)
      [{:timer, :due, 0} | watch] ++ sends
    end

    def state_enter(_role, _state), do: []

    @impl true
    def overview(state), do: stats(state)

    @doc "Numbers for the dashboard."
    def stats(state) do
      retrying = Enum.count(state.jobs, fn {_, job} -> job.run > 0 and job.due != nil end)

      %{
        waiting: map_size(state.jobs) - map_size(state.running) - retrying,
        running: map_size(state.running),
        retrying: retrying
      }
    end

    @doc "Servers that run its jobs."
    def consumer_nodes(state), do: state.consumers |> Map.keys() |> Enum.map(&node/1) |> Enum.uniq()

    @doc "Members that have had a copy."
    def members(state), do: state.members

    # ------------------------------------------------------------ commands

    defp command({:push, id, encoded, lane, due}, state, now) do
      case is_map_key(state.sent, id) do
        # The same send again, after a timeout
        true ->
          {state, :ok, []}

        false ->
          seq = state.seq + 1
          job = %{id: id, message: encoded, lane: lane || seq, run: 0, attempt: 1, losses: 0, due: nil}
          state = %{state | seq: seq, sent: Map.put(state.sent, id, seq), jobs: Map.put(state.jobs, seq, job)}
          if due && due > now, do: {later(state, seq, due), :ok, []}, else: {enqueue(state, seq), :ok, []}
      end
    end

    defp command({:attach, pid, settings}, state, _now) do
      # A restarted server has a new process
      {state, lost} = state.consumers |> Map.keys() |> Enum.filter(&(node(&1) == node(pid) and &1 != pid)) |> drop(state)
      state = %{state | settings: settings, consumers: Map.put_new(state.consumers, pid, 0), suspects: Map.delete(state.suspects, pid)}
      again = for {seq, ^pid} <- state.running, do: send_job(state, seq, pid)
      {state, :ok, lost ++ watch(pid) ++ again}
    end

    defp command({:member, node}, state, _now), do: {%{state | members: Enum.uniq([node | state.members])}, :ok, []}
    # It left with an empty disk, and joins as new
    defp command({:forget, node}, state, _now), do: {%{state | members: List.delete(state.members, node)}, :ok, []}

    defp command({:settle, seq, run, outcome}, state, now) do
      case state.jobs do
        %{^seq => %{run: ^run} = job} when is_map_key(state.running, seq) ->
          {state |> release(seq) |> settle(seq, job, outcome, now), :ok, []}

        # Already settled by another run
        _ ->
          {state, :ok, []}
      end
    end

    # A lost connection can come back with its jobs done
    defp command({:down, pid, :noconnection}, state, now) when is_map_key(state.consumers, pid),
      do: {put_in(state.suspects[pid], now + state.settings.recover_ms), :ok, []}

    defp command({:down, pid, _reason}, state, _now) do
      {state, effects} = drop([pid], state)
      {state, :ok, effects}
    end

    defp command({:nodeup, node}, state, _now) do
      pids = for pid <- Map.keys(state.consumers), node(pid) == node, do: pid
      state = %{state | suspects: Map.drop(state.suspects, pids)}
      again = for {seq, pid} <- state.running, pid in pids, do: send_job(state, seq, pid)
      {state, :ok, Enum.flat_map(pids, &watch/1) ++ again}
    end

    defp command({:timeout, :due}, state, now) do
      {expired, suspects} = Map.split_with(state.suspects, fn {_, at} -> at <= now end)

      {state, effects} =
        expired |> Map.keys() |> lose(%{state | suspects: Map.merge(suspects, Map.new(expired, fn {pid, _} -> {pid, :infinity} end))})

      {due(state, now), :ok, effects}
    end

    defp command(_other, state, _now), do: {state, :ok, []}

    # ------------------------------------------------------------ outcomes

    # Keeps its lane and its place until it is settled
    defp settle(state, seq, job, {:retry, ms}, now),
      do: state |> put_job(seq, %{job | run: job.run + 1, attempt: job.attempt + 1, losses: 0}) |> wait(seq, ms, now)

    defp settle(state, seq, job, {:again, ms}, now), do: state |> put_job(seq, %{job | run: job.run + 1}) |> wait(seq, ms, now)
    defp settle(state, seq, job, :redeliver, now), do: settle(state, seq, job, {:again, 0}, now)
    defp settle(state, seq, _job, _done_or_failed, now), do: finish(state, seq, now)

    defp wait(state, seq, 0, _now), do: first(state, seq)
    defp wait(state, seq, ms, now), do: later(state, seq, now + ms)

    defp finish(state, seq, now) do
      {%{id: id, lane: lane}, jobs} = Map.pop(state.jobs, seq)
      state = %{state | jobs: jobs, sent: Map.put(state.sent, id, :finished), finished: :queue.in({now, id}, state.finished)}

      case :queue.is_empty(state.lanes[lane]) do
        true -> %{state | lanes: Map.delete(state.lanes, lane)}
        false -> %{state | ready: :queue.in(lane, state.ready)}
      end
    end

    # The consumer is gone for good
    defp drop(pids, state) do
      {state, effects} = lose(pids, state)
      {%{state | consumers: Map.drop(state.consumers, pids), suspects: Map.drop(state.suspects, pids)}, effects}
    end

    # Its running jobs run again elsewhere, or are lost
    defp lose(pids, state) do
      seqs = for {seq, pid} <- state.running, pid in pids, do: seq

      Enum.reduce(Enum.sort(seqs), {state, []}, fn seq, {state, effects} ->
        job = state.jobs[seq]
        lost? = state.settings.at_most_once or job.losses >= @max_losses
        outcome = if lost?, do: :lost, else: :recovered
        effect = {:mod_call, ImmQueue.Handlers.Ra, :interrupted, [job.message, outcome, node(state.running[seq])]}
        state = release(state, seq)
        state = if lost?, do: finish(state, seq, 0), else: state |> put_job(seq, %{job | losses: job.losses + 1}) |> first(seq)
        {state, [effect | effects]}
      end)
    end

    # ------------------------------------------------------------ lanes

    # `lanes` holds the jobs behind the first one. A lane is in `ready` when its first job can start.
    defp enqueue(state, seq) do
      lane = state.jobs[seq].lane

      case state.lanes do
        %{^lane => queue} -> put_in(state.lanes[lane], :queue.in(seq, queue))
        _ -> %{state | lanes: Map.put(state.lanes, lane, :queue.from_list([seq])), ready: :queue.in(lane, state.ready)}
      end
    end

    # Back to the front of its lane
    defp first(state, seq) do
      lane = state.jobs[seq].lane
      %{put_in(state.lanes[lane], :queue.in_r(seq, state.lanes[lane])) | ready: :queue.in_r(lane, state.ready)}
    end

    defp later(state, seq, at), do: %{put_job(state, seq, %{state.jobs[seq] | due: at}) | due: :gb_sets.add({at, seq}, state.due)}

    defp due(state, now) do
      case not :gb_sets.is_empty(state.due) and :gb_sets.smallest(state.due) do
        {at, seq} when at <= now ->
          job = state.jobs[seq]
          state = %{put_job(state, seq, %{job | due: nil}) | due: :gb_sets.delete({at, seq}, state.due)}
          # A retry holds its lane. A delayed message has none yet.
          state = if job.run > 0, do: first(state, seq), else: enqueue(state, seq)
          due(state, now)

        _ ->
          state
      end
    end

    defp start_ready(state, effects) do
      with true <- is_nil(state.settings.max) or map_size(state.running) < state.settings.max,
           [_ | _] = idle <- for({pid, n} <- state.consumers, not is_map_key(state.suspects, pid), do: {n, pid}),
           {{:value, lane}, ready} <- :queue.out(state.ready) do
        {{:value, seq}, rest} = :queue.out(state.lanes[lane])
        # The least busy, ties spread by job. The same on every member.
        {_, pid} = Enum.min_by(idle, fn {n, pid} -> {n, :erlang.phash2({pid, seq})} end)

        state = %{
          state
          | ready: ready,
            lanes: %{state.lanes | lane => rest},
            running: Map.put(state.running, seq, pid),
            consumers: Map.update!(state.consumers, pid, &(&1 + 1))
        }

        start_ready(state, [send_job(state, seq, pid) | effects])
      else
        _ -> {state, effects}
      end
    end

    defp release(state, seq) do
      {pid, running} = Map.pop(state.running, seq)
      consumers = if is_map_key(state.consumers, pid), do: Map.update!(state.consumers, pid, &(&1 - 1)), else: state.consumers
      %{state | running: running, consumers: consumers}
    end

    defp put_job(state, seq, job), do: put_in(state.jobs[seq], job)

    # ------------------------------------------------------------ effects

    defp send_job(state, seq, pid) do
      job = state.jobs[seq]
      {:send_msg, pid, {:imm_queue_job, seq, job.run, job.attempt, job.message}}
    end

    defp watch(pid), do: [{:monitor, :process, pid}, {:monitor, :node, node(pid)}]

    defp timer(state, now) do
      dues = if :gb_sets.is_empty(state.due), do: [], else: [elem(:gb_sets.smallest(state.due), 0)]

      case dues ++ for({_, at} <- state.suspects, is_integer(at), do: at) do
        [] -> []
        times -> [{:timer, :due, max(Enum.min(times) - now, 0)}]
      end
    end

    defp forget(state, now) do
      case :queue.peek(state.finished) do
        {:value, {at, id}} when at < now - @sent_ms ->
          forget(%{state | finished: :queue.drop(state.finished), sent: Map.delete(state.sent, id)}, now)

        _ ->
          state
      end
    end

    # Lets the log before this point be deleted
    defp snapshot(state, index) do
      if state.applied >= max(@snapshot_every, map_size(state.jobs)) do
        state = %{state | applied: 0}
        {state, [{:release_cursor, index, state}]}
      else
        {state, []}
      end
    end
  end
end
