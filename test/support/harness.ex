defmodule ImmQueue.Harness do
  @moduledoc "Starts ImmQueue on a config, and collects what the workers do."

  def boot(entries, extra \\ []) do
    stop()
    for {key, value} <- extra, do: Application.put_env(:imm_queue, key, value)
    Application.put_env(:imm_queue, :queues_and_streams, entries)
    Application.put_env(:imm_queue, :snapshot_path, snapshot())
    Process.flag(:trap_exit, true)
    :global.re_register_name(:imm_collector, self())
    ImmQueue.start_link()
  end

  def boot!(entries, extra \\ []) do
    {:ok, pid} = boot(entries, extra)
    pid
  end

  def fresh!(entries, extra \\ []) do
    File.rm(snapshot())
    boot!(entries, extra)
  end

  def stop do
    if pid = Process.whereis(ImmQueue), do: Supervisor.stop(pid, :normal, 60_000)
  catch
    :exit, _ -> :ok
  end

  def snapshot, do: Path.join(System.tmp_dir!(), "imm_queue_test_#{System.pid()}.snapshot")

  def send_message(id, payload \\ %{}, extra \\ []) do
    key = extra[:partition_key] || "k"

    {:ok, message_id} =
      ImmQueue.publish(id, Map.merge(%{payload: payload, headers: %{"region" => "us"}, partition_key: key}, Map.new(extra)))

    message_id
  end

  @doc "Every run until `quiet` ms pass without one: `[{event, module, message, node, time}]`"
  def runs(quiet \\ 500, acc \\ [], killed \\ []) do
    receive do
      {event, _module, _message, _node, _time} = run when event in [:start, :finish] ->
        runs(quiet, [run | acc], killed)

      {:killed?, id, pid} ->
        send(pid, id in killed)
        runs(quiet, acc, [id | killed])
    after
      quiet -> Enum.reverse(acc)
    end
  end

  def starts(runs), do: Enum.filter(runs, &(elem(&1, 0) == :start))
  def payloads(runs), do: Enum.map(runs, &elem(&1, 2).payload["n"])
  def by(runs, module), do: Enum.filter(runs, &(elem(&1, 1) == module))

  def max_parallel(runs) do
    runs
    |> Enum.sort_by(fn {event, _, _, _, time} -> {time, event == :start} end)
    |> Enum.scan(0, fn run, n -> if elem(run, 0) == :start, do: n + 1, else: n - 1 end)
    |> Enum.max(fn -> 0 end)
  end

  def ordered_per_key?(runs) do
    runs
    |> starts()
    |> Enum.group_by(&elem(&1, 2).partition_key, &elem(&1, 2).payload["n"])
    |> Enum.all?(fn {_key, ns} -> ns == Enum.sort(ns) end)
  end
end
