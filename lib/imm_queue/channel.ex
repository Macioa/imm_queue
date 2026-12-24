defmodule ImmQueue.Channel do
  @moduledoc "A config entry with every default filled in."

  require Logger

  @type t :: %__MODULE__{}
  defstruct [
    :id,
    :type,
    :handler,
    :run_on,
    :delivery,
    :resilience,
    process_on: :server,
    max_retries_set?: false,
    workers: [],
    options: [],
    events: [custom: [], handlers: []]
  ]

  @doc "Independent readers: one for a queue, one per worker otherwise. Each is `{name, workers}`."
  def consumers(%{type: :queue, workers: workers, id: id}), do: [{id, workers}]
  def consumers(%{workers: workers, id: id}), do: Enum.map(workers, &{"#{id}.#{&1.id}", [&1]})

  @doc """
  The consumers this release runs: `consumers/1` with only the workers whose module is in it.
  A release of some components lacks the others' workers. Their messages are left to the
  releases that hold them, never run here and failed. Each skipped worker is logged.
  """
  def running_consumers(channel) do
    {present, missing} = Enum.split_with(channel.workers, &Code.ensure_loaded?(&1.module))

    for %{module: module} <- missing,
        do: Logger.info("imm_queue #{inspect(channel.id)}: #{inspect(module)} is not in this release, its messages run elsewhere")

    consumers(%{channel | workers: present}) |> Enum.reject(fn {_name, workers} -> workers == [] end)
  end

  @doc "Does this server run the workers? A dedicated queue runs on its runners, or on servers named in its `query`."
  def runs_here?(%{run_on: :dedicated_phoenix} = channel), do: dedicated_here?(channel, ImmQueue.Config.runner())

  def runs_here?(_channel), do: true

  @doc "Where the workers run: `:server`, `:lambda`, `:cloud_run` or `:container_app` (`config :imm_queue, process_on: [...]`)."
  def process_on(%{process_on: process_on}), do: process_on

  @doc "Do the workers run in a function (Lambda, Cloud Run, a container app) rather than on a server?"
  def function?(channel), do: process_on(channel) != :server

  @doc "Does this server start anything for the channel? A runner leaves shared queues to other servers."
  def starts_here?(_channel, nil), do: true
  def starts_here?(%{run_on: run_on}, _runner), do: run_on in [:server, :dedicated_phoenix]

  defp dedicated_here?(%{id: id}, [_ | _] = runner), do: id in runner[:queues]

  defp dedicated_here?(%{options: options}, nil) do
    {name, _dns} = options[:query]
    node() |> to_string() |> String.split("@") |> hd() == name
  end

  @doc "Messages in one lane run one at a time, in order. `nil` has no order."
  def lane(%{delivery: %{ordering: :unordered}}, _message), do: nil
  def lane(%{delivery: %{ordering: :global_fifo}}, _message), do: "global"
  def lane(%{delivery: %{ordering: :partitioned_fifo}}, %{partition_key: key}), do: key

  def max_concurrency(%{delivery: %{max_concurrency: max}}), do: max
  def ordered?(%{delivery: %{ordering: ordering}}), do: ordering != :unordered
  def at_most_once?(%{delivery: %{guarantee: guarantee}}), do: guarantee == :at_most_once

  @doc "Which of these workers runs the message. Stable, so retries stay on one worker. nil when filtered out."
  def pick_worker(workers, message) do
    case Enum.filter(workers, &ImmQueue.Filter.allows?(&1.filter, message.headers)) do
      [] ->
        nil

      matches ->
        Enum.at(
          matches,
          :erlang.phash2(message.partition_key || message.message_id, length(matches))
        )
    end
  end
end
