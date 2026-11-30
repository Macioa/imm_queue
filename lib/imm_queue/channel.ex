defmodule ImmQueue.Channel do
  @moduledoc "A config entry with every default filled in."

  @type t :: %__MODULE__{}
  defstruct [:id, :type, :handler, :run_on, :delivery, :resilience, workers: [], options: []]

  @doc "Independent readers: one for a queue, one per worker otherwise. Each is `{name, workers}`."
  def consumers(%{type: :queue, workers: workers, id: id}), do: [{id, workers}]
  def consumers(%{workers: workers, id: id}), do: Enum.map(workers, &{"#{id}.#{&1.id}", [&1]})

  @doc "Does this server run the workers? A dedicated queue runs only on servers named in its `query`."
  def runs_here?(%{run_on: :dedicated_phoenix, options: options}) do
    {name, _dns} = options[:query]
    node() |> to_string() |> String.split("@") |> hd() == name
  end

  def runs_here?(_channel), do: true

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
