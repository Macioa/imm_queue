defmodule ImmQueue.Config.Defaults do
  @moduledoc "Fills in what an entry leaves out, as an `ImmQueue.Channel`."

  alias ImmQueue.{Channel, Compiled, Filter}

  @run_on %{phoenix_pubsub: :server, oban: :cluster}
  @backoff_ms 1_000
  @google_backoff_ms 10_000
  @backoff_max_ms 600_000

  @doc "The channel of a checked entry."
  def channel(opts) do
    handler = if Compiled.replicated?(opts[:handler], opts[:run_on], opts[:delivery]), do: :ra, else: opts[:handler]

    %Channel{
      id: opts[:id],
      type: opts[:type],
      handler: handler,
      run_on: opts[:run_on] || @run_on[handler],
      workers: Enum.map(opts[:workers], &worker/1),
      options: opts[:options],
      events: opts[:events],
      max_retries_set?: opts[:resilience][:max_retries] != nil,
      delivery: delivery(handler, opts[:delivery]),
      resilience: resilience(handler, opts[:resilience])
    }
  end

  def resilience(handler, set) do
    %{
      max_retries: set[:max_retries] || max_retries(handler),
      backoff: set[:backoff],
      backoff_ms: set[:backoff_ms] || backoff_ms(handler),
      backoff_max_ms: set[:backoff_max_ms] || @backoff_max_ms,
      dead_letter_id: set[:dead_letter_id]
    }
  end

  @doc "A worker's id: its own, or its module's name."
  def worker_id(opts), do: opts[:id] || inspect(opts[:module])

  defp delivery(handler, set) do
    %{
      ordering: set[:ordering],
      durability: durability(handler),
      guarantee: set[:guarantee] || guarantee(handler),
      max_concurrency: max_concurrency(set),
      ttl_seconds: set[:ttl_seconds]
    }
  end

  # nil means no limit, so it is not the same as leaving it out
  defp max_concurrency(set), do: if(set[:ordering] == :global_fifo, do: 1, else: Keyword.get(set, :max_concurrency, 1))

  defp guarantee(:phoenix_pubsub), do: :at_most_once
  defp guarantee(_handler), do: :at_least_once

  defp durability(:ra), do: :replicated
  defp durability(:phoenix_pubsub), do: :memory
  defp durability(_handler), do: nil

  defp max_retries(:google_pubsub), do: :infinite
  defp max_retries(_handler), do: 0

  defp backoff_ms(:google_pubsub), do: @google_backoff_ms
  defp backoff_ms(_handler), do: @backoff_ms

  defp worker(module) when is_atom(module), do: worker(module: module)

  defp worker(opts) do
    {:ok, filter} = Filter.parse(opts[:filter_pattern])

    %{
      module: opts[:module],
      id: worker_id(opts),
      filter_pattern: opts[:filter_pattern],
      filter: filter,
      start_from: opts[:start_from] || :latest
    }
  end
end
