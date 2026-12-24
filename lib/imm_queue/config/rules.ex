defmodule ImmQueue.Config.Rules do
  @moduledoc """
  Which options go together. Each group of rules is a list of `{broken?, setting, reason}`, and the first broken one refuses the config.
  """

  import ImmQueue.Config.Schema, only: [refuse!: 3, dedicated!: 2]

  alias ImmQueue.{Catalog, Compiled, Filter}
  alias ImmQueue.Config.Defaults

  @google_ttl_seconds 600..2_678_400
  @google_retries 4..99
  @google_backoff_max_ms 600_000

  @doc "Checks one entry whose handler is filled in, and returns it."
  def check!(opts) do
    workers = Enum.map(opts[:workers], &if(is_atom(&1), do: [module: &1], else: &1))

    refuse_broken!(opts, entry(opts))
    if opts[:run_on] == :dedicated_phoenix, do: dedicated!(opts[:options], opts[:id])
    refuse_broken!(opts, workers(opts, workers))
    Enum.each(workers, &refuse_broken!(opts, worker(opts, &1)))
    refuse_broken!(opts, delivery(opts))
    if memory?(opts), do: refuse_broken!(opts, memory(opts))
    refuse_broken!(opts, durability(opts))
    refuse_broken!(opts, backoff(opts))
    if opts[:handler] == :google_pubsub, do: refuse_broken!(opts, google(opts))
    opts
  end

  @doc "Checks that a channel's messages can go to its `dead_letter_id`. `target` is that channel, nil when there is none."
  def dead_letter!(%{resilience: %{dead_letter_id: nil}}, _target), do: :ok
  def dead_letter!(channel, nil), do: refuse!(channel.id, :dead_letter_id, "names no channel")

  def dead_letter!(%{handler: handler} = channel, %{type: :pub_sub}) when handler != :google_pubsub,
    do: refuse!(channel.id, :dead_letter_id, "can't be a pub_sub outside google_pubsub")

  # Google forwards dead letters itself, so the target must be a Google topic
  def dead_letter!(%{handler: :google_pubsub} = channel, %{handler: handler}) when handler != :google_pubsub,
    do: refuse!(channel.id, :dead_letter_id, "must be a google_pubsub channel")

  def dead_letter!(%{id: id}, %{id: id}), do: refuse!(id, :dead_letter_id, "can't be its own channel")
  def dead_letter!(_channel, _target), do: :ok

  defp refuse_broken!(opts, rules) do
    case Enum.find(rules, fn {broken?, _setting, _reason} -> broken? end) do
      nil -> :ok
      {_broken?, setting, reason} -> refuse!(opts[:id], setting, reason)
    end
  end

  defp entry(opts) do
    {type, handler, run_on} = {opts[:type], opts[:handler], opts[:run_on]}

    [
      {opts[:id] == "", :id, "must not be empty"},
      {type not in Catalog.handler(handler).types, :handler, "#{handler} can't run a #{type}"},
      {run_on && handler not in [:phoenix_pubsub, :oban], :run_on, "is not allowed on #{handler}"},
      {handler == :oban && run_on not in [nil, :cluster], :run_on, "must be :cluster on oban"}
    ]
  end

  defp workers(opts, workers) do
    ids = Enum.map(workers, &Defaults.worker_id/1)

    [
      {opts[:type] in [:queue, :logstream] && workers == [], :workers, "#{opts[:type]} needs at least one worker"},
      {ids != Enum.uniq(ids), :workers, "has duplicate worker ids"}
    ]
  end

  defp worker(opts, worker) do
    filtered? = Keyword.has_key?(worker, :filter_pattern)

    [
      {opts[:type] == :queue && filtered? && opts[:handler] != :google_pubsub, :filter_pattern, "on a queue needs google_pubsub"},
      {Keyword.has_key?(worker, :start_from) && opts[:type] != :logstream, :start_from, "is for logstreams only"}
      | filter(Filter.parse(worker[:filter_pattern]))
    ]
  end

  defp filter({:ok, _}), do: []
  defp filter({:error, reason}), do: [{true, :filter_pattern, reason}]

  defp delivery(opts) do
    {handler, delivery} = {opts[:handler], opts[:delivery]}
    global? = delivery[:ordering] == :global_fifo
    unretried? = delivery[:guarantee] == :at_most_once and not memory?(opts)

    [
      {global? && Keyword.has_key?(delivery, :max_concurrency), :max_concurrency, "is always 1 with global_fifo"},
      {global? && handler == :google_pubsub, :ordering, "global_fifo is not available on google_pubsub"},
      {delivery[:guarantee] == :exactly_once && handler != :google_pubsub, :guarantee, "exactly_once needs google_pubsub"},
      {unretried? && opts[:resilience] != [], :resilience, "is not allowed with at_most_once"}
    ]
  end

  defp memory(opts) do
    delivery = opts[:delivery]

    [
      {Keyword.has_key?(delivery, :ttl_seconds), :ttl_seconds, "is not allowed on phoenix_pubsub"},
      {delivery[:guarantee] == :at_least_once && opts[:run_on] in [nil, :server], :guarantee,
       "at_least_once on phoenix_pubsub needs run_on: :cluster or :dedicated_phoenix"},
      {opts[:resilience] != [], :resilience, "is not allowed on phoenix_pubsub"}
    ]
  end

  defp durability(opts) do
    durability = opts[:delivery][:durability]

    [
      {durability && opts[:handler] != :phoenix_pubsub, :durability, "is for phoenix_pubsub"},
      {durability == :replicated && opts[:run_on] != :cluster, :durability, "replicated needs run_on: :cluster"}
    ]
  end

  defp memory?(opts),
    do: opts[:handler] == :phoenix_pubsub and not Compiled.replicated?(opts[:handler], opts[:run_on], opts[:delivery])

  defp backoff(opts) do
    {handler, resilience} = {opts[:handler], opts[:resilience]}
    {backoff, retries} = {resilience[:backoff], resilience[:max_retries]}
    %{backoff_ms: first, backoff_max_ms: max} = Defaults.resilience(handler, resilience)
    has? = &Keyword.has_key?(resilience, &1)

    [
      {backoff && retries in [nil, 0] && handler != :google_pubsub, :backoff, "needs max_retries"},
      {has?.(:backoff_ms) && is_nil(backoff), :backoff_ms, "needs backoff"},
      {has?.(:backoff_max_ms) && is_nil(backoff), :backoff_max_ms, "needs backoff"},
      {has?.(:backoff_max_ms) && backoff == :fixed, :backoff_max_ms, "is not allowed with fixed"},
      {backoff in [:exponential, :jitter] && first > max, :backoff_ms, "is above backoff_max_ms"},
      {retries == :infinite && resilience[:dead_letter_id], :dead_letter_id, "is not allowed with infinite retries"}
    ]
  end

  defp google(opts) do
    resilience = opts[:resilience]
    {ttl, dead} = {opts[:delivery][:ttl_seconds], resilience[:dead_letter_id]}
    {retries, counted?} = {resilience[:max_retries], is_integer(resilience[:max_retries])}
    too_long? = &((resilience[&1] || 0) > @google_backoff_max_ms)

    [
      {ttl && ttl not in @google_ttl_seconds, :ttl_seconds, "must be 600 to 2678400 on google_pubsub"},
      {counted? && retries not in @google_retries, :max_retries, "must be 4 to 99 on google_pubsub"},
      {counted? && is_nil(dead), :dead_letter_id, "is required with max_retries on google_pubsub"},
      {dead && not counted?, :max_retries, "is required with dead_letter_id on google_pubsub"},
      {resilience[:backoff] in [:fixed, :jitter], :backoff, "must be exponential on google_pubsub"},
      {too_long?.(:backoff_ms), :backoff_ms, "must be 0 to 600000 on google_pubsub"},
      {too_long?.(:backoff_max_ms), :backoff_max_ms, "must be 0 to 600000 on google_pubsub"}
    ]
  end
end
