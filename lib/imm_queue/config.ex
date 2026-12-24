defmodule ImmQueue.Config do
  @moduledoc "Reads, validates and fills in `config :imm_queue`."

  alias ImmQueue.{Channel, Compiled, Filter, Handler}

  @handlers [:phoenix_pubsub, :oban, :sqs, :rabbitmq, :google_pubsub, :service_bus, :kafka]
  @allowed_handlers %{
    queue: @handlers -- [:kafka],
    pub_sub: [:phoenix_pubsub, :rabbitmq, :google_pubsub],
    logstream: [:kafka]
  }
  @default_run_on %{phoenix_pubsub: :server, oban: :cluster}
  @backoff_ms 1_000
  @google_backoff_ms 10_000
  @backoff_max_ms 600_000

  @delivery [
    ordering: [type: {:in, [:unordered, :partitioned_fifo, :global_fifo]}, default: :unordered],
    durability: [type: {:in, [:replicated, :memory]}],
    guarantee: [type: {:in, [:at_least_once, :at_most_once, :exactly_once]}],
    max_concurrency: [type: {:or, [:pos_integer, nil]}],
    ttl_seconds: [type: {:or, [:pos_integer, nil]}]
  ]

  @resilience [
    max_retries: [type: {:or, [:non_neg_integer, {:in, [:infinite]}]}],
    backoff: [type: {:in, [nil, :fixed, :exponential, :jitter]}],
    backoff_ms: [type: :non_neg_integer],
    backoff_max_ms: [type: :non_neg_integer],
    dead_letter_id: [type: {:or, [:string, nil]}]
  ]

  @worker [
    module: [type: :atom, required: true],
    id: [type: :string],
    filter_pattern: [type: {:or, [:string, nil]}],
    start_from: [type: {:in, [:earliest, :latest]}]
  ]

  @events [
    custom: [type: {:list, :atom}, default: []],
    handlers: [type: {:list, :atom}, default: []]
  ]
  @events_schema NimbleOptions.new!(@events)

  @schema NimbleOptions.new!(
            id: [type: :string, required: true],
            type: [type: {:in, [:queue, :pub_sub, :logstream]}, required: true],
            handler: [type: {:in, @handlers}],
            run_on: [type: {:in, [:server, :cluster, :dedicated_phoenix]}],
            workers: [type: {:list, {:or, [:atom, keyword_list: @worker]}}, default: []],
            delivery: [type: :keyword_list, keys: @delivery, default: []],
            resilience: [type: :keyword_list, keys: @resilience, default: []],
            options: [type: :keyword_list, default: []],
            events: [type: :keyword_list, keys: @events, default: []]
          )

  # The phoenix_pubsub options of a dedicated_phoenix entry
  @dedicated_schema NimbleOptions.new!(
                      query: [type: {:tuple, [:string, :string]}, required: true],
                      interval: [type: :pos_integer],
                      connect_timeout: [type: :pos_integer],
                      resolver: [type: :atom],
                      dispatcher: [type: :atom]
                    )

  @runner_schema NimbleOptions.new!(
                   queues: [type: {:list, :string}, required: true],
                   start: [type: {:list, :atom}, default: []]
                 )

  @dashboard_schema NimbleOptions.new!(max_period: [type: {:in, ImmQueue.History.periods()}, default: :hour])

  @process_on [:server, :lambda, :cloud_run, :container_app]
  @process_on_handler %{lambda: :sqs, cloud_run: :google_pubsub, container_app: :service_bus}

  @doc """
  `config :imm_queue, process_on: [orders: :lambda]`, set per environment. Where each queue's workers run:
  `:server` (the default for any unlisted queue), `:lambda` (an `:sqs` queue),
  `:cloud_run` (a `:google_pubsub` entry) or `:container_app` (a `:service_bus` queue).
  """
  def process_on do
    case Application.get_env(:imm_queue, :process_on, []) |> keyword() do
      list when is_list(list) -> list
      other -> refuse!(:process_on, :process_on, "must be a keyword list, got #{inspect(other)}")
    end
  end

  @doc """
  The name a channel or subscription has on a cloud (`sqs`, `google_pubsub`, `service_bus`): its id, after the handler's `name_prefix`
  (`config :imm_queue, sqs: [name_prefix: "staging-"]`), so several environments fit in one account.
  """
  def cloud_name(channel, name), do: "#{options(channel)[:name_prefix]}#{name}"

  @doc "Sets each channel's `process_on`. Raises on an unknown id, an unknown value or a handler the service can't consume."
  def put_process_on!(channels, process_on) do
    ids = Enum.map(channels, & &1.id)

    for {id, value} <- process_on do
      key = to_string(id)
      if key not in ids, do: refuse!(:process_on, id, "names no channel")
      if value not in @process_on, do: refuse!(key, :process_on, "must be one of #{inspect(@process_on)}, got #{inspect(value)}")
    end

    Enum.map(channels, fn channel ->
      value = Enum.find_value(process_on, :server, fn {id, value} -> if to_string(id) == channel.id, do: value end)
      needs = @process_on_handler[value]

      if needs && channel.handler != needs,
        do: refuse!(channel.id, :process_on, "#{value} needs handler: #{inspect(needs)}, not #{inspect(channel.handler)}")

      %{channel | process_on: value, resilience: resilience(channel, needs)}
    end)
  end

  # A function's queue redelivers and dead-letters by its own policy, unless the entry sets max_retries
  defp resilience(%{max_retries_set?: false, resilience: resilience}, needs) when needs != nil,
    do: %{resilience | max_retries: :infinite}

  defp resilience(%{resilience: resilience}, _needs), do: resilience

  @doc "`config :imm_queue, events: [custom: [...], handlers: [...]]`, for every entry."
  def events do
    case :imm_queue |> Application.get_env(:events, []) |> keyword() |> NimbleOptions.validate(@events_schema) do
      {:ok, opts} -> opts
      {:error, %{key: key} = error} -> refuse!(:events, key, Exception.message(error))
    end
  end

  @nodes_schema NimbleOptions.new!(
                  recover_after_ms: [type: :pos_integer, default: 5_000],
                  replicas: [type: :pos_integer, default: 3],
                  form_after_ms: [type: :pos_integer, default: 5_000],
                  replace_after_ms: [type: :pos_integer, default: 30_000],
                  replica_dir: [type: :string, default: ".imm_queue/replicas"],
                  remember_ms: [type: :pos_integer, default: 3_600_000]
                )

  @doc "`config :imm_queue, nodes: [...]`. What happens when a server goes down."
  def nodes do
    case :imm_queue |> Application.get_env(:nodes, []) |> keyword() |> NimbleOptions.validate(@nodes_schema) do
      {:ok, opts} -> opts
      {:error, %{key: key} = error} -> refuse!(:nodes, key, Exception.message(error))
    end
  end

  @doc "`config :imm_queue, dashboard: [max_period: :hour]`. How far back counts are kept."
  def dashboard do
    case :imm_queue |> Application.get_env(:dashboard, []) |> keyword() |> NimbleOptions.validate(@dashboard_schema) do
      {:ok, opts} -> opts
      {:error, %{key: key} = error} -> refuse!(:dashboard, key, Exception.message(error))
    end
  end

  @doc "This server's `config :imm_queue, runner: [...]`. nil when it is not a runner."
  def runner do
    case Application.get_env(:imm_queue, :runner) do
      nil -> nil
      opts -> opts |> keyword() |> validate_runner!()
    end
  end

  defp validate_runner!(opts) do
    case NimbleOptions.validate(opts, @runner_schema) do
      {:ok, [_ | _] = valid} -> valid
      {:error, %{key: key} = error} -> refuse!(:runner, key, Exception.message(error))
    end
  end

  @doc "A runner's queues must be dedicated_phoenix entries."
  def check_runner!(_channels, nil), do: :ok

  def check_runner!(channels, runner) do
    if runner[:queues] == [], do: refuse!(:runner, :queues, "needs at least one queue")

    for id <- runner[:queues] do
      case Enum.find(channels, &(&1.id == id)) do
        nil -> refuse!(:runner, :queues, "#{inspect(id)} names no channel")
        %{run_on: :dedicated_phoenix} -> :ok
        _ -> refuse!(:runner, :queues, "#{inspect(id)} must be run_on: :dedicated_phoenix")
      end
    end

    :ok
  end

  def load! do
    channels = :imm_queue |> Application.get_env(:queues_and_streams, []) |> validate!() |> put_process_on!(process_on())
    check_runner!(channels, runner())
    dashboard()
    nodes()
    Enum.each(channels, &compiled!/1)
    event_handlers!(:events, events())
    Enum.each(channels, &event_handlers!(&1.id, &1.events))
    :persistent_term.put(__MODULE__, Map.new(channels, &{&1.id, &1}))
    channels
  end

  defp event_handlers!(id, events) do
    for module <- events[:handlers],
        not (Code.ensure_loaded?(module) and function_exported?(module, :handle_event, 3)),
        do: refuse!(id, :handlers, "#{inspect(module)} has no handle_event/3")
  end

  defp compiled!(channel) do
    (Code.ensure_loaded?(Handler.module(channel)) and (Channel.function?(channel) or Compiled.consumer?(channel.handler))) ||
      refuse!(
        channel.id,
        :handler,
        "#{if channel.handler == :ra, do: "run_on: :cluster", else: channel.handler} was not compiled. Add imm_dep_manager, run mix deps.get and recompile"
      )
  end

  def all, do: :persistent_term.get(__MODULE__, %{}) |> Map.values()

  def fetch!(id) do
    case :persistent_term.get(__MODULE__, %{}) do
      %{^id => channel} -> channel
      _ -> raise ArgumentError, "no queue, pub_sub or logstream with id #{inspect(id)}"
    end
  end

  @doc "Handler-wide options (`config :imm_queue, oban: [repo: ...]`) under the channel's own `options`."
  def options(%{handler: handler, options: options}),
    do: Keyword.merge(Application.get_env(:imm_queue, handler, []), options)

  def validate!(entries) do
    channels = Enum.map(entries, &channel!/1)
    ids = Enum.map(channels, & &1.id)
    for id <- ids -- Enum.uniq(ids), do: refuse!(id, :id, "is duplicated")

    Enum.each(
      channels,
      &dead_letter!(&1, Enum.find(channels, fn c -> c.id == &1.resilience.dead_letter_id end))
    )

    channels
  end

  defp channel!(entry) do
    entry =
      entry
      |> keyword()
      |> Keyword.replace_lazy(:delivery, &keyword/1)
      |> Keyword.replace_lazy(:resilience, &keyword/1)

    entry =
      entry
      |> Keyword.replace_lazy(:options, &keyword/1)
      |> Keyword.replace_lazy(:workers, &workers/1)
      |> Keyword.replace_lazy(:events, &keyword/1)

    opts =
      case NimbleOptions.validate(entry, @schema) do
        {:ok, opts} -> opts
        {:error, %{key: key} = error} -> refuse!(entry[:id], key, Exception.message(error))
      end

    handler = opts[:handler] || Compiled.default_handler(opts[:type])
    opts |> Keyword.put(:handler, handler) |> check!() |> build()
  end

  defp workers(list) when is_list(list),
    do: Enum.map(list, &if(is_map(&1) or is_list(&1), do: keyword(&1), else: &1))

  defp workers(other), do: other

  defp keyword(%{} = map), do: Keyword.new(map)
  defp keyword(other), do: other

  # ------------------------------------------------------------ checks

  defp check!(opts) do
    {id, type, handler} = {opts[:id], opts[:type], opts[:handler]}
    {delivery, resilience} = {opts[:delivery], opts[:resilience]}
    workers = Enum.map(opts[:workers], &if(is_atom(&1), do: [module: &1], else: &1))
    refuse = fn bad?, setting, reason -> if bad?, do: refuse!(id, setting, reason) end

    refuse.(id == "", :id, "must not be empty")
    refuse.(handler not in @allowed_handlers[type], :handler, "#{handler} can't run a #{type}")

    refuse.(
      opts[:run_on] && handler not in [:phoenix_pubsub, :oban],
      :run_on,
      "is not allowed on #{handler}"
    )

    refuse.(handler == :oban && opts[:run_on] not in [nil, :cluster], :run_on, "must be :cluster on oban")

    if opts[:run_on] == :dedicated_phoenix do
      case NimbleOptions.validate(opts[:options], @dedicated_schema) do
        {:ok, _} -> :ok
        {:error, error} -> refuse!(id, :run_on, "dedicated_phoenix options: " <> Exception.message(error))
      end
    end

    refuse.(
      type in [:queue, :logstream] && workers == [],
      :workers,
      "#{type} needs at least one worker"
    )

    worker_ids = Enum.map(workers, &worker_id/1)
    refuse.(worker_ids != Enum.uniq(worker_ids), :workers, "has duplicate worker ids")

    Enum.each(workers, fn worker ->
      has_filter? = Keyword.has_key?(worker, :filter_pattern)

      refuse.(
        type == :queue && has_filter? && handler != :google_pubsub,
        :filter_pattern,
        "on a queue needs google_pubsub"
      )

      refuse.(
        Keyword.has_key?(worker, :start_from) && type != :logstream,
        :start_from,
        "is for logstreams only"
      )

      case Filter.parse(worker[:filter_pattern]) do
        {:ok, _} -> :ok
        {:error, reason} -> refuse!(id, :filter_pattern, reason)
      end
    end)

    check_delivery!(handler, opts[:run_on], delivery, resilience, refuse)
    check_durability!(handler, opts[:run_on], delivery, refuse)
    check_resilience!(handler, resilience, refuse)
    opts
  end

  defp check_delivery!(handler, run_on, delivery, resilience, refuse) do
    has? = &Keyword.has_key?(delivery, &1)
    global? = delivery[:ordering] == :global_fifo
    refuse.(global? && has?.(:max_concurrency), :max_concurrency, "is always 1 with global_fifo")

    refuse.(
      global? && handler == :google_pubsub,
      :ordering,
      "global_fifo is not available on google_pubsub"
    )

    refuse.(
      delivery[:guarantee] == :exactly_once && handler != :google_pubsub,
      :guarantee,
      "exactly_once needs google_pubsub"
    )

    refuse.(
      delivery[:guarantee] == :at_most_once && resilience != [] && not memory?(handler, run_on, delivery),
      :resilience,
      "is not allowed with at_most_once"
    )

    if memory?(handler, run_on, delivery) do
      refuse.(has?.(:ttl_seconds), :ttl_seconds, "is not allowed on phoenix_pubsub")

      refuse.(
        delivery[:guarantee] == :at_least_once && run_on in [nil, :server],
        :guarantee,
        "at_least_once on phoenix_pubsub needs run_on: :cluster or :dedicated_phoenix"
      )

      refuse.(resilience != [], :resilience, "is not allowed on phoenix_pubsub")
    end

    ttl = delivery[:ttl_seconds]

    refuse.(
      handler == :google_pubsub && ttl && ttl not in 600..2_678_400,
      :ttl_seconds,
      "must be 600 to 2678400 on google_pubsub"
    )
  end

  defp check_durability!(handler, run_on, delivery, refuse) do
    durability = delivery[:durability]
    refuse.(durability && handler != :phoenix_pubsub, :durability, "is for phoenix_pubsub")
    refuse.(durability == :replicated && run_on != :cluster, :durability, "replicated needs run_on: :cluster")
  end

  @doc "A clustered phoenix_pubsub entry is copied to several servers unless it asks for memory."
  def replicated?(handler, run_on, delivery),
    do: handler in [nil, :phoenix_pubsub] and run_on == :cluster and Keyword.get(delivery || [], :durability) != :memory

  defp memory?(handler, run_on, delivery), do: handler == :phoenix_pubsub and not replicated?(handler, run_on, delivery)

  defp check_resilience!(handler, resilience, refuse) do
    google? = handler == :google_pubsub

    {backoff, retries, dead} =
      {resilience[:backoff], resilience[:max_retries], resilience[:dead_letter_id]}

    has? = &Keyword.has_key?(resilience, &1)
    first = resilience[:backoff_ms] || default_backoff_ms(handler)
    max = resilience[:backoff_max_ms] || @backoff_max_ms

    refuse.(backoff && retries in [nil, 0] && not google?, :backoff, "needs max_retries")
    refuse.(has?.(:backoff_ms) && is_nil(backoff), :backoff_ms, "needs backoff")
    refuse.(has?.(:backoff_max_ms) && is_nil(backoff), :backoff_max_ms, "needs backoff")

    refuse.(
      has?.(:backoff_max_ms) && backoff == :fixed,
      :backoff_max_ms,
      "is not allowed with fixed"
    )

    refuse.(
      backoff in [:exponential, :jitter] && first > max,
      :backoff_ms,
      "is above backoff_max_ms"
    )

    refuse.(
      retries == :infinite && dead,
      :dead_letter_id,
      "is not allowed with infinite retries"
    )

    if google? do
      refuse.(
        is_integer(retries) && retries not in 4..99,
        :max_retries,
        "must be 4 to 99 on google_pubsub"
      )

      refuse.(
        is_integer(retries) && is_nil(dead),
        :dead_letter_id,
        "is required with max_retries on google_pubsub"
      )

      refuse.(
        dead && not is_integer(retries),
        :max_retries,
        "is required with dead_letter_id on google_pubsub"
      )

      refuse.(backoff in [:fixed, :jitter], :backoff, "must be exponential on google_pubsub")

      for key <- [:backoff_ms, :backoff_max_ms],
          do: refuse.((resilience[key] || 0) > 600_000, key, "must be 0 to 600000 on google_pubsub")
    end
  end

  defp dead_letter!(%{resilience: %{dead_letter_id: nil}}, _target), do: :ok
  defp dead_letter!(channel, nil), do: refuse!(channel.id, :dead_letter_id, "names no channel")

  defp dead_letter!(channel, %{type: :pub_sub}) when channel.handler != :google_pubsub,
    do: refuse!(channel.id, :dead_letter_id, "can't be a pub_sub outside google_pubsub")

  # Google forwards dead letters itself, so the target must be a Google topic
  defp dead_letter!(%{handler: :google_pubsub} = channel, %{handler: handler})
       when handler != :google_pubsub,
       do: refuse!(channel.id, :dead_letter_id, "must be a google_pubsub channel")

  defp dead_letter!(%{id: id}, %{id: id}),
    do: refuse!(id, :dead_letter_id, "can't be its own channel")

  defp dead_letter!(_channel, _target), do: :ok

  defp refuse!(id, setting, reason),
    do:
      raise(
        ArgumentError,
        "invalid imm_queue config for #{inspect(id)}, #{inspect(setting)}: #{reason}"
      )

  # ------------------------------------------------------------ defaults

  defp build(opts) do
    replicated? = replicated?(opts[:handler], opts[:run_on], opts[:delivery])
    handler = if replicated?, do: :ra, else: opts[:handler]

    %Channel{
      id: opts[:id],
      type: opts[:type],
      handler: handler,
      run_on: opts[:run_on] || @default_run_on[handler],
      workers: Enum.map(opts[:workers], &worker/1),
      options: opts[:options],
      events: opts[:events],
      max_retries_set?: opts[:resilience][:max_retries] != nil,
      delivery: %{
        ordering: opts[:delivery][:ordering],
        durability: durability(handler),
        guarantee: opts[:delivery][:guarantee] || if(handler == :phoenix_pubsub, do: :at_most_once, else: :at_least_once),
        max_concurrency:
          if(opts[:delivery][:ordering] == :global_fifo,
            do: 1,
            else: Keyword.get(opts[:delivery], :max_concurrency, 1)
          ),
        ttl_seconds: opts[:delivery][:ttl_seconds]
      },
      resilience: %{
        max_retries: opts[:resilience][:max_retries] || if(handler == :google_pubsub, do: :infinite, else: 0),
        backoff: opts[:resilience][:backoff],
        backoff_ms: opts[:resilience][:backoff_ms] || default_backoff_ms(handler),
        backoff_max_ms: opts[:resilience][:backoff_max_ms] || @backoff_max_ms,
        dead_letter_id: opts[:resilience][:dead_letter_id]
      }
    }
  end

  defp durability(:ra), do: :replicated
  defp durability(:phoenix_pubsub), do: :memory
  defp durability(_handler), do: nil

  defp default_backoff_ms(:google_pubsub), do: @google_backoff_ms
  defp default_backoff_ms(_), do: @backoff_ms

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

  defp worker_id(opts), do: opts[:id] || inspect(opts[:module])
end
