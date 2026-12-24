defmodule ImmQueue.Config.Schema do
  @moduledoc "The options each part of `config :imm_queue` takes, and the error a wrong one raises."

  alias ImmQueue.{Catalog, History}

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

  @entry NimbleOptions.new!(
           id: [type: :string, required: true],
           type: [type: {:in, [:queue, :pub_sub, :logstream]}, required: true],
           handler: [type: {:in, Catalog.configurable()}],
           run_on: [type: {:in, [:server, :cluster, :dedicated_phoenix]}],
           workers: [type: {:list, {:or, [:atom, keyword_list: @worker]}}, default: []],
           delivery: [type: :keyword_list, keys: @delivery, default: []],
           resilience: [type: :keyword_list, keys: @resilience, default: []],
           options: [type: :keyword_list, default: []],
           events: [type: :keyword_list, keys: @events, default: []]
         )

  # The phoenix_pubsub options of a dedicated_phoenix entry
  @dedicated NimbleOptions.new!(
               query: [type: {:tuple, [:string, :string]}, required: true],
               interval: [type: :pos_integer],
               connect_timeout: [type: :pos_integer],
               resolver: [type: :atom],
               dispatcher: [type: :atom]
             )

  @sections %{
    events: NimbleOptions.new!(@events),
    runner:
      NimbleOptions.new!(
        queues: [type: {:list, :string}, required: true],
        start: [type: {:list, :atom}, default: []]
      ),
    dashboard: NimbleOptions.new!(max_period: [type: {:in, History.periods()}, default: :hour]),
    nodes:
      NimbleOptions.new!(
        recover_after_ms: [type: :pos_integer, default: 5_000],
        replicas: [type: :pos_integer, default: 3],
        form_after_ms: [type: :pos_integer, default: 5_000],
        replace_after_ms: [type: :pos_integer, default: 30_000],
        replica_dir: [type: :string, default: ".imm_queue/replicas"],
        remember_ms: [type: :pos_integer, default: 3_600_000]
      )
  }

  @doc "One entry of `queues_and_streams`, as keywords."
  def entry!(entry) do
    entry = keyword(entry)

    entry =
      Enum.reduce([:delivery, :resilience, :options, :events], entry, fn key, entry -> Keyword.replace_lazy(entry, key, &keyword/1) end)

    entry |> Keyword.replace_lazy(:workers, &workers/1) |> validate!(@entry, entry[:id])
  end

  @doc "An app-wide section: `:events`, `:nodes`, `:dashboard` or `:runner`."
  def section!(name, opts), do: opts |> keyword() |> validate!(Map.fetch!(@sections, name), name)

  @doc "The `options` of a dedicated_phoenix entry."
  def dedicated!(options, id) do
    case NimbleOptions.validate(options, @dedicated) do
      {:ok, _} -> :ok
      {:error, error} -> refuse!(id, :run_on, "dedicated_phoenix options: " <> Exception.message(error))
    end
  end

  def refuse!(id, setting, reason),
    do: raise(ArgumentError, "invalid imm_queue config for #{inspect(id)}, #{inspect(setting)}: #{reason}")

  @doc "Config can be written as a map."
  def keyword(%{} = map), do: Keyword.new(map)
  def keyword(other), do: other

  defp validate!(opts, schema, id) do
    case NimbleOptions.validate(opts, schema) do
      {:ok, valid} -> valid
      {:error, %{key: key} = error} -> refuse!(id, key, Exception.message(error))
    end
  end

  defp workers(list) when is_list(list), do: Enum.map(list, &keyword/1)
  defp workers(other), do: other
end
