defmodule ImmQueue.Config do
  @moduledoc """
  Reads `config :imm_queue`. `ImmQueue.Config.Schema` has the options, `ImmQueue.Config.Rules` which go together,
  and `ImmQueue.Config.Defaults` what is filled in.
  """

  import ImmQueue.Config.Schema, only: [refuse!: 3]

  alias ImmQueue.{Catalog, Channel, Compiled, Handler}
  alias ImmQueue.Config.{Defaults, Rules, Schema}

  @doc """
  `config :imm_queue, process_on: [orders: :lambda]`, set per environment. Where each queue's workers run:
  `:server` (the default for any unlisted queue), `:lambda` (an `:sqs` queue),
  `:cloud_run` (a `:google_pubsub` entry) or `:container_app` (a `:service_bus` queue).
  """
  def process_on do
    case Application.get_env(:imm_queue, :process_on, []) |> Schema.keyword() do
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
    values = [:server | Catalog.platforms()]

    for {id, value} <- process_on do
      if to_string(id) not in ids, do: refuse!(:process_on, id, "names no channel")
      if value not in values, do: refuse!(to_string(id), :process_on, "must be one of #{inspect(values)}, got #{inspect(value)}")
    end

    Enum.map(channels, &process_channel_on!(&1, platform(&1, process_on)))
  end

  defp platform(channel, process_on),
    do: Enum.find_value(process_on, :server, fn {id, value} -> if(to_string(id) == channel.id, do: value) end)

  defp process_channel_on!(channel, :server), do: %{channel | process_on: :server}

  defp process_channel_on!(channel, platform) do
    needs = Catalog.platform(platform).handler

    if channel.handler != needs,
      do: refuse!(channel.id, :process_on, "#{platform} needs handler: #{inspect(needs)}, not #{inspect(channel.handler)}")

    %{channel | process_on: platform, resilience: function_resilience(channel)}
  end

  # A function's queue redelivers and dead-letters by its own policy, unless the entry sets max_retries
  defp function_resilience(%{max_retries_set?: false, resilience: resilience}), do: %{resilience | max_retries: :infinite}
  defp function_resilience(%{resilience: resilience}), do: resilience

  @doc "`config :imm_queue, events: [custom: [...], handlers: [...]]`, for every entry."
  def events, do: section(:events)

  @doc "`config :imm_queue, nodes: [...]`. What happens when a server goes down."
  def nodes, do: section(:nodes)

  @doc "`config :imm_queue, dashboard: [max_period: :hour]`. How far back counts are kept."
  def dashboard, do: section(:dashboard)

  @doc "This server's `config :imm_queue, runner: [...]`. nil when it is not a runner."
  def runner, do: if(Application.get_env(:imm_queue, :runner), do: section(:runner))

  defp section(name), do: Schema.section!(name, Application.get_env(:imm_queue, name, []))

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

    Enum.each(channels, fn %{resilience: %{dead_letter_id: dead}} = channel ->
      Rules.dead_letter!(channel, Enum.find(channels, &(&1.id == dead)))
    end)

    channels
  end

  defp channel!(entry) do
    opts = Schema.entry!(entry)
    opts |> Keyword.put(:handler, opts[:handler] || Catalog.default_handler(opts[:type])) |> Rules.check!() |> Defaults.channel()
  end
end
