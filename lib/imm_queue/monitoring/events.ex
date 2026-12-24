defmodule ImmQueue.Events do
  @moduledoc "Custom events, and the handlers set in `events`."
  require Logger

  alias ImmQueue.{Config, Telemetry}

  @doc "Attach the configured handlers."
  def attach(channels) do
    :telemetry.detach(__MODULE__)
    shared = Config.events()
    handlers = Map.new(channels, &{&1.id, Enum.uniq(shared[:handlers] ++ &1.events[:handlers])})
    # Node events have no id
    handlers = Map.put(handlers, nil, shared[:handlers])
    custom = Enum.flat_map([shared | Enum.map(channels, & &1.events)], & &1[:custom])
    names = Telemetry.events() ++ Enum.map(Enum.uniq(custom), &Telemetry.custom/1)

    if Enum.any?(handlers, fn {_id, modules} -> modules != [] end),
      do: :telemetry.attach_many(__MODULE__, names, &__MODULE__.handle_event/4, handlers),
      else: :ok
  end

  @log_events [[:imm_queue, :message, :exception], [:imm_queue, :message, :dead_letter]]

  @doc """
  In a function there is no dashboard or stats server, so failures and dead letters go to the log
  (CloudWatch, Cloud Logging) instead.
  """
  def attach_log do
    :telemetry.detach({__MODULE__, :log})
    :telemetry.attach_many({__MODULE__, :log}, @log_events, &__MODULE__.log_event/4, nil)
  end

  @doc false
  def log_event([:imm_queue, :message, :exception], _measurements, metadata, _config),
    do:
      Logger.warning(
        "imm_queue #{inspect(metadata.id)}: #{metadata.worker} failed#{if metadata[:final], do: " (final)", else: ""}: " <>
          inspect(metadata[:reason], limit: 10, printable_limit: 200)
      )

  def log_event([:imm_queue, :message, :dead_letter], _measurements, metadata, _config),
    do: Logger.warning("imm_queue #{inspect(metadata.id)}: a message from #{metadata.worker} goes to the dead letter queue")

  def emit(channel, name, measurements, metadata) do
    name in (Config.events()[:custom] ++ channel.events[:custom]) ||
      raise ArgumentError, "#{inspect(channel.id)} has no custom event #{inspect(name)}"

    :telemetry.execute(Telemetry.custom(name), measurements, Map.merge(metadata, Telemetry.metadata(channel)))
  end

  # Telemetry drops a handler that fails, so failures stop here
  def handle_event(event, measurements, %{id: id} = metadata, handlers) do
    for module <- Map.get(handlers, id, []) do
      try do
        module.handle_event(event, measurements, metadata)
      catch
        kind, reason -> Logger.error("imm_queue event handler #{inspect(module)}: " <> Exception.format(kind, reason, __STACKTRACE__))
      end
    end
  end
end
