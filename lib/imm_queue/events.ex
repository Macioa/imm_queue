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
