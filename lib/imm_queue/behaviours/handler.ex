defmodule ImmQueue.Handler do
  @moduledoc "Contract for handlers. Only configured handlers are compiled."

  @callback child_specs(ImmQueue.Channel.t()) :: [Supervisor.child_spec()]
  @callback publish(ImmQueue.Channel.t(), ImmQueue.Message.t()) :: :ok | {:error, term}
  @callback stats(ImmQueue.Channel.t()) :: map | :not_available
  @callback details(ImmQueue.Channel.t(), rates :: map) :: [String.t()]
  @doc "What publishing needs started, for a channel whose workers run elsewhere (`process_on` not `:server`)."
  @callback publish_specs(ImmQueue.Channel.t()) :: [Supervisor.child_spec()]
  @optional_callbacks stats: 1, details: 2, publish_specs: 1

  alias ImmQueue.{Catalog, Channel}

  # Only the configured handlers exist
  @compile {:no_warn_undefined, for(name <- Catalog.handlers(), do: Catalog.handler(name).module)}

  def module(%{handler: handler}), do: Catalog.handler(handler).module
  def child_specs(channel), do: module(channel).child_specs(channel)
  def publish(channel, message), do: module(channel).publish(channel, message)

  @doc "The children for this release: consumers when the workers run on the server, otherwise only what publishing needs."
  def specs(channel), do: if(Channel.function?(channel), do: publish_specs(channel), else: child_specs(channel))

  @doc "Only what publishing to the channel needs started. Nothing, on most handlers."
  def publish_specs(channel) do
    module = module(channel)
    if Code.ensure_loaded?(module) and function_exported?(module, :publish_specs, 1), do: module.publish_specs(channel), else: []
  end

  @doc "One supervisor for each consumer that runs here, started by the handler's `start_link(channel, name, workers)`."
  def consumer_specs(module, channel) do
    for {name, workers} <- Channel.running_consumers(channel),
        do: %{id: {module, name}, type: :supervisor, start: {module, :start_link, [channel, name, workers]}}
  end

  @doc "Runs the handler's `setup(channel)` once."
  def setup_spec(module, channel), do: %{id: {module, :setup, channel.id}, start: {module, :setup, [channel]}, restart: :temporary}

  def stats(channel) do
    if function_exported?(module(channel), :stats, 1),
      do: module(channel).stats(channel),
      else: :not_available
  rescue
    _ -> :not_available
  catch
    :exit, _ -> :not_available
  end

  @doc "Lines for the dashboard's detail panel."
  def details(channel, rates) do
    if function_exported?(module(channel), :details, 2), do: module(channel).details(channel, rates), else: []
  rescue
    _ -> []
  catch
    :exit, _ -> []
  end
end
