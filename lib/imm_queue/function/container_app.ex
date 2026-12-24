defmodule ImmQueue.Function.ContainerApp do
  @moduledoc """
  The Azure Container Apps runtime for `process_on: [id: :container_app]`. Azure starts copies of the worker's app
  while its Service Bus queue has messages, and stops them when it is empty. Each copy takes messages itself, so
  the app needs no port. A failed message is given back, and Service Bus dead-letters it after its last delivery.
  """

  alias ImmQueue.Handlers.ServiceBus
  alias ImmQueue.Invoker

  # Compiled only when a channel uses it
  @compile {:no_warn_undefined, ServiceBus}

  def child_spec(_opts), do: %{id: __MODULE__, type: :supervisor, start: {__MODULE__, :start_link, []}}

  def start_link do
    specs = for {_name, channel, _workers} <- Invoker.consumers(:container_app), spec <- ServiceBus.consumer_specs(channel), do: spec
    Supervisor.start_link(specs, strategy: :one_for_one)
  end
end
