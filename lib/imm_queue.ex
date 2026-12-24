defmodule ImmQueue do
  @moduledoc """
  Queues, pub-subs and logstreams defined in config. Add `ImmQueue` to your supervision tree
  (after the repo, if any channel runs on Oban).
  """
  use Supervisor
  import Kernel, except: [send: 2]

  alias ImmQueue.{Changes, Channel, Config, Events, Handler, Message, Stats, Telemetry}

  @doc """
  The app's children for this server. A runner (`config :imm_queue, runner: [queues: ["emails"], start: [MyApp.Repo]]`)
  keeps only `ImmQueue` and its `start` modules. Any other server keeps them all.
  """
  def children(children), do: children(children, Config.runner())

  defp children(children, nil), do: children

  defp children(children, runner) do
    modules = Enum.map(children, &child_module/1)

    case [ImmQueue | runner[:start]] -- modules do
      [] -> Enum.filter(children, &(child_module(&1) in [ImmQueue | runner[:start]]))
      missing -> raise ArgumentError, "imm_queue runner: #{inspect(missing)} not in the app's children"
    end
  end

  defp child_module({module, _args}), do: module
  defp child_module(%{id: id}), do: id
  defp child_module(module), do: module

  def start_link(opts \\ []), do: Supervisor.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    channels = Config.load!()

    case function_platforms(channels) do
      [] -> server_tree(channels)
      platforms -> function_tree(channels, platforms)
    end
  end

  @doc """
  The function platforms this release runs workers on: those of the channels with `process_on` `:lambda`,
  `:cloud_run` or `:container_app` whose workers are in the release, when the release runs on that platform
  (`AWS_LAMBDA_RUNTIME_API`, `K_SERVICE` or `CONTAINER_APP_NAME` is set). Any of them makes the release a function. A server release that still holds the worker
  module keeps booting as a server.
  """
  def function_platforms(channels, env \\ System.get_env()) do
    channels
    |> Enum.filter(&(Channel.function?(&1) and Enum.any?(&1.workers, fn worker -> Code.ensure_loaded?(worker.module) end)))
    |> Enum.map(&Channel.process_on/1)
    |> Enum.uniq()
    |> Enum.filter(&Map.has_key?(env, platform_env(&1)))
  end

  defp platform_env(:lambda), do: "AWS_LAMBDA_RUNTIME_API"
  defp platform_env(:cloud_run), do: "K_SERVICE"
  defp platform_env(:container_app), do: "CONTAINER_APP_NAME"

  defp server_tree(channels) do
    Changes.check!(channels)
    Events.attach(channels)

    Supervisor.init(
      [
        {Phoenix.PubSub,
         Keyword.merge(Application.get_env(:imm_queue, :phoenix_pubsub, []),
           name: ImmQueue.PubSub
         )},
        %{id: :pg, start: {:pg, :start_link, [ImmQueue.Group]}},
        {Registry, keys: :unique, name: ImmQueue.Registry},
        {Task.Supervisor, name: ImmQueue.Tasks},
        ImmQueue.Ledger,
        ImmQueue.Nodes,
        Stats | channels |> Enum.filter(&Channel.starts_here?(&1, Config.runner())) |> Enum.flat_map(&Handler.specs/1)
      ],
      strategy: :one_for_one,
      max_restarts: 100
    )
  end

  # A function: no cluster, ledger, stats or limiter. The platform delivers the messages, or starts the app to take them.
  defp function_tree(channels, platforms) do
    Events.attach(channels)
    Events.attach_log()

    Supervisor.init(
      [
        {Registry, keys: :unique, name: ImmQueue.Registry},
        {Task.Supervisor, name: ImmQueue.Tasks}
        | Enum.flat_map(channels, &publish_specs/1) ++ Enum.map(platforms, &runtime/1)
      ],
      strategy: :one_for_one,
      max_restarts: 100
    )
  end

  # Publishing from a function works on the brokers (SQS, Pub/Sub, Service Bus). Phoenix PubSub, Oban and Ra need a server.
  defp publish_specs(channel), do: Handler.publish_specs(channel)

  defp runtime(:lambda), do: ImmQueue.Function.Lambda
  defp runtime(:cloud_run), do: ImmQueue.Function.Http
  defp runtime(:container_app), do: ImmQueue.Function.ContainerApp

  @doc "Emit a custom event, declared in `events: [custom: [...]]`."
  def event(id, name, measurements \\ %{}, metadata \\ %{}),
    do: id |> Config.fetch!() |> Events.emit(name, measurements, metadata)

  @doc "The servers, and those that went down. See `ImmQueue.Nodes.status/0`."
  defdelegate nodes, to: ImmQueue.Nodes, as: :status

  @doc "Send a message (`payload`, and optionally `message_id`, `headers`, `partition_key`, `delay_until`)."
  def send(id, message) do
    channel = Config.fetch!(id)

    Telemetry.span_publish(channel, fn ->
      with {:ok, message} <- Message.new(channel, message),
           :ok <- Handler.publish(channel, message),
           do: {:ok, message.message_id}
    end)
  end
end
