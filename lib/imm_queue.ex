defmodule ImmQueue do
  @moduledoc """
  Queues, pub-subs and logstreams defined in config. Add `ImmQueue` to your supervision tree
  (after the repo, if any channel runs on Oban).
  """
  use Supervisor
  import Kernel, except: [send: 2]

  alias ImmQueue.{Changes, Config, Handler, Message, Stats, Telemetry}

  def start_link(opts \\ []), do: Supervisor.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    channels = Config.load!()
    Changes.check!(channels)

    Supervisor.init(
      [
        {Phoenix.PubSub,
         Keyword.merge(Application.get_env(:imm_queue, :phoenix_pubsub, []),
           name: ImmQueue.PubSub
         )},
        %{id: :pg, start: {:pg, :start_link, [ImmQueue.Group]}},
        {Registry, keys: :unique, name: ImmQueue.Registry},
        {Task.Supervisor, name: ImmQueue.Tasks},
        Stats | Enum.flat_map(channels, &Handler.child_specs/1)
      ],
      strategy: :one_for_one,
      max_restarts: 100
    )
  end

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
