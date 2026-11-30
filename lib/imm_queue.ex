defmodule ImmQueue do
  @moduledoc """
  Queues, pub-subs and logstreams defined in config. Add `ImmQueue` to your supervision tree
  (after the repo, if any channel runs on Oban).
  """
  use Supervisor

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
        Stats | channels |> Enum.reject(&(&1.id in publish_only())) |> Enum.flat_map(&Handler.child_specs/1)
      ],
      strategy: :one_for_one,
      max_restarts: 100
    )
  end

  # phoenix_pubsub channels this server sends to but never runs
  defp publish_only, do: Application.get_env(:imm_queue, :publish_only, [])

  @doc "Publish a message (`payload`, and optionally `message_id`, `headers`, `partition_key`, `delay_until`)."
  def publish(id, message) do
    channel = Config.fetch!(id)

    Telemetry.span_publish(channel, fn ->
      with {:ok, message} <- Message.new(channel, message),
           :ok <- Handler.publish(channel, message),
           do: {:ok, message.message_id}
    end)
  end
end
