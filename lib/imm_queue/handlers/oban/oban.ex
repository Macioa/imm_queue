if ImmQueue.Compiled.handler?(:oban) do
  defmodule ImmQueue.Handlers.Oban do
    @moduledoc """
    Durable queues in the app's database. One Oban instance per channel, on the repo in
    `config :imm_queue, oban: [repo: ...]` or else the app's first Ecto repo.
    The Oban table is created at startup unless `migrate: false`.
    """
    @behaviour ImmQueue.Handler

    import Ecto.Query
    alias ImmQueue.{Channel, Config, Message}
    alias ImmQueue.Handlers.Oban.Worker

    @job_options [:priority, :tags, :replace, :unique]
    @queue_options [:paused, :dispatch_cooldown, :refresh_interval, :ack_async, :ack_retry_attempts, :ack_retry_backoff]
    @own_options [:migrate]
    @unfinished ["available", "executing", "retryable", "scheduled"]
    @no_limit 50
    # The retry limit is ImmQueue's. Oban's must not stop a message whose server died.
    @max_attempts 1_000_000

    @impl true
    def child_specs(channel), do: [%{id: {__MODULE__, channel.id}, type: :supervisor, start: {__MODULE__, :start_link, [channel]}}]

    def start_link(channel) do
      {_own, options} = channel |> Config.options() |> Keyword.drop(@job_options) |> Keyword.split(@own_options)
      {queue, instance} = Keyword.split(options, @queue_options)
      limit = Channel.max_concurrency(channel) || @no_limit
      instance = Keyword.put_new_lazy(instance, :repo, &default_repo!/0)
      if Config.options(channel)[:migrate] != false, do: migrate(instance)

      [plugins: [Oban.Plugins.Lifeline, Oban.Plugins.Pruner]]
      |> Keyword.merge(instance)
      |> Keyword.merge(name: name(channel), queues: [{queue(channel), [limit: limit] ++ queue}])
      |> Oban.start_link()
    end

    @impl true
    def details(channel, _rates), do: for({state, n} <- stats(channel), do: "#{state} jobs: #{n}")

    @impl true
    def publish(channel, message) do
      job = Config.options(channel) |> Keyword.take(@job_options)

      changeset =
        Worker.new(
          Message.to_map(message),
          Keyword.merge(job,
            queue: queue(channel),
            max_attempts: if(Channel.at_most_once?(channel), do: 1, else: @max_attempts),
            meta: meta(channel, message)
          ) ++ scheduled(message)
        )

      case Oban.insert(name(channel), changeset) do
        {:ok, _} -> :ok
        error -> error
      end
    end

    @impl true
    def stats(channel) do
      config = Oban.config(name(channel))
      query = from(j in Oban.Job, where: j.queue == ^channel.id, group_by: j.state, select: {j.state, count(j.id)})
      states = config |> Oban.Repo.all(query) |> Map.new()
      count = fn names -> Enum.sum_by(names, &Map.get(states, &1, 0)) end

      %{
        waiting: count.(["available", "scheduled"]),
        running: count.(["executing"]),
        retrying: count.(["retryable"]),
        dead: count.(["cancelled", "discarded"])
      }
    end

    @doc "Is an older message in this job's lane unfinished? Returns its state."
    def blocked_by(%{meta: %{"lane" => lane}} = job) do
      query =
        from(j in Oban.Job,
          where: j.queue == ^job.queue and j.id < ^job.id and j.state in @unfinished,
          where: fragment("?->>'lane' = ?", j.meta, ^lane) and fragment("?->>'delayed' IS NULL", j.meta),
          order_by: j.id,
          limit: 1,
          select: j.state
        )

      Oban.Repo.one(job.conf, query)
    end

    def blocked_by(_job), do: nil

    def name(channel), do: {__MODULE__, channel.id}

    # Ids come from config, so this makes one atom per channel
    defp queue(channel), do: String.to_atom(channel.id)

    defp meta(channel, message) do
      lane = Channel.lane(channel, message)
      Map.merge(if(lane, do: %{lane: lane}, else: %{}), if(message.delay_until, do: %{delayed: "true"}, else: %{}))
    end

    defp scheduled(%{delay_until: nil}), do: []

    defp scheduled(%{delay_until: iso}) do
      {:ok, at, _} = DateTime.from_iso8601(iso)
      [scheduled_at: at]
    end

    defp default_repo! do
      Enum.find_value(Application.loaded_applications(), fn {app, _, _} ->
        app |> Application.get_env(:ecto_repos, []) |> List.first()
      end) || raise "set the repo for oban: config :imm_queue, oban: [repo: MyApp.Repo]"
    end

    defp migrate(instance) do
      Ecto.Migrator.run(instance[:repo], [{20_200_101_000_000, ImmQueue.Handlers.Oban.Migration}], :up, all: true, log: false)
    end
  end
end
