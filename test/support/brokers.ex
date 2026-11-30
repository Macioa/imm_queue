if Code.ensure_loaded?(Oban) and Code.ensure_loaded?(Ecto.Adapters.Postgres) do
  defmodule ImmQueue.Brokers do
    @moduledoc "Local brokers: Postgres on 55432, RabbitMQ on 55672, elasticmq on 59324."

    defmodule Repo do
      use Ecto.Repo, otp_app: :imm_queue, adapter: Ecto.Adapters.Postgres
    end

    @repo [url: "ecto://postgres:postgres@localhost:55432/postgres", pool_size: 20, log: false]
    @rabbit [port: 55_672]
    @sqs [endpoint: "http://localhost:59324", config: [region: "elasticmq", access_key_id: "x", secret_access_key: "x"]]

    def env, do: [oban: [repo: Repo], rabbitmq: [connection: @rabbit], sqs: @sqs]

    def setup do
      for {key, value} <- env(), do: Application.put_env(:imm_queue, key, value)
      start_repo()
      :ok
    end

    def start_repo do
      for app <- [:postgrex, :ecto_sql, :oban, :amqp, :req, :broadway], do: {:ok, _} = Application.ensure_all_started(app)

      Application.put_env(:imm_queue, Repo, @repo)

      case Repo.start_link() do
        {:ok, pid} -> Process.unlink(pid)
        {:error, {:already_started, _}} -> :ok
      end
    end

    @doc "Removes what earlier tests left on the brokers."
    def reset(channels) do
      for {handler, id} <- channels, do: reset(handler, id)
      ImmQueue.Harness.stop()
      ImmQueue.Harness.runs(0)
    end

    defp reset(:oban, _), do: Repo.query("TRUNCATE oban_jobs")

    defp reset(:rabbitmq, id) do
      ImmQueue.Harness.stop()
      {:ok, connection} = AMQP.Connection.open(@rabbit)
      {:ok, amqp} = AMQP.Channel.open(connection)
      suffixes = ["", ".MyApp.Welcome", ".MyApp.Audit", ".global"] ++ Enum.map(0..7, &".#{&1}")
      for suffix <- suffixes, do: AMQP.Queue.delete(amqp, id <> suffix)
      AMQP.Connection.close(connection)
    end

    defp reset(:sqs, id) do
      ImmQueue.Harness.stop()

      for name <- [id, id <> ".fifo"] do
        {:ok, _} = Application.ensure_all_started(:req)
        url = "#{@sqs[:endpoint]}/000000000000/#{name}"
        ImmQueue.Handlers.SQS.Client.call("DeleteQueue", %{"QueueUrl" => url}, @sqs[:endpoint], @sqs[:config])
      end
    end

    defp reset(_, _), do: :ok
  end
end
