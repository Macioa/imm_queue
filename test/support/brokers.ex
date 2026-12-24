if Code.ensure_loaded?(Oban) and Code.ensure_loaded?(Ecto.Adapters.Postgres) do
  defmodule ImmQueue.Brokers do
    @moduledoc "Local brokers: Postgres on 55432, RabbitMQ on 55672, elasticmq on 59324, floci-az on 54577 and 5673."

    defmodule Repo do
      use Ecto.Repo, otp_app: :imm_queue, adapter: Ecto.Adapters.Postgres
    end

    @repo [url: "ecto://postgres:postgres@localhost:55432/postgres", pool_size: 20, log: false]
    @rabbit [port: 55_672]
    @sqs [endpoint: "http://localhost:59324", config: [region: "elasticmq", access_key_id: "x", secret_access_key: "x"]]

    @bus "http://localhost:54577/devstoreaccount1-servicebus"
    @service_bus [
      connection_string: "Endpoint=sb://localhost:5673;SharedAccessKeyName=test;SharedAccessKey=test;UseDevelopmentEmulator=true",
      management_url: @bus
    ]

    def env, do: [oban: [repo: Repo], rabbitmq: [connection: @rabbit], sqs: @sqs, service_bus: @service_bus]

    def setup do
      emulate_sessions()
      for {key, value} <- env(), do: Application.put_env(:imm_queue, key, value)
      start_repo()
      :ok
    end

    def start_repo do
      for app <- [:postgrex, :ecto_sql, :oban, :amqp, :amqp10_client, :req, :broadway], do: {:ok, _} = Application.ensure_all_started(app)

      Application.put_env(:imm_queue, Repo, @repo)

      case Repo.start_link() do
        {:ok, pid} -> Process.unlink(pid)
        {:error, {:already_started, _}} -> :ok
      end
    end

    # floci-az reads a session filter only without its AMQP type, which amqp10_client always adds and Azure takes.
    defp emulate_sessions do
      dir = Path.join(System.tmp_dir!(), "imm_queue_amqp10_#{System.pid()}")
      file = Path.join(dir, "amqp10_client_session.erl")
      deps = Mix.Project.deps_paths()
      source = File.read!(Path.join(deps[:amqp10_client], "src/amqp10_client_session.erl"))
      typed = "{{symbol, Name}, {described, Descriptor, V}}"
      true = String.contains?(source, typed)

      File.mkdir_p!(dir)
      File.write!(file, String.replace(source, typed, "begin _ = Descriptor, {{symbol, Name}, V} end"))

      include =
        for path <- ["amqp10_client/include", "amqp10_client/src", "."],
            do: {:i, deps[:amqp10_client] |> Path.dirname() |> Path.join(path) |> String.to_charlist()}

      {:ok, module} = :compile.file(String.to_charlist(file), include ++ [:report_errors, outdir: String.to_charlist(dir)])

      :code.add_patha(String.to_charlist(dir))
      :code.purge(module)
      {:module, _} = :code.load_file(module)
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

    defp reset(:service_bus, id) do
      ImmQueue.Harness.stop()
      Req.delete!("#{@bus}/#{id}", retry: false)
    end

    defp reset(_, _), do: :ok
  end
end
