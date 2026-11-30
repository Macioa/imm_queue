defmodule MyApp.Application do
  use Application

  def start(_type, _args) do
    MyApp.QueueTelemetry.attach()
    Supervisor.start_link([MyApp.Repo, ImmQueue], strategy: :one_for_one)
  end
end

defmodule MyApp.Repo do
  use Ecto.Repo, otp_app: :my_app, adapter: Ecto.Adapters.Postgres
end

defmodule MyApp.SendEmail do
  @behaviour ImmQueue.Worker
  def perform(message) do
    Process.sleep(message.payload["sleep"] || 0)
    IO.puts("SENT #{inspect(__MODULE__)} #{message.payload["n"]} #{message.headers["region"]}")
  end
end

defmodule MyApp.SendEmailBackup do
  @behaviour ImmQueue.Worker
  defdelegate perform(message), to: MyApp.SendEmail
end

defmodule MyApp.DeadEmail do
  @behaviour ImmQueue.Worker
  defdelegate perform(message), to: MyApp.SendEmail
end

defmodule MyApp.Publisher do
  def run do
    for n <- 1..4 do
      {:ok, _} =
        ImmQueue.publish("emails", %{
          message_id: ImmQueue.Message.generate_id(),
          payload: %{n: n, sleep: if(n == 4, do: 600, else: 0)},
          headers: %{region: "us"},
          partition_key: "k"
        })
    end

    Process.sleep(6000)
  end
end

defmodule MyApp.QueueTelemetry do
  require Logger

  def attach,
    do: :telemetry.attach_many("my-app-queue-handler", ImmQueue.Telemetry.events(), &__MODULE__.handle_event/4, %{log_slow_ms: 500})

  def handle_event([:imm_queue, :message, :stop], %{duration: duration}, metadata, %{log_slow_ms: threshold}) do
    ms = System.convert_time_unit(duration, :native, :millisecond)
    if ms > threshold, do: Logger.warning("Slow message on #{metadata.id} took #{ms}ms")
  end

  def handle_event(_event, _measurements, _metadata, _config), do: :ok
end
