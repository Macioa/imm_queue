defmodule ImmQueue.Invoker do
  @moduledoc """
  Runs the messages of one function invocation: a platform event is decoded, each message goes through
  `ImmQueue.Runner` like on a server, and the outcomes become the platform's response.

  | Platform | Event | `:done` / `:failed` | `{:retry, _}` |
  |---|---|---|---|
  | `:lambda` | an SQS batch (`%{"Records" => [...]}`) | left out | listed in `batchItemFailures` |
  | `:cloud_run` | a Pub/Sub push envelope | `204` | `503` |

  A failed message is never republished here: the queue's redrive policy (SQS) or dead-letter policy (Pub/Sub)
  moves it once its attempts run out. Without `max_retries` a message is always given back, so that policy alone
  decides; with it, a message past its retries is dropped.
  """

  require Logger

  alias ImmQueue.{Channel, Config, Message, Runner}
  alias ImmQueue.Handlers.GooglePubSub.Event, as: PushEvent
  alias ImmQueue.Handlers.SQS.Event, as: SQSEvent

  @doc """
  Run a platform event. Lambda returns `%{"batchItemFailures" => [%{"itemIdentifier" => message_id}]}`,
  Cloud Run returns the HTTP status.
  """
  def run(event, platform)

  def run(%{"Records" => records}, :lambda) do
    consumers = consumers(:lambda)

    {failed, _blocked} =
      Enum.reduce(records, {[], MapSet.new()}, fn record, {failed, blocked} ->
        consumer = route(consumers, SQSEvent.source_queue(record))
        outcome = if blocked?(consumer, record, blocked), do: {:retry, 0}, else: run_record(consumer, record)
        lambda_outcome(outcome, record, consumer, {failed, blocked})
      end)

    lambda_response(Enum.reverse(failed))
  end

  def run(%{"message" => _} = envelope, :cloud_run) do
    consumers(:cloud_run) |> route(PushEvent.subscription(envelope)) |> run_envelope(envelope) |> cloud_run_response()
  end

  def run(event, platform) do
    Logger.error("imm_queue #{platform}: not an event it can run: #{inspect(event, limit: 5, printable_limit: 200)}")
    raise ArgumentError, "imm_queue #{inspect(platform)} can't run this event"
  end

  @doc "The `{name, channel, workers}` this release runs on `platform`."
  def consumers(platform) do
    for channel <- Config.all(),
        Channel.process_on(channel) == platform,
        present = Enum.filter(channel.workers, &Code.ensure_loaded?(&1.module)),
        {name, workers} <- Channel.consumers(%{channel | workers: present}),
        workers != [],
        do: {name, channel, workers}
  end

  # The consumer named by the event, or the only one there is
  defp route([only], _name), do: only
  defp route(consumers, name), do: Enum.find(consumers, &(key(&1) == name))

  defp key({name, %{handler: :sqs} = channel, _workers}), do: if(name == channel.id, do: SQSEvent.queue_name(channel), else: name)
  defp key({name, channel, _workers}), do: Config.cloud_name(channel, name)

  defp run_record(nil, record), do: unroutable(:lambda, SQSEvent.source_queue(record))
  defp run_record(consumer, record), do: decode_and_run(consumer, fn -> SQSEvent.decode_event(record) end)

  defp run_envelope(nil, envelope), do: unroutable(:cloud_run, PushEvent.subscription(envelope))
  defp run_envelope(consumer, envelope), do: decode_and_run(consumer, fn -> PushEvent.decode_event(envelope) end)

  defp unroutable(platform, name) do
    Logger.error("imm_queue #{platform}: no #{platform} queue in this release for #{inspect(name)}")
    {:retry, 0}
  end

  defp decode_and_run({_name, channel, workers}, decode) do
    {message, attempt} = decode.()
    message = %{message | channel: channel.id}

    case Message.wait_ms(message) do
      0 -> Runner.run(channel, workers, message, attempt: attempt)
      ms -> {:retry, ms}
    end
  rescue
    error ->
      Logger.error("imm_queue #{inspect(channel.id)}: could not run a message: #{Exception.message(error)}")
      {:retry, 0}
  end

  # ------------------------------------------------------------ lambda

  # After a failure in an ordered queue, the rest of that message group must wait for it (SQS FIFO)
  defp blocked?({_name, channel, _workers}, record, blocked),
    do: Channel.ordered?(channel) and MapSet.member?(blocked, group(record))

  defp blocked?(nil, _record, _blocked), do: false

  defp lambda_outcome(outcome, _record, _consumer, acc) when outcome in [:done, :failed], do: acc

  defp lambda_outcome(_retry_or_redeliver, record, consumer, {failed, blocked}) do
    blocked = if consumer && Channel.ordered?(elem(consumer, 1)), do: MapSet.put(blocked, group(record)), else: blocked
    {[record["messageId"] | failed], blocked}
  end

  defp group(record), do: get_in(record, ["attributes", "MessageGroupId"])

  defp lambda_response(failed), do: %{"batchItemFailures" => Enum.map(failed, &%{"itemIdentifier" => &1})}

  # ------------------------------------------------------------ cloud run

  defp cloud_run_response(outcome) when outcome in [:done, :failed], do: 204
  defp cloud_run_response(_retry_or_redeliver), do: 503
end
