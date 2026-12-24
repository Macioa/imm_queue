defmodule ImmQueue.Handlers.SQS.Event do
  @moduledoc """
  SQS messages as Lambda delivers them. Needs no Broadway, so a function release can leave it out.
  """

  alias ImmQueue.{Clock, Config, Message}

  # SQS hides a message at most 12 hours
  @max_hide_seconds 43_200

  @doc "The longest SQS hides a message."
  def max_hide_seconds, do: @max_hide_seconds

  @doc """
  A record of a Lambda SQS event (`%{"messageId" => ..., "body" => ..., "attributes" => %{"ApproximateReceiveCount" => "2"}}`)
  to `{message, attempt}`. Attempts start at 1.
  """
  def decode_event(%{"body" => body} = record) do
    message = Message.decode(body)
    count = record |> Map.get("attributes", %{}) |> Map.get("ApproximateReceiveCount", "1") |> to_integer()
    {message, attempt(message, count)}
  end

  @doc "The attempt from SQS's receive count, without the receives a delayed message spent waiting."
  def attempt(message, receive_count), do: max(receive_count - delay_receives(message), 1)

  @doc "The queue's name in a record's `eventSourceARN`."
  def source_queue(%{"eventSourceARN" => arn}) when is_binary(arn), do: arn |> String.split(":") |> List.last()
  def source_queue(_record), do: nil

  @doc "A channel's SQS queue name: the id after its `name_prefix`, with `.fifo` when ordered."
  def queue_name(channel) do
    name = channel |> Config.cloud_name(channel.id) |> String.replace(~r/[^\w-]/, "-")
    if ImmQueue.Channel.ordered?(channel), do: name <> ".fifo", else: name
  end

  # A delayed message is received once per 12 hours before it is due
  defp delay_receives(%{delay_until: nil}), do: 0

  defp delay_receives(%{delay_until: iso, published_at: published}),
    do: ceil(max(Clock.from_iso(iso) - published, 0) / (@max_hide_seconds * 1000))

  defp to_integer(count) when is_integer(count), do: count
  defp to_integer(count) when is_binary(count), do: String.to_integer(count)
end
