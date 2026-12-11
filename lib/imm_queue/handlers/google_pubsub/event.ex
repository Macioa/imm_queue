defmodule ImmQueue.Handlers.GooglePubSub.Event do
  @moduledoc """
  Pub/Sub messages as a push subscription delivers them. Needs no Broadway, so a function release can leave it out.
  """

  alias ImmQueue.Message

  @doc """
  A push envelope (`%{"message" => %{"data" => base64, "publishTime" => ...}, "subscription" => ..., "deliveryAttempt" => 2}`)
  to `{message, attempt}`. `deliveryAttempt` is only sent when the subscription has a dead-letter policy; without one it is 1.
  """
  def decode_event(%{"message" => %{"data" => data} = pushed} = envelope) do
    message = data |> Base.decode64!() |> Message.decode()
    {%{message | published_at: published_at(pushed["publishTime"]) || message.published_at}, max(envelope["deliveryAttempt"] || 1, 1)}
  end

  @doc "The subscription's short name in an envelope."
  def subscription(%{"subscription" => path}) when is_binary(path), do: path |> String.split("/") |> List.last()
  def subscription(_envelope), do: nil

  # publishTime, because Google's own dead-lettering republishes the original body
  defp published_at(nil), do: nil

  defp published_at(iso) do
    case DateTime.from_iso8601(iso) do
      {:ok, at, _} -> DateTime.to_unix(at, :millisecond)
      _ -> nil
    end
  end
end
