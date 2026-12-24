defmodule ImmQueue.Message do
  @moduledoc """
  A message. The payload is JSON on every handler, so workers see the same string-keyed
  data before and after a migration.
  """

  alias ImmQueue.Clock

  @type t :: %__MODULE__{}
  @fields [:message_id, :payload, :headers, :partition_key, :delay_until]
  @internal [:channel, :published_at, :delivery_id]
  defstruct @fields ++ @internal

  def new(channel, attrs) do
    attrs = Map.new(attrs, fn {key, value} -> {to_string(key), value} end)

    with :ok <- known(attrs),
         :ok <- check(Map.has_key?(attrs, "payload"), "payload is required"),
         {:ok, payload} <- json(attrs["payload"]),
         {:ok, message_id} <- optional_string(attrs["message_id"], "message_id"),
         {:ok, key} <- optional_string(attrs["partition_key"], "partition_key"),
         :ok <- partition_key(channel, key),
         {:ok, headers} <- headers(attrs["headers"] || %{}),
         {:ok, delay} <- delay(channel, attrs["delay_until"]) do
      {:ok,
       %__MODULE__{
         message_id: message_id || generate_id(),
         payload: payload,
         headers: headers,
         partition_key: if(channel.delivery.ordering == :unordered, do: nil, else: key),
         delay_until: delay,
         channel: channel.id,
         published_at: now(),
         delivery_id: generate_id()
       }}
    end
  end

  def encode(message), do: message |> to_map() |> JSON.encode!()
  def decode(binary), do: binary |> JSON.decode!() |> from_map()

  def to_map(message),
    do: message |> Map.from_struct() |> Map.new(fn {key, value} -> {to_string(key), value} end)

  def from_map(map) do
    struct(
      __MODULE__,
      for(key <- @fields ++ @internal, do: {key, map[to_string(key)]})
    )
  end

  defdelegate now, to: Clock

  @doc "Milliseconds until the message is due. 0 when due."
  def wait_ms(%{delay_until: nil}), do: 0

  def wait_ms(%{delay_until: iso}), do: max(Clock.from_iso(iso) - now(), 0)

  def expired?(%{delivery: %{ttl_seconds: nil}}, _message), do: false

  def expired?(%{delivery: %{ttl_seconds: ttl}}, message),
    do: now() >= message.published_at + ttl * 1000

  @doc "The key, or its hash when it doesn't fit the broker's limits."
  def fit_key(key, true), do: key
  def fit_key(key, false), do: :sha256 |> :crypto.hash(key) |> Base.encode16()

  def generate_id, do: 16 |> :crypto.strong_rand_bytes() |> Base.encode16(case: :lower)

  defp known(attrs) do
    case Map.keys(attrs) -- Enum.map(@fields, &to_string/1) do
      [] -> :ok
      unknown -> {:error, "unknown message fields: #{Enum.join(unknown, ", ")}"}
    end
  end

  defp json(payload) do
    {:ok, payload |> JSON.encode!() |> JSON.decode!()}
  rescue
    error -> {:error, "payload must be JSON encodable: #{Exception.message(error)}"}
  end

  defp optional_string(value, _name) when is_nil(value) or (is_binary(value) and value != ""),
    do: {:ok, value}

  defp optional_string(_value, name), do: {:error, "#{name} must be a non-empty string"}

  defp partition_key(%{delivery: %{ordering: :partitioned_fifo}}, nil),
    do: {:error, "partition_key is required"}

  defp partition_key(_channel, _key), do: :ok

  defp headers(headers) do
    headers = Map.new(headers, fn {key, value} -> {to_string(key), value} end)

    if Enum.all?(Map.values(headers), &is_binary/1),
      do: {:ok, headers},
      else: {:error, "headers must be strings"}
  end

  defp delay(_channel, nil), do: {:ok, nil}

  defp delay(%{type: type, handler: handler}, _) when type != :queue or handler == :google_pubsub,
    do: {:error, "delay_until is not supported on this channel"}

  defp delay(_channel, %DateTime{} = at), do: {:ok, DateTime.to_iso8601(at)}

  defp delay(_channel, iso) when is_binary(iso) do
    case DateTime.from_iso8601(iso) do
      {:ok, _, _} -> {:ok, iso}
      _ -> {:error, "delay_until must be ISO 8601 with an offset"}
    end
  end

  defp delay(_channel, _), do: {:error, "delay_until must be ISO 8601"}

  defp check(true, _), do: :ok
  defp check(false, reason), do: {:error, reason}
end
