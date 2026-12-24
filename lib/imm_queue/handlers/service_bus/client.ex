if ImmQueue.Compiled.handler?(:service_bus) do
  defmodule ImmQueue.Handlers.ServiceBus.Client do
    @moduledoc """
    Reaches a Service Bus namespace with its connection string: AMQP to move messages, HTTPS to make and measure queues.
    """
    require Logger

    alias ImmQueue.{Channel, Config}

    @connect_ms 10_000
    @token_seconds 3_600
    @xmlns "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"
    # Service Bus's highest. Retries and dead letters are the library's own on a server
    @max_delivery_count 2_000
    @default_retention 1_209_600

    @doc "Opens a connection and a session on it, for the caller. Monitor the session: it ends with the connection."
    def connect(channel) do
      %{host: host, port: port, name: name, key: key} = access = access(channel)

      config = %{
        address: String.to_charlist(host),
        hostname: host,
        port: port,
        container_id: "imm_queue-#{System.pid()}-#{System.unique_integer([:positive])}",
        sasl: {:plain, name, key}
      }

      with {:ok, connection} <- config |> Map.merge(tls(access)) |> :amqp10_client.open_connection(),
           :ok <- opened(connection),
           {:ok, session} <- begin_session(connection),
           do: {:ok, %{connection: connection, session: session}}
    end

    def close(%{connection: connection}), do: :amqp10_client.close_connection(connection)

    @doc "A channel's queue name: the id after its `name_prefix`, in the characters Service Bus takes."
    def queue_name(channel), do: channel |> Config.cloud_name(channel.id) |> String.replace(~r/[^\w.-]/, "-")

    @doc """
    Creates the queue, or updates its settings. A connection string without the Manage right can't, so the
    queue must then exist.
    """
    def put_queue(channel) do
      case request(channel, :put, [], description(channel)) do
        {:ok, %{status: status}} when status in [200, 201] -> :ok
        {:ok, %{status: 409}} -> update_queue(channel)
        {:ok, %{status: status}} when status in [401, 403] -> Logger.info("service_bus: no right to create #{queue_name(channel)}")
        other -> raise "service_bus: could not create #{queue_name(channel)}: #{inspect(other)}"
      end
    end

    @doc "How many messages are active, scheduled and dead-lettered. Needs the Manage right."
    def counts(channel) do
      {:ok, %{status: 200, body: body}} = request(channel, :get)
      Map.new(~w(Active Scheduled DeadLetter), &{&1, count(body, &1)})
    end

    @doc "The parts of a connection string, as the Azure portal and Terraform give it."
    def parse(connection_string) do
      parts = connection_string |> String.split(";", trim: true) |> Map.new(&(&1 |> String.split("=", parts: 2) |> List.to_tuple()))
      %{"Endpoint" => endpoint, "SharedAccessKeyName" => name, "SharedAccessKey" => key} = parts
      %{host: host, port: port} = URI.parse(endpoint)
      tls? = parts["UseDevelopmentEmulator"] != "true"
      %{host: host, port: port || if(tls?, do: 5671, else: 5672), tls?: tls?, name: name, key: key}
    end

    defp access(channel) do
      parse(Config.options(channel)[:connection_string] || raise("set config :imm_queue, service_bus: [connection_string: ...]"))
    end

    defp tls(%{tls?: false}), do: %{}

    defp tls(%{host: host}) do
      options = [
        verify: :verify_peer,
        cacerts: :public_key.cacerts_get(),
        server_name_indication: String.to_charlist(host),
        customize_hostname_check: [match_fun: :public_key.pkix_verify_hostname_match_fun(:https)]
      ]

      %{tls_opts: {:secure_port, options}}
    end

    defp opened(connection) do
      receive do
        {:amqp10_event, {:connection, ^connection, :opened}} -> :ok
        {:amqp10_event, {:connection, ^connection, {:closed, reason}}} -> {:error, reason}
      after
        @connect_ms ->
          :amqp10_client.close_connection(connection)
          {:error, :connect_timeout}
      end
    end

    defp begin_session(connection) do
      case :amqp10_client.begin_session_sync(connection, @connect_ms) do
        {:ok, session} ->
          {:ok, session}

        reason ->
          :amqp10_client.close_connection(connection)
          {:error, reason}
      end
    end

    defp update_queue(channel) do
      case request(channel, :put, [{"if-match", "*"}], description(channel)) do
        {:ok, %{status: 200}} -> :ok
        other -> raise "service_bus: could not update #{queue_name(channel)}: #{inspect(other)}"
      end
    end

    # Service Bus reads these settings in this order only
    defp description(channel) do
      settings = [
        LockDuration: "PT5M",
        RequiresSession: Channel.ordered?(channel),
        DefaultMessageTimeToLive: "PT#{channel.delivery.ttl_seconds || @default_retention}S",
        MaxDeliveryCount: @max_delivery_count
      ]

      fields = Enum.map_join(settings, fn {name, value} -> "<#{name}>#{value}</#{name}>" end)

      ~s(<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">) <>
        ~s(<QueueDescription xmlns="#{@xmlns}">#{fields}</QueueDescription></content></entry>)
    end

    defp request(channel, method, headers \\ [], body \\ "") do
      %{host: host} = access = access(channel)
      queue = queue_name(channel)

      Req.request(
        method: method,
        url: "#{Config.options(channel)[:management_url] || "https://#{host}"}/#{queue}?api-version=2021-05",
        headers: [{"authorization", token(access, queue)}, {"content-type", "application/atom+xml;type=entry;charset=utf-8"} | headers],
        body: body,
        decode_body: false,
        retry: false
      )
    end

    defp token(%{host: host, name: name, key: key}, queue) do
      uri = URI.encode_www_form("https://#{host}/#{queue}")
      expiry = System.system_time(:second) + @token_seconds
      signature = :hmac |> :crypto.mac(:sha256, key, "#{uri}\n#{expiry}") |> Base.encode64() |> URI.encode_www_form()
      "SharedAccessSignature sr=#{uri}&sig=#{signature}&se=#{expiry}&skn=#{name}"
    end

    defp count(body, name) do
      case Regex.run(~r/<(?:\w+:)?#{name}MessageCount>(\d+)</, body) do
        [_, count] -> String.to_integer(count)
        nil -> 0
      end
    end
  end
end
