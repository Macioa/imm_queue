if ImmQueue.Compiled.handler?(:sqs) do
  defmodule ImmQueue.Handlers.SQS.Client do
    @moduledoc "The SQS calls Broadway doesn't make: create, configure, send and measure queues."

    def call(action, payload, endpoint, config) do
      credentials = if config[:access_key_id], do: Map.new(config), else: discovered()

      response =
        Req.post(endpoint,
          headers: [{"x-amz-target", "AmazonSQS." <> action}, {"content-type", "application/x-amz-json-1.0"}],
          body: Jason.encode!(payload),
          decode_body: false,
          aws_sigv4: [
            access_key_id: credentials[:access_key_id],
            secret_access_key: credentials[:secret_access_key],
            token: credentials[:token],
            region: config[:region] || credentials[:region],
            service: :sqs
          ]
        )

      case response do
        {:ok, %{status: 200, body: ""}} -> {:ok, %{}}
        {:ok, %{status: 200, body: body}} -> {:ok, Jason.decode!(body)}
        {:ok, %{status: status, body: body}} -> {:error, {status, body}}
        error -> error
      end
    end

    defp discovered do
      case :aws_credentials.get_credentials() do
        %{} = credentials -> credentials
        _ -> raise "no AWS credentials for sqs"
      end
    end
  end
end
