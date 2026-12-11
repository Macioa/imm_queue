if Code.ensure_loaded?(Req) do
  defmodule ImmQueue.Function.Lambda do
    @moduledoc """
    The AWS Lambda runtime for `process_on: [id: :lambda]`. Loops on the Runtime API at `AWS_LAMBDA_RUNTIME_API`:
    takes the next invocation, runs it through `ImmQueue.Invoker` and posts the response (or the error).
    The release starts it on its own (`bin/<name> start`), so the image needs no other bootstrap.
    """
    use Task, restart: :permanent

    require Logger

    alias ImmQueue.Invoker

    @version "2018-06-01"

    @doc "Options: `api` (host:port of the Runtime API, default `AWS_LAMBDA_RUNTIME_API`)."
    def start_link(opts \\ []) do
      api = opts[:api] || System.get_env("AWS_LAMBDA_RUNTIME_API") || raise "imm_queue lambda: AWS_LAMBDA_RUNTIME_API is not set"
      Task.start_link(__MODULE__, :loop, ["http://#{api}/#{@version}/runtime"])
    end

    @doc false
    def loop(base) do
      base |> next() |> invoke(base)
      loop(base)
    end

    defp next(base) do
      response = Req.get!(base <> "/invocation/next", receive_timeout: :infinity, retry: false, decode_body: false)
      {response |> Req.Response.get_header("lambda-runtime-aws-request-id") |> List.first(), response.body}
    end

    defp invoke({request_id, body}, base) do
      result = body |> JSON.decode!() |> Invoker.run(:lambda)
      post(base <> "/invocation/#{request_id}/response", result)
    rescue
      error ->
        Logger.error("imm_queue lambda: invocation #{request_id} failed: " <> Exception.format(:error, error, __STACKTRACE__))

        post(base <> "/invocation/#{request_id}/error", %{
          "errorMessage" => Exception.message(error),
          "errorType" => inspect(error.__struct__)
        })
    end

    defp post(url, body), do: Req.post!(url, body: JSON.encode!(body), headers: [{"content-type", "application/json"}], retry: false)
  end
end
