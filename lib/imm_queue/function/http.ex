if Code.ensure_loaded?(Bandit) and Code.ensure_loaded?(Plug.Router) do
  defmodule ImmQueue.Function.Http do
    @moduledoc """
    The Cloud Run runtime for `process_on: [id: :cloud_run]`: an HTTP endpoint on `PORT` (default 8080) for a
    Pub/Sub push subscription. `POST /` runs a push envelope through `ImmQueue.Invoker` and answers 204 (settled)
    or 503 (run again). `GET /healthz` is the startup probe.
    """
    use Plug.Router

    alias ImmQueue.Invoker

    plug(:match)
    plug(Plug.Parsers, parsers: [:json], json_decoder: JSON, pass: ["*/*"])
    plug(:dispatch)

    @doc "Options: `port` (default `PORT`, then 8080)."
    def child_spec(opts) do
      port = opts[:port] || String.to_integer(System.get_env("PORT", "8080"))
      Supervisor.child_spec({Bandit, plug: __MODULE__, port: port, startup_log: false}, id: __MODULE__)
    end

    post "/" do
      send_resp(conn, Invoker.run(conn.body_params, :cloud_run), "")
    end

    get "/healthz" do
      send_resp(conn, 200, "ok")
    end

    match _ do
      send_resp(conn, 404, "")
    end
  end
end
