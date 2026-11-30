defmodule ImmQueue.MixProject do
  use Mix.Project

  @handlers [:phoenix_pubsub, :oban, :sqs, :rabbitmq, :google_pubsub, :kafka]
  @default_handler %{queue: :phoenix_pubsub, pub_sub: :phoenix_pubsub, logstream: :kafka}

  def project do
    [
      app: :imm_queue,
      version: "0.1.0",
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(),
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto]]

  # The host's config is already loaded when Mix evaluates this file, so it decides
  # which handlers are fetched and compiled. IMM_QUEUE_HANDLERS overrides it ("all" or a list).
  defp handlers do
    case System.get_env("IMM_QUEUE_HANDLERS") do
      nil -> configured_handlers()
      "all" -> @handlers
      names -> names |> String.split(",") |> Enum.map(&String.to_atom/1)
    end
  end

  defp configured_handlers do
    :imm_queue
    |> Application.get_env(:queues_and_streams, [])
    |> Enum.map(&(&1[:handler] || @default_handler[&1[:type]]))
    |> Enum.uniq()
    |> Enum.filter(&(&1 in @handlers))
  end

  defp elixirc_paths do
    broadway = if broadway?(handlers()), do: ["handlers/broadway"], else: []
    test = if Mix.env() == :test, do: ["test/support"], else: []
    ["lib"] ++ broadway ++ Enum.map(handlers() -- [:phoenix_pubsub], &"handlers/#{&1}") ++ test
  end

  defp broadway?(handlers),
    do: Enum.any?(handlers, &(&1 in [:sqs, :rabbitmq, :google_pubsub, :kafka]))

  defp deps do
    [
      {:nimble_options, "~> 1.1"},
      {:phoenix_pubsub, "~> 2.1"},
      {:telemetry, "~> 1.2"},
      {:phoenix_live_dashboard, "~> 0.8", optional: true}
    ] ++ (handlers() |> Enum.flat_map(&handler_deps/1) |> Enum.uniq())
  end

  defp handler_deps(:oban), do: [{:oban, "~> 2.19"}, {:jason, "~> 1.4"}, {:postgrex, "~> 0.19", only: :test}]

  defp handler_deps(:sqs),
    do: [
      {:broadway, "~> 1.2"},
      {:broadway_sqs, "~> 1.0"},
      {:req, "~> 0.5"},
      {:jason, "~> 1.4"}
    ]

  defp handler_deps(:rabbitmq), do: [{:broadway, "~> 1.2"}, {:broadway_rabbitmq, "~> 0.8"}]

  defp handler_deps(:google_pubsub),
    do: [{:broadway, "~> 1.2"}, {:broadway_cloud_pub_sub, "~> 0.9 or ~> 1.0"}, {:goth, "~> 1.4"}]

  defp handler_deps(:kafka), do: [{:broadway, "~> 1.2"}, {:broadway_kafka, "~> 0.7"}]
  defp handler_deps(_), do: []
end
