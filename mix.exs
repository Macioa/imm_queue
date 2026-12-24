defmodule ImmQueue.MixProject do
  use Mix.Project

  def project do
    [
      app: :imm_queue,
      version: "0.0.5",
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto]]

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  # The app chooses the optional ones, normally through imm_dep_manager
  defp deps do
    [
      {:nimble_options, "~> 1.1"},
      {:phoenix_pubsub, "~> 2.1"},
      {:telemetry, "~> 1.2"},
      {:phoenix_live_dashboard, "~> 0.8", optional: true},
      {:dns_cluster, "~> 0.2", optional: true},
      {:oban, "~> 2.19", optional: true},
      {:ra, "~> 3.3", optional: true},
      {:broadway, "~> 1.2", optional: true},
      {:broadway_sqs, "~> 1.0", optional: true},
      {:broadway_rabbitmq, "~> 0.8", optional: true},
      {:broadway_cloud_pub_sub, "~> 0.9 or ~> 1.0", optional: true},
      # Finds the AWS credentials (env, ECS, EC2); broadway_sqs brings it too
      {:aws_credentials, "~> 1.0", optional: true},
      {:goth, "~> 1.4", optional: true},
      # Azure Service Bus speaks AMQP 1.0
      {:amqp10_client, "~> 4.3", optional: true},
      {:req, "~> 0.5", optional: true},
      {:jason, "~> 1.4", optional: true},
      # The function runtimes: req for Lambda's Runtime API, bandit and plug for Cloud Run's push endpoint
      {:bandit, "~> 1.5", optional: true},
      {:plug, "~> 1.16", optional: true},
      {:postgrex, "~> 0.19", only: :test}
    ] ++ kafka(System.get_env("IMM_QUEUE_WITHOUT"))
  end

  # For developing this library where Kafka's C code can't be built
  defp kafka("kafka"), do: []
  defp kafka(_), do: [{:broadway_kafka, "~> 0.7", optional: true}]
end
