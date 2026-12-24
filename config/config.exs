import Config

# For this library's own tests: compile every handler
if config_env() == :test do
  handlers = [:phoenix_pubsub, :oban, :sqs, :rabbitmq, :google_pubsub, :service_bus]
  entries = for h <- handlers, do: [id: "#{h}", type: :queue, handler: h, workers: [ImmQueue.TestWorker]]
  # Replicated
  config :imm_queue, queues_and_streams: entries ++ [[id: "replicated", type: :queue, run_on: :cluster, workers: [ImmQueue.TestWorker]]]
  config :imm_queue, nodes: [form_after_ms: 1_500, replica_dir: Path.join(System.tmp_dir!(), "imm_queue_replicas")]
end
