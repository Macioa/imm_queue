import Config

# For this library's own tests: compile every handler
if config_env() == :test do
  handlers = [:phoenix_pubsub, :oban, :ra, :sqs, :rabbitmq, :google_pubsub]
  config :imm_queue, queues_and_streams: for(h <- handlers, do: [id: "#{h}", type: :queue, handler: h, workers: [ImmQueue.TestWorker]])
end
