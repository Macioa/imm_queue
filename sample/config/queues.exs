import Config

config :imm_queue,
  queues_and_streams: [
    [id: "emails", type: :queue, workers: [MyApp.SendEmail]]
  ]
