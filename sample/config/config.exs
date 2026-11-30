import Config

# Fixed: connections
config :my_app, ecto_repos: [MyApp.Repo]
config :my_app, MyApp.Repo, url: "ecto://postgres:postgres@localhost:55432/postgres", log: false
config :imm_queue, rabbitmq: [connection: [port: 55_672]]
config :imm_queue, sqs: [endpoint: "http://localhost:59324", config: [region: "elasticmq", access_key_id: "x", secret_access_key: "x"]]
config :imm_queue, google_pubsub: [project: "sample", goth: MyApp.Goth]

# The only part a migration changes
import_config "queues.exs"
