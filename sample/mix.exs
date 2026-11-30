defmodule MyApp.MixProject do
  use Mix.Project

  def project, do: [app: :my_app, version: "0.1.0", elixir: "~> 1.18", deps: deps()]
  def application, do: [mod: {MyApp.Application, []}, extra_applications: [:logger]]

  defp deps, do: [{:imm_queue, path: ".."}, {:imm_queue_dep_manager, path: "../../imm_queue_dep_manager"}, {:ecto_sql, "~> 3.12"}, {:postgrex, "~> 0.19"}]
end
