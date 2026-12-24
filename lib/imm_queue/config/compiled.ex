defmodule ImmQueue.Compiled do
  @moduledoc "Which handlers to compile: those the config uses, when their dependency is present."

  alias ImmQueue.Catalog

  @entries Application.compile_env(:imm_queue, :queues_and_streams, [])
  # Only the producers present when this library was compiled
  @consuming for name <- Catalog.handlers(), producer = Catalog.handler(name)[:producer], Code.ensure_loaded?(producer), do: name

  @doc "The handler an entry runs on. Clustered phoenix_pubsub entries are replicated, on Ra."
  def handler(entry) do
    entry = Map.new(entry)

    cond do
      entry[:type] == :logstream -> entry[:handler] || :kafka
      replicated?(entry[:handler], entry[:run_on], entry[:delivery]) -> :ra
      true -> entry[:handler] || Catalog.default_handler(entry[:type])
    end
  end

  @doc "A clustered phoenix_pubsub entry is copied to several servers unless it asks for memory."
  def replicated?(handler, run_on, delivery),
    do: handler in [nil, :phoenix_pubsub] and run_on == :cluster and (delivery || [])[:durability] != :memory

  def handler?(handler), do: handler in used() and Code.ensure_loaded?(Catalog.handler(handler).dependency)

  @doc "Whether the handler was compiled with what consuming on a server needs."
  def consumer?(handler), do: is_nil(Catalog.handler(handler)[:producer]) or handler in @consuming

  @doc """
  The optional packages a release needs: those of the handlers in use, and of the function
  `platforms` (`:lambda`, `:cloud_run`, `:container_app`) its workers run on. A build that drops unused packages keeps them.
  """
  def packages(platforms \\ []), do: Catalog.packages(used() ++ platforms)

  def broadway?, do: Enum.any?(Catalog.brokers(), &(handler?(&1) and consumer?(&1)))

  defp used, do: @entries |> Enum.map(&handler/1) |> Enum.uniq()
end
