defmodule ImmQueue.TestEvents do
  @moduledoc "Event handlers that report to the collector."

  for name <- [Shared, Emails, Reports] do
    defmodule Module.concat(__MODULE__, name) do
      @behaviour ImmQueue.EventHandler
      @name __MODULE__
      @impl true
      def handle_event([:imm_queue | event], measurements, metadata),
        do: send(:global.whereis_name(:imm_collector), {@name, event, measurements, metadata})
    end
  end

  defmodule Reporting do
    @moduledoc "Emits the app's own event from a library event."
    def handle_event([:imm_queue, :entry, :node_down], _, meta), do: ImmQueue.event(meta.id, :paged, %{}, %{about: meta.affected_node})
    def handle_event(_, _, _), do: :ok
  end

  defmodule Broken do
    def handle_event(_, _, _), do: raise("broken handler")
  end
end

defmodule ImmQueue.LedgerProbe do
  def forget(node), do: :sys.replace_state(ImmQueue.Nodes, &%{&1 | nodes: Map.delete(&1.nodes, node)})

  def once(collector, key, ms) do
    ImmQueue.Ledger.once(key, fn ->
      send(collector, {:ran, key, node()})
      Process.sleep(ms)
    end)
  end
end
