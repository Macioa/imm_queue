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

defmodule ImmQueue.TestNodes do
  @moduledoc "The node settings in config/config.exs, put back after a test changes them."
  def defaults, do: [form_after_ms: 1_500, replica_dir: Path.join(System.tmp_dir!(), "imm_queue_replicas")]
end

defmodule ImmQueue.RaProbe do
  @moduledoc "Drops Ra's note of where a copy is, as a crash before it reaches the disk does."
  def drop_note(name) do
    table = :ra_system.derive_names(:imm_queue_ra).directory_rev
    :ok = :dets.delete(table, String.to_atom("imm_queue_ra_" <> name))
    :dets.sync(table)
  end
end
