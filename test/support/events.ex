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

  defmodule Broken do
    def handle_event(_, _, _), do: raise("broken handler")
  end
end
