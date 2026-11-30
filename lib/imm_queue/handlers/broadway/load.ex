if ImmQueue.Compiled.broadway?() do
  defmodule ImmQueue.Pipeline.Load do
    @moduledoc "How busy each pipeline's processors are, from Broadway's own events."

    def attach, do: :telemetry.attach(__MODULE__, [:broadway, :processor, :stop], &__MODULE__.handle_event/4, nil)

    def handle_event(_event, %{duration: duration}, %{topology_name: topology}, _config) do
      ImmQueue.Stats.add({{:pipeline, topology}, nil, :busy_us}, System.convert_time_unit(duration, :native, :microsecond))
    end

    def details(channel, rates) do
      for {name, _} <- ImmQueue.Channel.consumers(channel),
          topology = ImmQueue.Pipeline.name(name),
          Process.whereis(topology),
          {stage, [_ | _] = parts} <- Broadway.topology(topology),
          part <- parts do
        "#{name} #{stage}: #{part[:concurrency]}" <> if(stage == :processors, do: ", load #{load(rates, topology, part)}%", else: "")
      end
    end

    defp load(rates, topology, %{concurrency: n}), do: round(Map.get(rates, {{:pipeline, topology}, nil, :busy_us}, 0) / 10_000 / n)
  end
end
