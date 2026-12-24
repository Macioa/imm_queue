defmodule ImmQueue.Clock do
  @moduledoc "Times in milliseconds."

  @doc "The wall clock, for times other servers read."
  def now, do: System.system_time(:millisecond)

  @doc "Only for measuring how long something takes on this server."
  def monotonic, do: System.monotonic_time(:millisecond)

  @doc "An ISO 8601 time with an offset, as `now/0` counts. nil when it is not one."
  def from_iso(iso) do
    case DateTime.from_iso8601(iso) do
      {:ok, at, _offset} -> DateTime.to_unix(at, :millisecond)
      _ -> nil
    end
  end
end
