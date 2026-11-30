defmodule ImmQueue.Limiter do
  @moduledoc "Keeps a consumer at or below `max_concurrency` across connected nodes."

  def run(name, max, fun) when is_nil(name) or is_nil(max), do: fun.()

  def run(name, max, fun) do
    lock = acquire(name, max)

    try do
      fun.()
    after
      :global.del_lock(lock)
    end
  end

  defp acquire(name, max) do
    start = :rand.uniform(max)

    Enum.find_value(0..(max - 1), fn offset ->
      lock = {{ImmQueue, name, rem(start + offset, max)}, self()}
      if :global.set_lock(lock, [node() | Node.list()], 0), do: lock
    end) || wait(name, max)
  end

  defp wait(name, max) do
    Process.sleep(10 + :rand.uniform(20))
    acquire(name, max)
  end
end
