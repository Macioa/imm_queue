defmodule ImmQueue.Cluster do
  @moduledoc "Finds ImmQueue's processes: on this server by key, and on the connected servers by group."

  @doc "The name of a process only this server knows."
  def via(key), do: {:via, Registry, {ImmQueue.Registry, key}}

  @doc "The servers with a process in the group, each once."
  def nodes(group), do: ImmQueue.Group |> :pg.get_members(group) |> Enum.map(&node/1) |> Enum.uniq()
end
