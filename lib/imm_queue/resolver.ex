defmodule ImmQueue.Resolver do
  @moduledoc "DNSCluster's resolver, using the machine's own lookup so that names like localhost work."
  @compile {:no_warn_undefined, DNSCluster.Resolver}

  def lookup(name, :a), do: addresses(name, :inet)
  def lookup(name, :aaaa), do: addresses(name, :inet6)
  def lookup(name, type), do: DNSCluster.Resolver.lookup(name, type)

  defdelegate basename(node), to: DNSCluster.Resolver
  defdelegate connect_node(node), to: DNSCluster.Resolver
  defdelegate list_nodes, to: DNSCluster.Resolver

  defp addresses(name, family) do
    case :inet.getaddrs(String.to_charlist(name), family) do
      {:ok, addresses} -> addresses
      {:error, _} -> []
    end
  end
end
