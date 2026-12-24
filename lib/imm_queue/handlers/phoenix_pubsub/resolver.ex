defmodule ImmQueue.Resolver do
  @moduledoc "DNSCluster's own lookup. When it finds nothing, the machine's lookup, so that localhost works."
  @compile {:no_warn_undefined, DNSCluster.Resolver}
  @families %{a: :inet, aaaa: :inet6}

  def lookup(name, type) do
    case DNSCluster.Resolver.lookup(name, type) do
      [] -> machine(name, @families[type])
      found -> found
    end
  end

  defdelegate basename(node), to: DNSCluster.Resolver
  defdelegate connect_node(node), to: DNSCluster.Resolver
  defdelegate list_nodes, to: DNSCluster.Resolver

  defp machine(_name, nil), do: []

  defp machine(name, family) do
    case :inet.getaddrs(String.to_charlist(name), family) do
      {:ok, addresses} -> addresses
      {:error, _} -> []
    end
  end
end
