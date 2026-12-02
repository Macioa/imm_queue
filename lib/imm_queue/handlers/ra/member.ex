if ImmQueue.Compiled.handler?(:ra) do
  defmodule ImmQueue.Handlers.Ra.Member do
    @moduledoc """
    One queue's membership, on every server that runs it. Members are found from the connected servers:
    the group forms with the first `replicas` by name, and its leader adds and replaces members.
    """
    use GenServer
    require Logger

    alias ImmQueue.Config
    alias ImmQueue.Handlers.Ra, as: Handler
    alias ImmQueue.Handlers.Ra.Machine

    @check_ms 1_000
    @call_ms 1_000

    def start_link({_channel, _name, _workers} = args), do: GenServer.start_link(__MODULE__, args)

    @doc "Does this server hold a copy on disk?"
    def copy?(name), do: :ra_directory.uid_of(Handler.system(), Handler.server(name)) != :undefined

    @impl true
    def init({channel, name, _workers}) do
      Process.flag(:trap_exit, true)
      system!()
      :pg.join(ImmQueue.Group, Handler.group(name), self())
      send(self(), :check)

      {:ok, %{channel: channel, name: name, me: {Handler.server(name), node()}, known?: false, alone_since: mono(), down: %{}}}
    end

    @impl true
    def terminate(_reason, %{me: me}), do: :ra.stop_server(Handler.system(), me)

    @impl true
    def handle_info(:check, state) do
      Process.send_after(self(), :check, @check_ms)
      {:noreply, check(state)}
    end

    def handle_info(_, state), do: {:noreply, state}

    defp check(%{me: {server, _}} = state) do
      started? = Process.whereis(server) != nil or restart(state)

      case started? and :ra.members(state.me, @call_ms) do
        {:ok, members, {_, leader}} -> state |> known() |> member(members, leader)
        false -> join(state)
        _ -> without_leader(state)
      end
    end

    # A copy from a group that went on without this server has no leader here. Otherwise a new group,
    # which does not elect on its own.
    defp without_leader(%{me: me} = state) do
      case leader(state) do
        {:ok, members, _} -> if me in members, do: elect(state), else: leave(state)
        :no_leader -> elect(state)
      end
    end

    defp restart(%{me: me} = state) do
      case :ra.restart_server(Handler.system(), me) do
        :ok -> true
        {:error, {:already_started, _}} -> true
        {:error, :name_not_registered} -> recover(state)
        {:error, _} -> false
      end
    end

    # Ra notes which folder holds a copy in a file it writes to disk later. A crash before that leaves
    # the copy on disk unnoted. Its folder's config names it, so note it again.
    defp recover(%{me: {server, _} = me}) do
      dir = :ra_system.fetch(Handler.system()).data_dir

      found =
        Enum.find(ls(dir), fn uid ->
          match?({:ok, %{id: ^me}}, :ra_log.read_config(Path.join(dir, uid)))
        end)

      found != nil and register(server, found) and :ra.restart_server(Handler.system(), me) == :ok
    end

    defp ls(dir) do
      case File.ls(dir) do
        {:ok, names} -> names
        _ -> []
      end
    end

    defp register(server, uid) do
      table = :ra_system.derive_names(Handler.system()).directory_rev
      :ok = :dets.insert(table, {server, uid})
      :ok == :dets.sync(table)
    end

    # ------------------------------------------------------------ without a copy

    # A new group, a new member, or a member whose disk was replaced. The last one joins as new.
    defp join(%{me: me} = state) do
      case leader(state) do
        {:ok, members, leader} ->
          cond do
            me not in members ->
              :ok

            # Added as new: start now, or the change that added it cannot complete
            not had_copy?(leader) ->
              start(state, members)

            # Emptied disk: leave, only with a majority, or the change could not complete
            majority?(leader) ->
              forget(state, leader)

            true ->
              :ok
          end

          %{state | alone_since: mono()}

        :no_leader ->
          found(state)
      end
    end

    # The first server by name starts the group, once enough servers are there or the wait is over
    defp found(state) do
      %{replicas: replicas, form_after_ms: wait} = Map.new(Config.nodes())
      nodes = candidates(state.name)
      ready? = length(nodes) >= replicas or mono() - state.alone_since >= wait

      # A server with a copy is restarting: the group exists
      if ready? and hd(nodes) == node() and not Enum.any?(nodes, &copy_on?(&1, state.name)) do
        ids = nodes |> Enum.take(replicas) |> Enum.map(&{Handler.server(state.name), &1})

        case :ra.start_cluster(Handler.system(), state.name, {:module, Machine, %{}}, ids) do
          {:ok, _, []} -> :ok
          other -> Logger.warning("imm_queue #{state.name}: forming the group: #{inspect(other)}")
        end
      end

      state
    end

    defp start(state, members) do
      case :ra.start_server(Handler.system(), state.name, state.me, {:module, Machine, %{}}, members) do
        :ok -> :ok
        {:error, reason} -> Logger.warning("imm_queue #{state.name}: joining: #{inspect(reason)}")
      end
    end

    defp forget(state, leader) do
      with {:ok, _, _} <- :ra.remove_member(leader, state.me, @call_ms),
           do: Handler.command(state.channel, state.name, {:forget, node()}, 3)
    end

    defp had_copy?(leader) do
      case :ra.leader_query(leader, {Machine, :members, []}, @call_ms) do
        {:ok, {_, nodes}, _} -> node() in nodes
        _ -> true
      end
    end

    defp majority?(leader), do: match?({:ok, _, _}, :ra.consistent_query(leader, {Machine, :members, []}, @call_ms))

    defp copy_on?(node, _name) when node == node(), do: false

    defp copy_on?(node, name) do
      :erpc.call(node, __MODULE__, :copy?, [name], @call_ms)
    catch
      _, _ -> true
    end

    # ------------------------------------------------------------ with a copy

    defp member(state, members, leader) do
      cond do
        state.me not in members -> leave(state)
        leader == node() -> maintain(state, members)
        true -> state
      end
    end

    # Removed while it was away: its copy is old
    defp leave(state) do
      :ra.force_delete_server(Handler.system(), state.me)
      %{state | alone_since: mono()}
    end

    # The leader keeps `replicas` members: one change at a time, adding before removing
    defp maintain(state, members) do
      %{replicas: replicas, replace_after_ms: replace_after} = Map.new(Config.nodes())
      up = candidates(state.name)
      nodes = Enum.map(members, &elem(&1, 1))
      down = Map.new(nodes -- up, &{&1, Map.get(state.down, &1, mono())})
      dead = for {node, since} <- down, mono() - since >= replace_after, do: node
      spare = up -- nodes
      add = fn [node | _] -> :ra.add_member(state.me, {Handler.server(state.name), node}, @call_ms) end
      remove = fn [node | _] -> :ra.remove_member(state.me, {Handler.server(state.name), node}, @call_ms) end

      cond do
        dead != [] and length(nodes) > replicas -> remove.(Enum.sort(dead))
        spare != [] and (dead != [] or length(nodes) < replicas) -> add.(spare)
        true -> :ok
      end

      %{state | down: down}
    end

    defp elect(state) do
      :ra.trigger_election(state.me, @call_ms)
      state
    catch
      :exit, _ -> state
    end

    # The group remembers who has had a copy
    defp known(%{known?: true} = state), do: state

    defp known(state) do
      case Handler.command(state.channel, state.name, {:member, node()}, 1) do
        :ok -> %{state | known?: true}
        _ -> state
      end
    end

    defp leader(state) do
      state.name
      |> candidates()
      |> List.delete(node())
      |> Enum.find_value(:no_leader, fn node ->
        case :ra.members({Handler.server(state.name), node}, @call_ms) do
          {:ok, _, {_, _}} = found -> found
          _ -> nil
        end
      end)
    end

    defp candidates(name),
      do: name |> Handler.group() |> then(&:pg.get_members(ImmQueue.Group, &1)) |> Enum.map(&node/1) |> Enum.uniq() |> Enum.sort()

    # Shared by every group on this server
    defp system! do
      {:ok, _} = Application.ensure_all_started(:ra)
      dir = Path.join(Config.nodes()[:replica_dir], to_string(node()))
      File.mkdir_p!(dir)
      dir = dir |> Path.expand() |> String.to_charlist()
      names = :ra_system.derive_names(Handler.system())
      config = Map.merge(:ra_system.default_config(), %{name: Handler.system(), names: names, data_dir: dir, wal_data_dir: dir})

      case :ra_system.start(config) do
        {:ok, _} -> :ok
        {:error, {:already_started, _}} -> :ok
      end
    end

    defp mono, do: System.monotonic_time(:millisecond)
  end
end
