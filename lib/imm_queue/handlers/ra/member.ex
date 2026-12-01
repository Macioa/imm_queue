if ImmQueue.Compiled.handler?(:ra) do
  defmodule ImmQueue.Handlers.Ra.Member do
    @moduledoc "Keeps this server's copy of one queue running, when it is one of the members."
    use GenServer
    require Logger

    alias ImmQueue.Config
    alias ImmQueue.Handlers.Ra, as: Handler
    alias ImmQueue.Handlers.Ra.Machine

    @check_ms 1_000
    @call_ms 1_000

    def start_link({_channel, _name, _workers} = args), do: GenServer.start_link(__MODULE__, args)

    @impl true
    def init({channel, name, _workers}) do
      Process.flag(:trap_exit, true)
      member? = node() in Handler.nodes(channel)
      if member?, do: system!(channel)
      send(self(), :check)
      {:ok, %{channel: channel, name: name, me: {Handler.server(name), node()}, member?: member?, tidy?: member?, known?: false, found?: false}}
    end

    @impl true
    def terminate(_reason, %{member?: true, me: me}), do: :ra.stop_server(Handler.system(), me)
    def terminate(_reason, _state), do: :ok

    @impl true
    def handle_info(:check, state) do
      for node <- Handler.nodes(state.channel), node != node(), do: Node.connect(node)
      Process.send_after(self(), :check, @check_ms)
      {:noreply, if(state.member?, do: check(state), else: state)}
    end

    def handle_info(_, state), do: {:noreply, state}

    defp check(%{me: {server, _}} = state) do
      state = if is_nil(Process.whereis(server)), do: start(state), else: state

      case :ra.members(state.me, @call_ms) do
        {:ok, members, _leader} -> state |> known() |> tidy(members)
        _ -> state |> readd() |> elect()
      end
    end

    # A new group does not elect on its own
    defp elect(state) do
      :ra.trigger_election(state.me, @call_ms)
      state
    catch
      :exit, _ -> state
    end

    # The group may go on without this member, after a change that did not complete
    defp readd(state) do
      with {:ok, members, leader} <- others(state), false <- state.me in members, do: :ra.add_member(leader, state.me, @call_ms)
      state
    end

    # The group remembers who has had a copy
    defp known(%{known?: true} = state), do: state

    defp known(state) do
      case Handler.command(state.channel, state.name, {:member, node()}, 1) do
        :ok -> %{state | known?: true}
        _ -> state
      end
    end

    defp start(%{me: me} = state) do
      case :ra.restart_server(Handler.system(), me) do
        :ok -> state
        {:error, {:already_started, _}} -> state
        {:error, _no_copy_here} -> join(state)
      end
    end

    # Without a copy here: a new group, a new member, or a member whose disk was replaced.
    # The last one must join as new, or it could vote twice.
    defp join(%{me: me} = state) do
      case others(state) do
        {:ok, members, leader} ->
          case me in members and had_copy?(leader) do
            true -> :ra.remove_member(leader, me, @call_ms)
            false -> start_new(state, Enum.uniq([me | members]))
          end

          %{state | found?: true}

        # A group that was seen is never started again from nothing
        :no_leader ->
          if not state.found?, do: start_new(state, Handler.ids(state.channel, state.name))
          state
      end
    end

    defp had_copy?(leader) do
      {:ok, {_, nodes}, _} = :ra.leader_query(leader, {Machine, :members, []}, @call_ms)
      node() in nodes
    end

    defp others(state) do
      state.channel
      |> Handler.ids(state.name)
      |> List.delete(state.me)
      |> Enum.find_value(:no_leader, fn id ->
        case node_up?(id) && :ra.members(id, @call_ms) do
          {:ok, _, {_, _}} = found -> found
          _ -> nil
        end
      end)
    end

    defp node_up?({_, node}), do: node in Node.list()

    defp start_new(state, members) do
      case :ra.start_server(Handler.system(), state.name, state.me, {:module, Machine, %{}}, members) do
        :ok -> :ok
        {:error, reason} -> Logger.error("imm_queue ra #{state.name}: #{inspect(reason)}")
      end
    end

    # Members no longer in the config leave, once per start
    defp tidy(%{tidy?: false} = state, _members), do: state

    defp tidy(state, members) do
      ids = Handler.ids(state.channel, state.name)

      case members -- ids do
        [] ->
          %{state | tidy?: false}

        [old | _] ->
          :ra.remove_member(state.me, old, @call_ms)
          state
      end
    end

    # Shared by every group on this server
    defp system!(channel) do
      {:ok, _} = Application.ensure_all_started(:ra)
      options = Config.options(channel)
      dir = Path.join(options[:data_dir] || ".imm_queue/ra", to_string(node()))
      File.mkdir_p!(dir)
      dir = dir |> Path.expand() |> String.to_charlist()

      config =
        :ra_system.default_config()
        |> Map.merge(Map.new(options[:system] || []))
        |> Map.merge(%{name: Handler.system(), names: :ra_system.derive_names(Handler.system()), data_dir: dir, wal_data_dir: dir})

      case :ra_system.start(config) do
        {:ok, _} -> :ok
        {:error, {:already_started, _}} -> :ok
      end
    end
  end
end
