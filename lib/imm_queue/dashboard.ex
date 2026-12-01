if Code.ensure_loaded?(Phoenix.LiveDashboard.PageBuilder) do
  defmodule ImmQueue.Dashboard do
    @moduledoc """
    Read-only LiveDashboard page. `authorize` gets the LiveView socket and returns true to allow it:

        live_dashboard "/dashboard",
          on_mount: [MyAppWeb.AdminAuth],
          additional_pages: [queues: {ImmQueue.Dashboard, authorize: {MyAppWeb.AdminAuth, :admin?}}]
    """
    use Phoenix.LiveDashboard.PageBuilder

    alias ImmQueue.{Config, Handler, History, Nodes, Stats}

    @impl true
    def init(opts) do
      case opts[:authorize] do
        {module, function} when is_atom(module) and is_atom(function) -> {:ok, %{authorize: {module, function}}}
        _ -> raise ArgumentError, "ImmQueue.Dashboard needs authorize: {Module, :function}"
      end
    end

    @impl true
    def menu_link(_session, _capabilities), do: {:ok, "Queues" <> down_label()}

    defp down_label do
      case Nodes.down_count() do
        0 -> ""
        n -> " (#{n} DOWN)"
      end
    catch
      :exit, _ -> ""
    end

    @impl true
    def mount(_params, %{authorize: {module, function}}, socket) do
      if apply(module, function, [socket]) == true,
        do: {:ok, assign(socket, authorized: true, period: nil)},
        else: raise(Phoenix.LiveDashboard.PageNotFound, "not authorized")
    end

    @impl true
    def handle_event("select_period", %{"period" => period}, socket),
      do: {:noreply, assign(socket, :period, Enum.find(History.periods(), &(to_string(&1) == period)))}

    @impl true
    def render(assigns) do
      %{periods: periods} = data = read(assigns.page.node, assigns[:period])
      assigns = assign(assigns, groups: groups(data), periods: periods, selected: data.period, nodes: data.nodes)
      assigns = assign(assigns, open: Enum.filter(data.nodes.incidents, &is_nil(&1.up_at)))

      ~H"""
      <div :for={i <- @open} id={"imm-queue-down-#{i.node}"} role="alert" style={alert(i.reason)}>
        <div style="font-size: 1.4rem; font-weight: 700"><%= headline(i) %></div>
        <div>Since <%= time(i.down_at) %> (<%= ago(i.down_at) %>). Last known work: <%= work(i.work) %>.</div>
        <div :if={Nodes.total(i.work).waiting > 0}>Waiting in-memory jobs on it are lost.</div>
        <div :for={id <- unserved(i, @nodes.nodes)} style="font-weight: 700">No server is running "<%= id %>".</div>
      </div>
      <div id="imm-queue-nodes" class="mb-4">
        <h5 class="card-title">nodes</h5>
        <table class="table table-hover">
          <thead>
            <tr><th :for={c <- ~w(node status role since runs waiting running)}><%= c %></th></tr>
          </thead>
          <tbody>
            <tr :for={i <- @open} style="background: #f8d7da; color: #58151c">
              <td><%= i.node %></td>
              <td><strong><%= status(i.reason) %></strong></td>
              <td>-</td>
              <td><%= time(i.down_at) %></td>
              <td><%= Enum.join(Map.keys(i.work), ", ") %></td>
              <td><%= Nodes.total(i.work).waiting %> (last known)</td>
              <td><%= Nodes.total(i.work).running %> (last known)</td>
            </tr>
            <tr :for={n <- @nodes.nodes}>
              <td><%= n.node %></td>
              <td><strong style="color: #198754">UP</strong></td>
              <td><%= if n.runner?, do: "runner", else: "server" %></td>
              <td><%= time(n.started_at) %></td>
              <td><%= Enum.join(n.ids, ", ") %></td>
              <td><%= n.work.waiting %></td>
              <td><%= n.work.running %></td>
            </tr>
          </tbody>
        </table>
      </div>
      <details :if={@nodes.incidents != []} id="imm-queue-incidents" class="mb-4" open>
        <summary><strong>incidents</strong></summary>
        <div :for={i <- @nodes.incidents}>
          <%= time(i.down_at) %> <strong><%= i.node %></strong> <%= status(i.reason) %>,
          <%= if i.up_at, do: "back #{time(i.up_at)}", else: "still down" %>. <%= work(i.work) %>
        </div>
      </details>
      <form id="imm-queue-period" phx-change="select_period" class="mb-3">
        <label>
          Period
          <select name="period" class="custom-select custom-select-sm" style="width: auto">
            <option :for={period <- @periods} value={period} selected={period == @selected}><%= History.label(period) %></option>
          </select>
        </label>
      </form>
      <div :for={{type, columns, rows} <- @groups} id={"imm-queue-#{type}"} class="mb-4">
        <h5 class="card-title"><%= type %></h5>
        <table class="table table-hover">
          <thead>
            <tr>
              <th :for={column <- columns}><%= column %></th>
            </tr>
          </thead>
          <tbody>
            <tr :for={row <- rows} id={"imm-queue-" <> row.id}>
              <td :for={value <- row.values}><%= value %></td>
              <td>
                <details :if={row.details != []}>
                  <summary>details</summary>
                  <div :for={line <- row.details}><%= line %></div>
                </details>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
      """
    end

    # The server being viewed can be the one that went down
    defp read(node, period) do
      :erpc.call(node, __MODULE__, :snapshot, [period])
    catch
      _, _ when node != node() -> snapshot(period)
    end

    defp alert(reason) do
      color = if reason == :stopped, do: "#b35900", else: "#c1121f"
      "background: #{color}; color: white; padding: 1rem 1.25rem; border-radius: 6px; margin-bottom: 1rem"
    end

    defp headline(%{reason: :stopped, node: node}), do: "NODE STOPPED: #{node}"
    defp headline(%{node: node}), do: "NODE DOWN: #{node}"
    defp status(:stopped), do: "STOPPED"
    defp status(:lost), do: "DOWN"
    defp unserved(%{work: work}, nodes), do: Map.keys(work) -- Enum.flat_map(nodes, & &1.ids)

    defp work(work) do
      lines = for {id, n} <- work, do: "#{id} #{n[:waiting] || 0} waiting, #{n[:running] || 0} running"
      if lines == [], do: "none", else: Enum.join(lines, "; ")
    end

    defp time(ms), do: ms |> DateTime.from_unix!(:millisecond) |> Calendar.strftime("%Y-%m-%d %H:%M:%S UTC")

    defp ago(ms) do
      case div(System.system_time(:millisecond) - ms, 1000) do
        s when s < 60 -> "#{s}s ago"
        s when s < 3_600 -> "#{div(s, 60)}m ago"
        s -> "#{div(s, 3_600)}h ago"
      end
    end

    @doc "One `{type, columns, rows}` per type in the config, silent channels included."
    def groups(%{channels: channels, period: period} = data) do
      counted = for column <- ~w(published processed failed lost recovered), do: "#{column} (last #{History.label(period)})"

      for type <- [:queue, :pub_sub, :logstream], of_type = Enum.filter(channels, &(&1.type == type)), of_type != [] do
        {type, ~w(id handler runs_on) ++ counted ++ ["p95_ms"] ++ columns(type) ++ [""], Enum.map(of_type, &row(&1, data))}
      end
    end

    @doc "Everything the page shows. A period longer than `max_period` falls back to 1 minute, or the longest kept."
    def snapshot(period) do
      periods = History.periods(Config.dashboard()[:max_period])
      period = if period in periods, do: period, else: Enum.find([:minute | periods], &(&1 in periods))
      channels = Enum.sort_by(Config.all(), & &1.id)
      rates = Stats.rates()

      %{
        channels: channels,
        periods: periods,
        nodes: Nodes.status(),
        period: period,
        totals: Stats.totals(period),
        backlog: Stats.backlog(),
        details: Map.new(channels, &{&1.id, Handler.details(&1, rates)})
      }
    end

    defp columns(:queue), do: ~w(waiting running retrying dead)
    defp columns(:pub_sub), do: ["delivered / failed per worker"]
    defp columns(:logstream), do: ["lag and position per worker"]

    defp row(%{id: id} = channel, data) do
      common = [
        id,
        channel.handler,
        channel.run_on || "broker",
        sum(data.totals, id, :published),
        sum(data.totals, id, :processed),
        sum(data.totals, id, :failed),
        sum(data.totals, id, :lost),
        sum(data.totals, id, :recovered),
        Stats.p95(data.totals, id) || "-"
      ]

      %{id: id, values: common ++ extra(channel, data), details: data.details[id]}
    end

    defp extra(%{type: :queue, id: id}, data) do
      backlog = if is_map(data.backlog[id]), do: data.backlog[id], else: %{}
      Enum.map([:waiting, :running, :retrying], &Map.get(backlog, &1, "not available")) ++ [sum(data.totals, id, :dead)]
    end

    defp extra(%{type: :pub_sub, id: id, workers: workers}, data) do
      count = fn worker, metric -> Map.get(data.totals, {id, worker.id, metric}, 0) end
      [Enum.map_join(workers, ", ", &"#{&1.id}: #{count.(&1, :processed)} / #{count.(&1, :failed)}")]
    end

    defp extra(%{type: :logstream, id: id, workers: workers}, data), do: [Enum.map_join(workers, ", ", &lag(&1, data.backlog[id]))]

    defp lag(worker, %{} = backlog) do
      lag = Enum.sum(for {{id, partition}, n} when is_integer(partition) <- backlog, id == worker.id, do: n)
      position = Enum.sum(for {{:position, id, _}, n} <- backlog, id == worker.id, do: n)
      "#{worker.id}: lag #{lag}, position #{position}"
    end

    defp lag(worker, _), do: "#{worker.id}: not available"

    defp sum(counts, id, metric), do: Enum.sum(for {{^id, _, ^metric}, n} <- counts, do: n)
  end
end
