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
      open = Enum.filter(data.nodes.incidents, &is_nil(&1.up_at))
      unserved = Enum.flat_map(open, &unserved(&1, data.nodes.nodes))
      assigns = assign(assigns, open: open, unserved: unserved, stats: stats(data, open))

      ~H"""
      <style>
        .iq { font-size: .8125rem; font-variant-numeric: tabular-nums; }
        .iq-bar { display: flex; flex-wrap: wrap; gap: .5rem; align-items: stretch; margin-bottom: .75rem; }
        .iq th:first-child, .iq td:first-child { padding-left: .75rem; }
        .iq th:last-child, .iq td:last-child { padding-right: .75rem; }
        .iq-stat { flex: 1 1 4rem; background: #fff; border: 1px solid #e3e6ea; border-radius: 6px; padding: .3rem .6rem; }
        .iq-stat b { display: block; font-size: 1.25rem; line-height: 1.3; }
        .iq-stat span, .iq th, .iq-sub { color: #5f6b7a; font-size: .75rem; font-weight: 500; }
        .iq-bar form { margin-left: auto; align-self: flex-end; }
        .iq-bar select { border: 1px solid #ced4da; border-radius: 6px; padding: .25rem .5rem; background: #fff; }
        .iq-alert { color: #fff; border-radius: 6px; padding: .6rem 1rem; margin-bottom: .75rem; }
        .iq-alert b { font-size: 1.2rem; display: block; }
        .iq-card { background: #fff; border: 1px solid #e3e6ea; border-radius: 6px; margin-bottom: .75rem; overflow-x: auto; }
        .iq-card h6 { margin: 0; padding: .35rem .75rem; border-bottom: 1px solid #e3e6ea; font-weight: 600; }
        .iq table { width: 100%; border-collapse: collapse; margin: 0; }
        .iq th, .iq td { padding: .22rem .45rem; text-align: left; vertical-align: top; white-space: nowrap; }
        .iq tr + tr td { border-top: 1px solid #f0f2f4; }
        .iq .num { text-align: right; width: 1%; }
        .iq .zero { color: #a3abb5; }
        .iq .bad { color: #c1121f; font-weight: 700; }
        .iq .good { color: #146c43; font-weight: 700; }
        .iq .busy { color: #0b5ed7; font-weight: 700; }
        .iq-pill { border-radius: 10px; padding: .05rem .4rem; font-size: .6875rem; background: #eceff3; color: #3d4653; margin-right: .2rem; }
        .iq-up { background: #d1e7dd; color: #0f5132; }
        .iq-down { background: #c1121f; color: #fff; }
        .iq-stopped { background: #b35900; color: #fff; }
        .iq-line { padding: .22rem .75rem; }
        .iq details { display: inline-block; vertical-align: top; }
        .iq details summary { cursor: pointer; color: #0b5ed7; }
      </style>
      <div class="iq">
        <div :for={i <- @open} id={"imm-queue-down-#{i.node}"} role="alert" class={"iq-alert " <> color(i.reason)}>
          <b><%= headline(i) %></b>
          Since <%= time(i.down_at) %> (<%= ago(i.down_at) %>). Queues held by it: <%= work(i.work) %>.
          <div :if={Nodes.total(i.work).waiting > 0}>Its waiting in-memory jobs are lost.</div>
          <div :for={id <- unserved(i, @nodes.nodes)}><strong>No server is running "<%= id %>".</strong></div>
        </div>

        <div class="iq-bar">
          <div :for={{label, value, class} <- @stats} class="iq-stat"><b class={class}><%= value %></b><span><%= label %></span></div>
          <form id="imm-queue-period" phx-change="select_period">
            <label style="margin: 0">
              <span class="iq-sub">Last</span>
              <select name="period">
                <option :for={period <- @periods} value={period} selected={period == @selected}><%= History.label(period) %></option>
              </select>
            </label>
          </form>
        </div>

        <div :for={{type, columns, rows} <- @groups} id={"imm-queue-#{type}"} class="iq-card">
          <h6><%= title(type) %></h6>
          <table>
            <thead>
              <tr><th :for={column <- columns} class={if column not in ["id", "workers"], do: "num"}><%= column %></th></tr>
            </thead>
            <tbody>
              <tr :for={row <- rows} id={"imm-queue-" <> row.id}>
                <td>
                  <strong><%= row.id %></strong>
                  <span class="iq-pill"><%= row.handler %></span><span class="iq-pill"><%= row.runs_on %></span>
                  <span :if={row.id in @unserved} class="iq-pill iq-down">no server</span>
                  <span :if={row.no_majority?} class="iq-pill iq-down">no majority</span>
                  <details :if={row.details != []}>
                    <summary class="iq-sub">details</summary>
                    <div :for={line <- row.details} class="iq-sub"><%= line %></div>
                  </details>
                </td>
                <td :for={{column, value} <- row.values} class={if column != "workers", do: "num " <> tone(column, value)}>
                  <div :for={line <- List.wrap(value)}><%= line %></div>
                </td>
              </tr>
            </tbody>
          </table>
        </div>

        <div id="imm-queue-nodes" class="iq-card">
          <h6>Nodes</h6>
          <table>
            <thead>
              <tr>
                <th>node</th><th>status</th><th>since</th><th>runs</th><th class="num">held waiting</th><th class="num">held running</th>
              </tr>
            </thead>
            <tbody>
              <tr :for={i <- @open} style="background: #fdecee">
                <td><strong><%= i.node %></strong></td>
                <td><span class={"iq-pill " <> color(i.reason)}><%= status(i.reason) %></span></td>
                <td><%= time(i.down_at) %></td>
                <td><%= Enum.join(Map.keys(i.work), ", ") %></td>
                <td class="num bad"><%= Nodes.total(i.work).waiting %></td>
                <td class="num bad"><%= Nodes.total(i.work).running %></td>
              </tr>
              <tr :for={n <- @nodes.nodes}>
                <td><strong><%= n.node %></strong> <span :if={n.runner?} class="iq-pill">runner</span></td>
                <td><span class="iq-pill iq-up">up</span></td>
                <td><%= time(n.started_at) %></td>
                <td><%= Enum.join(n.ids, ", ") %></td>
                <td class={"num " <> tone("waiting", n.work.waiting)}><%= n.work.waiting %></td>
                <td class={"num " <> tone("running", n.work.running)}><%= n.work.running %></td>
              </tr>
            </tbody>
          </table>
        </div>

        <div :if={@nodes.incidents != []} id="imm-queue-incidents" class="iq-card">
          <h6>Incidents</h6>
          <div :for={i <- @nodes.incidents} class="iq-line">
            <span class={"iq-pill " <> if(i.up_at, do: "iq-up", else: color(i.reason))}><%= if i.up_at, do: "resolved", else: "open" %></span>
            <strong><%= i.node %></strong> <%= status(i.reason) %> <%= time(i.down_at) %>,
            <%= if i.up_at, do: "back #{time(i.up_at)}", else: "still down" %>.
            <span class="iq-sub">Held: <%= work(i.work) %></span>
          </div>
        </div>
      </div>
      """
    end

    # The server being viewed can be the one that went down
    defp read(node, period) do
      :erpc.call(node, __MODULE__, :snapshot, [period])
    catch
      _, _ when node != node() -> snapshot(period)
    end

    # The whole system at a glance
    defp stats(data, open) do
      count = fn metric -> Enum.sum(for {{_, _, ^metric}, n} <- data.totals, do: n) end
      backlog = fn key -> Enum.sum(for {_, %{} = numbers} <- data.backlog, do: Map.get(numbers, key, 0)) end
      down = length(open)

      [{"nodes up", length(data.nodes.nodes), "good"}, {"nodes down", down, tone("failed", down)}] ++
        for {label, n} <- [
              {"waiting", backlog.(:waiting)},
              {"running", backlog.(:running)},
              {"published", count.(:published)},
              {"processed", count.(:processed)},
              {"failed", count.(:failed)},
              {"lost", count.(:lost)},
              {"recovered", count.(:recovered)}
            ],
            do: {label, n, tone(label, n)}
    end

    defp tone(_column, value) when value in [0, "-", "n/a"], do: "zero"
    defp tone(column, _value) when column in ~w(failed dead lost), do: "bad"
    defp tone("recovered", _value), do: "good"
    defp tone(column, _value) when column in ~w(waiting running retrying), do: "busy"
    defp tone(_column, _value), do: ""

    defp label(:ra), do: "replicated"
    defp label(handler), do: handler

    defp title(:queue), do: "Queues"
    defp title(:pub_sub), do: "Pub-subs"
    defp title(:logstream), do: "Logstreams"
    defp color(:stopped), do: "iq-stopped"
    defp color(:lost), do: "iq-down"
    defp headline(%{reason: :stopped, node: node}), do: "NODE STOPPED: #{node}"
    defp headline(%{node: node}), do: "NODE DOWN: #{node}"
    defp status(:stopped), do: "stopped"
    defp status(:lost), do: "down"
    defp unserved(%{work: work}, nodes), do: Map.keys(work) -- Enum.flat_map(nodes, & &1.ids)

    defp work(work) do
      lines = for {id, n} <- work, Enum.any?(Map.values(n), &(&1 > 0)), do: "#{id} #{n[:waiting] || 0} waiting, #{n[:running] || 0} running"
      if lines == [], do: "no jobs", else: Enum.join(lines, "; ")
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
    def groups(%{channels: channels} = data) do
      for type <- [:queue, :pub_sub, :logstream], of_type = Enum.filter(channels, &(&1.type == type)), of_type != [] do
        rows = Enum.map(of_type, &row(&1, data))
        {type, ["id" | Enum.map(hd(rows).values, &elem(&1, 0))], rows}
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

    defp row(%{id: id} = channel, data) do
      counted = for metric <- [:published, :processed, :failed, :lost, :recovered], do: {to_string(metric), sum(data.totals, id, metric)}
      values = extra(channel, data) ++ counted ++ [{"p95 ms", Stats.p95(data.totals, id) || "-"}]

      %{
        id: id,
        handler: label(channel.handler),
        runs_on: channel.run_on || "broker",
        values: values,
        details: data.details[id],
        no_majority?: channel.handler == :ra and data.backlog[id] == :not_available
      }
    end

    defp extra(%{type: :queue, id: id}, data) do
      backlog = if is_map(data.backlog[id]), do: data.backlog[id], else: %{}
      numbers = for key <- [:waiting, :running, :retrying], do: {to_string(key), Map.get(backlog, key, "n/a")}
      numbers ++ [{"dead", sum(data.totals, id, :dead)}]
    end

    defp extra(%{type: :pub_sub, id: id, workers: workers}, data) do
      count = fn worker, metric -> Map.get(data.totals, {id, worker.id, metric}, 0) end

      [
        {"workers", Enum.map(workers, & &1.id)},
        {"delivered / failed", Enum.map(workers, &"#{count.(&1, :processed)} / #{count.(&1, :failed)}")}
      ]
    end

    defp extra(%{type: :logstream, id: id, workers: workers}, data) do
      [
        {"workers", Enum.map(workers, & &1.id)},
        {"lag", Enum.map(workers, &lag(&1.id, data.backlog[id]))},
        {"position", Enum.map(workers, &position(&1.id, data.backlog[id]))}
      ]
    end

    defp lag(worker, %{} = backlog), do: Enum.sum(for {{^worker, partition}, n} when is_integer(partition) <- backlog, do: n)
    defp lag(_worker, _), do: "n/a"
    defp position(worker, %{} = backlog), do: Enum.sum(for {{:position, ^worker, _}, n} <- backlog, do: n)
    defp position(_worker, _), do: "n/a"

    defp sum(counts, id, metric), do: Enum.sum(for {{^id, _, ^metric}, n} <- counts, do: n)
  end
end
