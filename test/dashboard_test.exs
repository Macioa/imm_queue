defmodule ImmQueue.DashboardTest do
  use ExUnit.Case
  import ImmQueue.Harness
  alias ImmQueue.Dashboard

  defp html(assigns), do: assigns |> Dashboard.render() |> Phoenix.HTML.Safe.to_iodata() |> IO.iodata_to_binary()

  test "lists every channel, hides payloads" do
    on_exit(&stop/0)

    fresh!([
      [id: "emails", type: :queue, workers: [MyApp.SendEmail]],
      [id: "silent", type: :queue, workers: [MyApp.SendEmail]],
      [id: "order_placed", type: :pub_sub, workers: [MyApp.Welcome]]
    ])

    send_message("emails", %{n: "secret-payload"})
    send_message("order_placed")
    runs()
    Process.sleep(1500)
    html = html(%{page: %{node: node()}, __changed__: nil})
    for text <- ["published (last 1 minute)", "processed (last 1 minute)", "1 second", "1 hour"], do: assert(html =~ text)
    refute html =~ "6 hours"
    for text <- ["emails", "silent", "order_placed", "waiting", "retrying", "MyApp.Welcome: 1 / 0"], do: assert(html =~ text)
    refute html =~ "secret-payload"
  end

  test "requires authorization" do
    assert_raise ArgumentError, fn -> Dashboard.init([]) end
    {:ok, session} = Dashboard.init(authorize: {__MODULE__, :admin?})
    socket = fn admin -> %Phoenix.LiveView.Socket{assigns: %{__changed__: %{}, admin: admin}} end
    assert {:ok, _} = Dashboard.mount(%{}, session, socket.(true))
    assert_raise Phoenix.LiveDashboard.PageNotFound, fn -> Dashboard.mount(%{}, session, socket.(false)) end
  end

  def admin?(socket), do: socket.assigns.admin
end
