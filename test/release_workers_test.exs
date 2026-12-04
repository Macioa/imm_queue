defmodule ImmQueue.ReleaseWorkersTest do
  # A release of some components holds only some of the configured workers
  use ExUnit.Case
  import ExUnit.CaptureLog
  import ImmQueue.Harness
  alias ImmQueue.Channel

  setup do
    on_exit(&stop/0)
  end

  defp channel(type, modules),
    do: %Channel{id: "emails", type: type, workers: Enum.map(modules, &%{id: inspect(&1), module: &1})}

  test "running_consumers keeps only the workers in this release" do
    assert [{"emails", [%{module: MyApp.SendEmail}]}] = Channel.running_consumers(channel(:queue, [MyApp.SendEmail, NotInThisRelease]))
    assert [{_, [%{module: MyApp.Welcome}]}] = Channel.running_consumers(channel(:pub_sub, [MyApp.Welcome, NotInThisRelease]))
    assert Channel.running_consumers(channel(:queue, [NotInThisRelease])) == []
  end

  test "a queue runs every message on the workers this release holds" do
    log = capture_log(fn -> fresh!([[id: "emails", type: :queue, workers: [MyApp.SendEmail, NotInThisRelease]]]) end)
    assert log =~ "NotInThisRelease is not in this release"

    for n <- 1..20, do: send_message("emails", %{n: n})
    runs = runs()
    assert runs |> starts() |> payloads() |> Enum.sort() == Enum.to_list(1..20)
    assert Enum.all?(starts(runs), &(elem(&1, 1) == MyApp.SendEmail))
  end

  test "a dropped message is logged" do
    fresh!([[id: "emails", type: :queue, workers: [MyApp.SendEmail]]])

    log =
      capture_log(fn ->
        send_message("emails", %{do: "fail"})
        runs()
      end)

    assert log =~ ~s(imm_queue "emails": message)
    assert log =~ "dropped, MyApp.SendEmail failed"
  end
end
