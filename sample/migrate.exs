# Runs the plan's queue migrations on this project, changing config/queues.exs only.
# Usage: elixir migrate.exs, with the brokers in test/support/brokers.ex running
Code.require_file("../test/support/plan.ex", __DIR__)
File.cd!(__DIR__)
original = File.read!("config/queues.exs")
watched = ~w(oban broadway broadway_sqs broadway_rabbitmq broadway_cloud_pub_sub broadway_kafka brod amqp goth phoenix_live_dashboard)
run = fn args -> System.cmd("mix", args, stderr_to_stdout: true, env: [{"IMM_QUEUE_HANDLERS", nil}]) end
run = if match?({:win32, _}, :os.type()), do: fn args -> System.cmd("cmd", ["/c", "mix" | args], stderr_to_stdout: true, env: [{"IMM_QUEUE_HANDLERS", nil}]) end, else: run

for step <- ~w(q1 q4 q5 q6 q7 q8 q1)a do
  File.write!("config/queues.exs", "import Config\n\nconfig :imm_queue, queues_and_streams: #{inspect(ImmQueue.Plan.get(step), limit: :infinity)}\n")
  {out, code} = run.(["deps.get"])
  if code != 0, do: IO.puts(out)
  {out, code} = run.(["compile"])
  if code != 0, do: IO.puts(out)
  {:ok, [{:application, _, spec}]} = :file.consult("_build/dev/lib/imm_queue/ebin/imm_queue.app")
  modules = for m <- spec[:modules], name = inspect(m), name =~ ~r/Handlers|Dashboard|Pipeline/, do: String.replace(name, "ImmQueue.", "")
  IO.puts("#{step}: deps #{inspect(for a <- spec[:applications], to_string(a) in watched, do: a)}")
  IO.puts("    modules #{Enum.join(modules, " ")}")

  if step != :q8 do
    {out, _} = run.(["run", "-e", "MyApp.Publisher.run()"])
    sent = Regex.scan(~r/SENT \S+ (\d)/, out, capture: :all_but_first) |> List.flatten()
    IO.puts("    ran #{inspect(sent)}, slow logged: #{out =~ "Slow message on emails"}")
    if length(sent) != 4, do: IO.puts(out)
    for line <- Regex.scan(~r/config change[^\n]*/, out), do: IO.puts("    #{line}")
  end

  {diff, _} = System.cmd("git", ["diff", "--name-only", "--relative", "--", "."])
  IO.puts("    git diff: #{inspect(String.split(diff))}")
end

File.write!("config/queues.exs", original)
