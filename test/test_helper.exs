Node.alive?() ||
  (
    System.cmd("epmd", ["-daemon"])
    {:ok, _} = Node.start(:"imm_test_#{System.pid()}@127.0.0.1")
  )

ExUnit.start(exclude: [:broker], capture_log: true)
