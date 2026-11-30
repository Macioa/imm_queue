if ImmQueue.Compiled.handler?(:oban) do
  defmodule ImmQueue.Handlers.Oban.Migration do
    @moduledoc false
    use Ecto.Migration

    def up, do: Oban.Migration.up()
    def down, do: Oban.Migration.down(version: 1)
  end
end
