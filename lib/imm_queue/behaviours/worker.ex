defmodule ImmQueue.Worker do
  @moduledoc "Runs one message. `:ok` and `{:ok, _}` succeed. `{:error, _}`, a raise or an exit fails."
  @callback perform(ImmQueue.Message.t()) :: :ok | {:ok, term} | {:error, term}
end
