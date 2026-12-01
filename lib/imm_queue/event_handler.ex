defmodule ImmQueue.EventHandler do
  @moduledoc "Gets built-in and custom events. Set in `events: [handlers: [...]]`, for every entry or for one."

  @callback handle_event(event :: [atom], measurements :: map, metadata :: map) :: term
end
