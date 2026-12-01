defmodule ImmQueue.Telemetry do
  @moduledoc """
  Events. Durations are in native units, like Broadway's. Metadata always has `id`, `type`,
  `handler`, `worker` (nil outside a worker) and `node`. Payloads are never included.

  | Event | Measurements | Extra metadata |
  |---|---|---|
  | `[:imm_queue, :publish, :start]` | `system_time`, `monotonic_time` | |
  | `[:imm_queue, :publish, :stop]` | `duration`, `monotonic_time` | |
  | `[:imm_queue, :publish, :exception]` | `duration`, `monotonic_time` | `kind`, `reason` |
  | `[:imm_queue, :message, :start]` | `system_time`, `monotonic_time` | |
  | `[:imm_queue, :message, :stop]` | `duration`, `monotonic_time` | |
  | `[:imm_queue, :message, :exception]` | `duration`, `monotonic_time` | `kind`, `reason`, `final` |
  | `[:imm_queue, :message, :retry]` | `attempt`, `delay_ms` | |
  | `[:imm_queue, :message, :dead_letter]` | `count` | |
  | `[:imm_queue, :backlog]` | the handler's numbers | |
  | `[:imm_queue, :custom, name]` | the app's | the app's |

  One `:message, :start` is one attempt. `final` is true when no further attempt follows.
  """

  @events [
    [:imm_queue, :publish, :start],
    [:imm_queue, :publish, :stop],
    [:imm_queue, :publish, :exception],
    [:imm_queue, :message, :start],
    [:imm_queue, :message, :stop],
    [:imm_queue, :message, :exception],
    [:imm_queue, :message, :retry],
    [:imm_queue, :message, :dead_letter],
    [:imm_queue, :backlog]
  ]

  @doc "The built-in events."
  def events, do: @events

  @doc "A custom event's full name."
  def custom(name), do: [:imm_queue, :custom, name]

  def metadata(channel, worker \\ nil),
    do: %{
      id: channel.id,
      type: channel.type,
      handler: channel.handler,
      worker: worker && worker.id,
      node: node()
    }

  def span_publish(channel, fun) do
    metadata = metadata(channel)
    start = System.monotonic_time()
    emit([:publish, :start], started(), metadata)

    try do
      fun.()
    else
      {:error, reason} = error ->
        emit(
          [:publish, :exception],
          elapsed(start),
          Map.merge(metadata, %{kind: :error, reason: scrub(reason)})
        )

        error

      result ->
        emit([:publish, :stop], elapsed(start), metadata)
        result
    catch
      kind, reason ->
        emit(
          [:publish, :exception],
          elapsed(start),
          Map.merge(metadata, %{kind: kind, reason: scrub(reason)})
        )

        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  def message_start(metadata), do: emit([:message, :start], started(), metadata)
  def message_stop(metadata, duration), do: emit([:message, :stop], measured(duration), metadata)

  def message_exception(metadata, duration, kind, reason, final),
    do:
      emit(
        [:message, :exception],
        measured(duration),
        Map.merge(metadata, %{kind: kind, reason: scrub(reason), final: final})
      )

  def retry(metadata, attempt, ms),
    do: emit([:message, :retry], %{attempt: attempt, delay_ms: ms}, metadata)

  def dead_letter(metadata), do: emit([:message, :dead_letter], %{count: 1}, metadata)
  def backlog(channel, numbers), do: emit([:backlog], numbers, metadata(channel))

  # Exceptions can carry the payload (FunctionClauseError and friends), so only the kind of error is kept
  defp scrub(%module{}), do: module
  defp scrub(reason) when is_atom(reason), do: reason

  defp scrub(reason)
       when is_tuple(reason) and tuple_size(reason) > 0 and is_atom(elem(reason, 0)),
       do: elem(reason, 0)

  defp scrub(_reason), do: :error

  defp emit(event, measurements, metadata),
    do: :telemetry.execute([:imm_queue | event], measurements, metadata)

  defp started, do: %{system_time: System.system_time(), monotonic_time: System.monotonic_time()}
  defp elapsed(start), do: measured(System.monotonic_time() - start)
  defp measured(duration), do: %{duration: duration, monotonic_time: System.monotonic_time()}
end
