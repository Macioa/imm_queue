defmodule ImmQueue.Runner do
  @moduledoc """
  Runs one attempt and applies the retry policy. Every handler goes through here, so behavior
  and telemetry are the same everywhere.
  """

  require Logger

  alias ImmQueue.{Channel, Clock, Handler, Limiter, Message, Retry, Telemetry}

  @type outcome :: :done | :failed | {:retry, non_neg_integer} | :redeliver

  @doc """
  Options: `attempt` (from 1), `limit` (cluster-wide limit on this consumer name, nil for none),
  `native_dead_letter` (the broker dead-letters on its own).

  Off the server (`process_on` `:lambda`, `:cloud_run` or `:container_app`) the platform owns both: there is no cluster-wide limit
  (the function's own concurrency setting is the limit) and the broker's redrive policy dead-letters.
  """
  def run(channel, workers, message, opts \\ []) do
    worker = Channel.pick_worker(workers, message)

    cond do
      is_nil(worker) ->
        :done

      Message.expired?(channel, message) ->
        :done

      true ->
        Limiter.run(limit(channel, opts), Channel.max_concurrency(channel), fn ->
          attempt(channel, worker, message, opts)
        end)
    end
  end

  @doc "Run until settled, waiting in place between attempts. Keeps order on brokers without ordered retries."
  def run_in_place(channel, workers, message, opts \\ []) do
    attempt = opts[:attempt] || 1

    case run(channel, workers, message, opts) do
      settled when settled in [:done, :failed] ->
        settled

      {:retry, ms} ->
        Process.sleep(ms)
        run_in_place(channel, workers, message, Keyword.put(opts, :attempt, attempt + 1))

      :redeliver ->
        run_in_place(channel, workers, message, opts)
    end
  end

  defp attempt(channel, worker, message, opts) do
    metadata = Telemetry.metadata(channel, worker)
    start = System.monotonic_time()
    Telemetry.message_start(metadata)
    result = execute(worker.module, message)
    conclude(result, {channel, worker, message}, metadata, System.monotonic_time() - start, opts)
  end

  defp conclude(:ok, _run, metadata, duration, _opts) do
    Telemetry.message_stop(metadata, duration)
    :done
  end

  defp conclude(:killed, {channel, worker, message}, metadata, duration, _opts) do
    final? = Channel.at_most_once?(channel)
    Telemetry.message_exception(metadata, duration, :exit, :killed, final?)
    if final?, do: dropped(channel, worker, message, :killed)
    if final?, do: :failed, else: :redeliver
  end

  defp conclude({kind, reason}, {channel, worker, message}, metadata, duration, opts) do
    attempt = opts[:attempt] || 1
    next = Retry.next(channel, attempt)
    native? = (opts[:native_dead_letter] || Channel.function?(channel)) && next == :dead_letter
    Telemetry.message_exception(metadata, duration, kind, reason, not match?({:retry, _}, next))
    if next == :drop, do: dropped(channel, worker, message, {kind, reason})
    settle(next, native?, channel, message, metadata, attempt)
  end

  defp limit(channel, opts), do: if(Channel.function?(channel), do: nil, else: opts[:limit])

  # A message that fails with no retry or dead letter left is gone: say so
  defp dropped(channel, worker, message, reason),
    do:
      Logger.warning(
        "imm_queue #{inspect(channel.id)}: message #{message.message_id} dropped, #{inspect(worker.module)} failed: #{inspect(reason, limit: 10, printable_limit: 200)}"
      )

  # Google counts the last attempt itself and forwards the message
  defp settle(:dead_letter, true, _channel, _message, metadata, _attempt) do
    Telemetry.dead_letter(metadata)
    {:retry, 0}
  end

  defp settle(:dead_letter, _, channel, message, metadata, attempt) do
    target = ImmQueue.Config.fetch!(channel.resilience.dead_letter_id)
    copy = %{message | channel: target.id, published_at: Clock.now(), delay_until: nil}
    # An unordered source has no key. Ordered targets still need one.
    copy = %{copy | partition_key: copy.partition_key || copy.message_id}

    case Handler.publish(target, copy) do
      :ok ->
        Telemetry.dead_letter(metadata)
        :failed

      {:error, reason} ->
        raise "could not dead-letter #{message.message_id} from #{channel.id} (attempt #{attempt}): #{inspect(reason)}"
    end
  end

  defp settle({:retry, ms}, _, _channel, _message, metadata, attempt) do
    Telemetry.retry(metadata, attempt, ms)
    {:retry, ms}
  end

  defp settle(:drop, _, _channel, _message, _metadata, _attempt), do: :failed

  # A separate process, so a killed worker doesn't take the pipeline down
  defp execute(module, message) do
    callers = [self() | Process.get(:"$callers", [])]

    {pid, ref} =
      spawn_monitor(fn ->
        Process.put(:"$callers", callers)
        exit({:imm_queue, perform(module, message)})
      end)

    receive do
      {:DOWN, ^ref, :process, ^pid, {:imm_queue, result}} -> result
      {:DOWN, ^ref, :process, ^pid, :killed} -> :killed
      {:DOWN, ^ref, :process, ^pid, reason} -> {:exit, reason}
    end
  end

  defp perform(module, message) do
    case module.perform(message) do
      :ok -> :ok
      {:ok, _} -> :ok
      {:error, reason} -> {:error, reason}
      other -> {:error, {:bad_return, other}}
    end
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {kind, reason}
  end
end
