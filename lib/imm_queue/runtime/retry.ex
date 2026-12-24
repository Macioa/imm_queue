defmodule ImmQueue.Retry do
  @moduledoc "What happens after a failed attempt. Attempts count from 1."

  def next(%{delivery: %{guarantee: :at_most_once}}, _attempt), do: :drop

  def next(%{resilience: %{max_retries: max} = resilience}, attempt) do
    cond do
      max == :infinite or attempt <= max -> {:retry, delay_ms(resilience, attempt)}
      resilience.dead_letter_id -> :dead_letter
      true -> :drop
    end
  end

  def delay_ms(%{backoff: nil}, _attempt), do: 0
  def delay_ms(%{backoff: :fixed, backoff_ms: ms}, _attempt), do: ms

  def delay_ms(%{backoff: :exponential, backoff_ms: ms, backoff_max_ms: max}, attempt),
    do: min(ms * Integer.pow(2, min(attempt - 1, 32)), max)

  def delay_ms(%{backoff: :jitter, backoff_ms: ms} = resilience, attempt) do
    cap = delay_ms(%{resilience | backoff: :exponential}, attempt)
    ms + :rand.uniform(cap - ms + 1) - 1
  end
end
