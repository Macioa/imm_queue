defmodule ImmQueue.Filter do
  @moduledoc "Google Pub/Sub filter syntax, for handlers without native filtering."

  @tokens ~r/\s*("(?:\\.|[^"\\])*"|!=|[=:(),]|-(?=\s*(?:attributes|hasPrefix|\())|[\w.\/-]+)/

  def parse(nil), do: {:ok, nil}

  def parse(text) do
    with {:ok, tokens} <- tokenize(text, []),
         {ast, []} <- either(tokens) do
      {:ok, ast}
    else
      _ -> {:error, "invalid filter_pattern: #{inspect(text)}"}
    end
  catch
    :syntax -> {:error, "invalid filter_pattern: #{inspect(text)}"}
  end

  def allows?(nil, _headers), do: true
  def allows?({:or, a, b}, headers), do: allows?(a, headers) or allows?(b, headers)
  def allows?({:and, a, b}, headers), do: allows?(a, headers) and allows?(b, headers)
  def allows?({:not, a}, headers), do: not allows?(a, headers)
  def allows?({:has, key}, headers), do: Map.has_key?(headers, key)
  def allows?({:eq, key, value}, headers), do: headers[key] == value
  def allows?({:prefix, key, value}, headers), do: String.starts_with?(headers[key] || "", value)

  defp tokenize(text, acc) do
    case {String.trim(text), Regex.run(@tokens, text, return: :index)} do
      {"", _} ->
        {:ok, Enum.reverse(acc)}

      {_, [{0, size}, {start, length}]} ->
        tokenize(binary_part(text, size, byte_size(text) - size), [
          binary_part(text, start, length) | acc
        ])

      _ ->
        :error
    end
  end

  defp either(tokens), do: tokens |> both() |> join("OR", :or, &both/1)
  defp both(tokens), do: tokens |> term() |> join("AND", :and, &term/1)

  defp join({left, [word | rest]}, word, op, next) do
    {right, rest} = next.(rest)
    join({{op, left, right}, rest}, word, op, next)
  end

  defp join(done, _word, _op, _next), do: done

  defp term([negate | rest]) when negate in ["NOT", "-"] do
    {ast, rest} = term(rest)
    {{:not, ast}, rest}
  end

  defp term(["(" | rest]) do
    case either(rest) do
      {ast, [")" | rest]} -> {ast, rest}
      _ -> throw(:syntax)
    end
  end

  defp term(["hasPrefix", "(", "attributes." <> key, ",", value, ")" | rest]),
    do: {{:prefix, key, unquoted(value)}, rest}

  defp term(["attributes", ":", key | rest]), do: {{:has, unquoted(key)}, rest}
  defp term(["attributes." <> key, "=", value | rest]), do: {{:eq, key, unquoted(value)}, rest}

  defp term(["attributes." <> key, "!=", value | rest]),
    do: {{:not, {:eq, key, unquoted(value)}}, rest}

  defp term(_), do: throw(:syntax)

  defp unquoted(<<?", rest::binary>>),
    do: rest |> binary_part(0, byte_size(rest) - 1) |> String.replace(~r/\\(.)/, "\\1")

  defp unquoted(word), do: word
end
