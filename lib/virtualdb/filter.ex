defmodule VirtualDB.Filter do
  @moduledoc """
  The lexical statement filter.

  Data isolation does not depend on this module; grants provide that. The
  filter protects availability: it keeps tenants away from the few things the
  server lets any account do (changing its own session limits, `DATA DIRECTORY`,
  `XA`, user locks, server-wide `SHOW`), and it rejects anything it cannot
  tokenize with certainty.

  It is not a parser. It relies on two facts the adapter guarantees: every
  statement is sent as a single prepared statement, which the server refuses to
  prepare if it contains more than one statement; and connections use utf8mb4
  with the server's pinned SQL mode (backslash escapes on, ANSI_QUOTES off).
  """

  @max_bytes 65_536

  @denied_words ~w(DIRECTORY GET_LOCK RELEASE_LOCK RELEASE_ALL_LOCKS IS_FREE_LOCK IS_USED_LOCK
                   OUTFILE DUMPFILE LOAD_FILE SLEEP BENCHMARK RETURNING)

  @show_ok ~w(TABLES FULL COLUMNS FIELDS INDEX INDEXES KEYS WARNINGS ERRORS)

  @type verdict :: {:ok, atom()} | {:error, String.t()}

  @spec classify(binary()) :: verdict()
  def classify(sql) when is_binary(sql) do
    cond do
      byte_size(sql) > @max_bytes ->
        {:error, "statement is larger than #{@max_bytes} bytes"}

      not String.valid?(sql) ->
        {:error, "statement is not valid UTF-8"}

      :binary.match(sql, <<0>>) != :nomatch ->
        {:error, "statement contains a NUL byte"}

      executable_comment?(sql) ->
        {:error, "executable comments (/*! ... */) are not allowed; pass such text as a bound parameter"}

      true ->
        with {:ok, tokens} <- lex(sql, []), do: check(tokens)
    end
  end

  @doc """
  How an accepted statement can grow the database: `:data` (adds or rewrites
  rows), `:new_table`, `:schema` (other DDL that can add storage) or `:none`
  (reads and statements that only remove). Used to restrict a database that is
  over its quota. Call it only on statements `classify/1` accepted.
  """
  @spec growth(binary()) :: :none | :data | :new_table | :schema
  def growth(sql) when is_binary(sql) do
    with {:ok, tokens} <- lex(sql, []) do
      words = for {:word, w} <- Enum.drop_while(tokens, &(&1 == {:punct, ?(})), do: w

      words =
        case words do
          ["WITH" | _] -> [tokens |> Enum.drop_while(&(&1 != {:word, "WITH"})) |> tl() |> with_verb()]
          other -> other
        end

      case words do
        [w | _] when w in ~w(INSERT REPLACE UPDATE) -> :data
        [w | _] when w in ~w(DELETE TRUNCATE DROP) -> :none
        ["CREATE" | rest] -> if "TABLE" in Enum.take(rest, 3), do: :new_table, else: :schema
        [w | _] when w in ~w(ALTER RENAME) -> :schema
        _ -> :none
      end
    else
      _ -> :none
    end
  end

  defp executable_comment?(sql) do
    :binary.match(sql, "/*!") != :nomatch or :binary.match(sql, "/*M!") != :nomatch or
      :binary.match(sql, "/*m!") != :nomatch
  end

  # ---- lexer -------------------------------------------------------------

  defguardp is_ws(c) when c in [?\s, ?\t, ?\n, ?\r, 0x0B, 0x0C]
  defguardp is_word(c) when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_ or c == ?$ or c >= 0x80

  defp lex(<<>>, acc), do: {:ok, Enum.reverse(acc)}
  defp lex(<<c, rest::binary>>, acc) when is_ws(c), do: lex(rest, acc)
  defp lex(<<c, _::binary>>, _acc) when c < 0x20, do: {:error, "statement contains a control character"}

  defp lex(<<"/*", rest::binary>>, acc) do
    case :binary.split(rest, "*/") do
      [_, after_comment] -> lex(after_comment, acc)
      [_] -> {:error, "unterminated comment"}
    end
  end

  defp lex(<<"--", rest::binary>>, acc) do
    case rest do
      <<>> -> {:ok, Enum.reverse(acc)}
      <<c, _::binary>> when is_ws(c) -> lex(skip_line(rest), acc)
      _ -> {:error, "'--' must be followed by a space (ambiguous comment)"}
    end
  end

  defp lex(<<"#", rest::binary>>, acc), do: lex(skip_line(rest), acc)
  defp lex(<<"'", rest::binary>>, acc), do: quoted(rest, ?', true, :string, acc)
  defp lex(<<"\"", rest::binary>>, acc), do: quoted(rest, ?", true, :string, acc)
  defp lex(<<"`", rest::binary>>, acc), do: quoted(rest, ?`, false, :ident, acc)

  defp lex(<<c, _::binary>> = bin, acc) when is_word(c) do
    {word, rest} = take_word(bin, 0)
    lex(rest, [{:word, String.upcase(word, :ascii)} | acc])
  end

  defp lex(<<c, rest::binary>>, acc), do: lex(rest, [{:punct, c} | acc])

  defp skip_line(bin) do
    case :binary.split(bin, "\n") do
      [_, rest] -> rest
      [_] -> <<>>
    end
  end

  defp take_word(bin, n) do
    case bin do
      <<_::binary-size(^n), c, _::binary>> when is_word(c) -> take_word(bin, n + 1)
      _ -> {binary_part(bin, 0, n), binary_part(bin, n, byte_size(bin) - n)}
    end
  end

  defp quoted(<<>>, _q, _esc, _kind, _acc), do: {:error, "unterminated quoted text"}
  defp quoted(<<q, q, rest::binary>>, q, esc, kind, acc), do: quoted(rest, q, esc, kind, acc)
  defp quoted(<<q, rest::binary>>, q, _esc, kind, acc), do: lex(rest, [kind | acc])
  defp quoted(<<?\\, _c, rest::binary>>, q, true, kind, acc), do: quoted(rest, q, true, kind, acc)
  defp quoted(<<?\\>>, _q, true, _kind, _acc), do: {:error, "unterminated quoted text"}
  defp quoted(<<_c, rest::binary>>, q, esc, kind, acc), do: quoted(rest, q, esc, kind, acc)

  # ---- policy ------------------------------------------------------------

  defp check(tokens) do
    with {:ok, tokens} <- single_statement(tokens),
         :ok <- no_denied_words(tokens) do
      tokens |> Enum.drop_while(&(&1 == {:punct, ?(})) |> leading()
    end
  end

  defp single_statement(tokens) do
    body = tokens |> Enum.reverse() |> Enum.drop_while(&(&1 == {:punct, ?;})) |> Enum.reverse()

    cond do
      body == [] -> {:error, "empty statement"}
      {:punct, ?;} in body -> {:error, "only one statement per call"}
      true -> {:ok, body}
    end
  end

  defp no_denied_words(tokens) do
    case Enum.find(tokens, &match?({:word, w} when w in @denied_words, &1)) do
      nil ->
        :ok

      {:word, w} ->
        {:error, "#{w} is not available; if it is a column or table name, quote it with backticks"}
    end
  end

  defp leading([{:word, "SELECT"} | _]), do: {:ok, :read}

  # MariaDB accepts a WITH clause in front of UPDATE and DELETE as well as SELECT.
  defp leading([{:word, "WITH"} | rest]),
    do: if(with_verb(rest) in ~w(UPDATE DELETE INSERT REPLACE), do: {:ok, :write}, else: {:ok, :read})

  defp leading([{:word, w} | _]) when w in ~w(INSERT UPDATE DELETE REPLACE), do: {:ok, :write}
  defp leading([{:word, w} | _]) when w in ~w(DESCRIBE DESC EXPLAIN), do: {:ok, :read}
  defp leading([{:word, "TRUNCATE"} | _]), do: {:ok, :ddl}
  defp leading([{:word, "RENAME"}, {:word, "TABLE"} | _]), do: {:ok, :ddl}
  defp leading([{:word, "SHOW"}, {:word, "CREATE"}, {:word, "TABLE"} | _]), do: {:ok, :read}
  defp leading([{:word, "SHOW"}, {:word, w} | _]) when w in @show_ok, do: {:ok, :read}
  defp leading([{:word, "DROP"}, {:word, w} | _]) when w in ~w(TABLE INDEX), do: {:ok, :ddl}
  defp leading([{:word, "ALTER"} | rest]), do: ddl_object(skip(rest, ~w(ONLINE IGNORE)), ~w(TABLE))

  defp leading([{:word, "CREATE"} | rest]),
    do: ddl_object(skip(rest, ~w(OR REPLACE UNIQUE FULLTEXT SPATIAL)), ~w(TABLE INDEX))

  defp leading([{:word, w} | _]), do: {:error, "#{w} statements are not supported"}
  defp leading(_), do: {:error, "statement does not start with a keyword"}

  # The statement a WITH clause belongs to: the first verb outside all parentheses.
  defp with_verb(tokens) do
    tokens
    |> Enum.reduce_while(0, fn
      {:punct, ?(}, depth -> {:cont, depth + 1}
      {:punct, ?)}, depth -> {:cont, depth - 1}
      {:word, w}, depth when depth <= 0 and w in ~w(SELECT UPDATE DELETE INSERT REPLACE) -> {:halt, w}
      _, depth -> {:cont, depth}
    end)
    |> case do
      verb when is_binary(verb) -> verb
      _ -> "SELECT"
    end
  end

  defp skip(tokens, words) do
    Enum.drop_while(tokens, fn
      {:word, w} -> w in words
      _ -> false
    end)
  end

  defp ddl_object([{:word, w} | _], allowed) do
    if w in allowed,
      do: {:ok, :ddl},
      else: {:error, "only #{Enum.join(allowed, " and ")} objects can be created or changed"}
  end

  defp ddl_object(_, _), do: {:error, "unsupported statement"}
end
