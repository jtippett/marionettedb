defmodule MarionetteDB.Filter do
  @moduledoc """
  The lexical statement filter.

  Data isolation does not depend on this module; grants provide that. The
  filter protects availability: it keeps tenants away from the few things the
  server lets any account do (changing its own session limits, `DATA DIRECTORY`,
  `XA`, user locks, server-wide `SHOW`), and it rejects anything it cannot
  tokenize with certainty. It also keeps tenant SQL away from the library's own
  tables (`marionettedb_retry_keys` and `marionettedb_migrations`), whatever
  the letter case.

  It is not a parser. It relies on two facts the adapter guarantees: every
  statement is sent as a single prepared statement, which the server refuses to
  prepare if it contains more than one statement; and connections use utf8mb4
  with the server's pinned SQL mode (backslash escapes on, ANSI_QUOTES off).
  """

  @max_bytes 65_536

  @denied_words ~w(DIRECTORY GET_LOCK RELEASE_LOCK RELEASE_ALL_LOCKS IS_FREE_LOCK IS_USED_LOCK
                   OUTFILE DUMPFILE LOAD_FILE SLEEP BENCHMARK RETURNING)

  # Functions that take server-wide locks, read server files or only burn time.
  # They are refused in call position however the name is written.
  @denied_functions ~w(GET_LOCK RELEASE_LOCK RELEASE_ALL_LOCKS IS_FREE_LOCK IS_USED_LOCK
                       LOAD_FILE SLEEP BENCHMARK MASTER_POS_WAIT MASTER_GTID_WAIT)

  # Table features that hide storage from the quotas or that an export cannot reproduce.
  @denied_ddl_words ~w(PARTITION PARTITIONS PARTITIONING SUBPARTITION SUBPARTITIONS
                       VERSIONING SYSTEM_TIME SEQUENCE)

  # information_schema tables that describe the whole server rather than the tenant.
  @server_tables ~w(GLOBAL_STATUS GLOBAL_VARIABLES SESSION_STATUS SESSION_VARIABLES SYSTEM_VARIABLES
                    PLUGINS ALL_PLUGINS PROCESSLIST)

  @show_ok ~w(TABLES COLUMNS FIELDS INDEX INDEXES KEYS WARNINGS ERRORS)

  defguardp is_ws(c) when c in [?\s, ?\t, ?\n, ?\r, 0x0B, 0x0C]
  defguardp is_word(c) when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?_ or c == ?$ or c >= 0x80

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
  rows), `:new_table`, `:alter` (`ALTER TABLE`, which can add storage but also
  rebuilds a table compactly), `:schema` (other DDL that adds storage) or
  `:none` (reads and statements that only remove). Used to restrict a database
  that is over its quota. Call it only on statements `classify/1` accepted.
  """
  @spec growth(binary()) :: :none | :data | :new_table | :alter | :schema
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
        ["ALTER" | _] -> :alter
        ["RENAME" | _] -> :none
        _ -> :none
      end
    else
      _ -> :none
    end
  end

  @doc """
  Splits a migration file into its statements at each `;` outside quotes and
  comments, leaving out pieces that hold only comments and white space. It
  reads text as `classify/1` does, and refuses nothing: each piece must still be
  classified, which is where unterminated text is caught.
  """
  @spec split(binary()) :: [binary()]
  def split(sql) when is_binary(sql), do: split(sql, 0, 0, false, [])

  # `from` is where the current statement starts, `at` the reading position.
  defp split(sql, from, at, text?, acc) do
    case sql do
      <<_::binary-size(^at), ?;, _::binary>> ->
        split(sql, at + 1, at + 1, false, piece(sql, from, at, text?, acc))

      <<_::binary-size(^at), q, rest::binary>> when q in [?', ?", ?`] ->
        split(sql, from, at + 1 + quoted_size(rest, q, q != ?`, 0), true, acc)

      # An executable comment is kept so that classify/1 refuses it.
      <<_::binary-size(^at), "/*", c, _::binary>> when c in [?!, ?M, ?m] ->
        split(sql, from, until(sql, at + 2, "*/"), true, acc)

      <<_::binary-size(^at), "/*", _::binary>> ->
        next = until(sql, at + 2, "*/")
        # An unterminated comment counts as text, so that it is refused and not dropped.
        split(sql, from, next, text? or not closed?(sql, at + 2, next), acc)

      <<_::binary-size(^at), "#", _::binary>> ->
        split(sql, from, until(sql, at + 1, "\n"), text?, acc)

      <<_::binary-size(^at), "--", c, _::binary>> when is_ws(c) ->
        split(sql, from, until(sql, at + 2, "\n"), text?, acc)

      <<_::binary-size(^at), "--">> ->
        split(sql, from, at + 2, text?, acc)

      <<_::binary-size(^at), c, _::binary>> ->
        split(sql, from, at + 1, text? or not is_ws(c), acc)

      _ ->
        sql |> piece(from, at, text?, acc) |> Enum.reverse()
    end
  end

  defp piece(_sql, _from, _at, false, acc), do: acc
  defp piece(sql, from, at, true, acc), do: [sql |> binary_part(from, at - from) |> String.trim() | acc]

  # The position just after the next `stop`, or the end of the text.
  defp until(sql, at, stop) do
    case :binary.match(sql, stop, scope: {at, byte_size(sql) - at}) do
      {found, size} -> found + size
      :nomatch -> byte_size(sql)
    end
  end

  defp closed?(sql, at, next), do: next - 2 >= at and binary_part(sql, next - 2, 2) == "*/"

  @doc """
  Replaces each `{{name}}` that stands in SQL proper with `names[name]`, quoted
  as an identifier. Text inside string literals, quoted identifiers and
  comments is left alone. Returns `{:error, name}` for a placeholder with no entry.
  """
  @spec substitute(binary(), %{String.t() => String.t()}) :: {:ok, binary()} | {:error, String.t()}
  def substitute(sql, names) when is_binary(sql) and is_map(names), do: scan(sql, names, [])

  defp scan(<<>>, _names, out), do: {:ok, out |> Enum.reverse() |> IO.iodata_to_binary()}

  defp scan(<<"{{", rest::binary>>, names, out) do
    case :binary.split(rest, "}}") do
      [key, tail] ->
        case names do
          %{^key => name} -> scan(tail, names, [["`", String.replace(name, "`", "``"), "`"] | out])
          _ -> {:error, key}
        end

      [_] ->
        scan(rest, names, ["{{" | out])
    end
  end

  defp scan(<<q, rest::binary>>, names, out) when q in [?', ?", ?`] do
    size = quoted_size(rest, q, q != ?`, 0)
    scan(binary_part(rest, size, byte_size(rest) - size), names, [binary_part(rest, 0, size), q | out])
  end

  defp scan(<<"/*", rest::binary>>, names, out), do: copy_until(rest, "*/", names, ["/*" | out])
  defp scan(<<"#", rest::binary>>, names, out), do: copy_until(rest, "\n", names, ["#" | out])

  defp scan(<<"--", c, rest::binary>>, names, out) when is_ws(c),
    do: copy_until(rest, "\n", names, [<<"--", c>> | out])

  defp scan(<<c, rest::binary>>, names, out), do: scan(rest, names, [c | out])

  defp copy_until(bin, stop, names, out) do
    case :binary.split(bin, stop) do
      [skipped, rest] -> scan(rest, names, [stop, skipped | out])
      [skipped] -> scan(<<>>, names, [skipped | out])
    end
  end

  # Bytes up to and including the closing quote, or everything if there is none.
  defp quoted_size(bin, q, escapes?, n) do
    case bin do
      <<_::binary-size(^n), ^q, ^q, _::binary>> -> quoted_size(bin, q, escapes?, n + 2)
      <<_::binary-size(^n), ^q, _::binary>> -> n + 1
      <<_::binary-size(^n), ?\\, _, _::binary>> when escapes? -> quoted_size(bin, q, escapes?, n + 2)
      <<_::binary-size(^n), _, _::binary>> -> quoted_size(bin, q, escapes?, n + 1)
      _ -> byte_size(bin)
    end
  end

  defp executable_comment?(sql) do
    :binary.match(sql, "/*!") != :nomatch or :binary.match(sql, "/*M!") != :nomatch or
      :binary.match(sql, "/*m!") != :nomatch
  end

  # ---- lexer -------------------------------------------------------------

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
  defp lex(<<"`", rest::binary>>, acc), do: ident(rest, [], acc)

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

  # A quoted identifier keeps its text: the server resolves function names
  # whether or not they are quoted, so the policy has to see them.
  defp ident(<<>>, _text, _acc), do: {:error, "unterminated quoted text"}
  defp ident(<<"``", rest::binary>>, text, acc), do: ident(rest, [?` | text], acc)

  defp ident(<<"`", rest::binary>>, text, acc),
    do: lex(rest, [{:ident, text |> Enum.reverse() |> IO.iodata_to_binary()} | acc])

  defp ident(<<c, rest::binary>>, text, acc), do: ident(rest, [c | text], acc)

  # ---- policy ------------------------------------------------------------

  defp check(tokens) do
    with {:ok, tokens} <- single_statement(tokens),
         :ok <- no_denied_words(tokens),
         :ok <- no_denied_calls(tokens),
         :ok <- no_server_metadata(tokens),
         :ok <- no_reserved_names(tokens),
         {:ok, kind} <- tokens |> Enum.drop_while(&(&1 == {:punct, ?(})) |> leading(),
         :ok <- no_denied_ddl(kind, tokens) do
      {:ok, kind}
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

  # A backticked name straight after TABLE, INTO or REFERENCES is a table, and
  # the parenthesis after it opens a column list, not a call.
  defp no_denied_calls([{:word, word}, {:ident, _}, {:punct, ?(} = paren | rest])
       when word in ~w(TABLE INTO REFERENCES),
       do: no_denied_calls([paren | rest])

  defp no_denied_calls([{kind, name}, {:punct, ?(} = paren | rest]) when kind in [:word, :ident] do
    case Enum.find(@denied_functions, &same_name?(name, &1)) do
      nil ->
        no_denied_calls([paren | rest])

      function ->
        {:error,
         "#{function} is not available, and a name the server would read as #{function} cannot be followed by '('"}
    end
  end

  defp no_denied_calls([_ | rest]), do: no_denied_calls(rest)
  defp no_denied_calls([]), do: :ok

  # The server matches function names without regard to case or accents, so
  # "ſleep" and "slèep" are SLEEP. Any letter that could fold to an ASCII one
  # is treated as matching.
  defp same_name?(name, function) when byte_size(name) < byte_size(function), do: false

  defp same_name?(name, function) do
    chars = String.to_charlist(name)

    length(chars) == byte_size(function) and
      chars
      |> Enum.zip(String.to_charlist(function))
      |> Enum.all?(fn
        {c, f} when c in ?a..?z -> c - 32 == f
        {c, f} when c < 0x80 -> c == f
        {c, _} -> c in 0x80..0x24F or c in 0x1E00..0x1EFF or c in 0x2100..0x214F or c in 0xFF00..0xFFEF
      end)
  end

  defp no_server_metadata([{:punct, ?@}, {:punct, ?@} | _]),
    do: {:error, "system variables (@@name) are not available"}

  # Names are compared the way the server compares them, so that
  # "information_ſchema.global_ſtatus" is caught too.
  defp no_server_metadata([{_, schema}, {:punct, ?.}, {_, table} = second | rest])
       when is_binary(schema) and is_binary(table) do
    blocked =
      if same_name?(schema, "INFORMATION_SCHEMA"), do: Enum.find(@server_tables, &same_name?(table, &1))

    if blocked,
      do: {:error, "information_schema.#{String.downcase(blocked, :ascii)} is not available"},
      else: no_server_metadata([second | rest])
  end

  defp no_server_metadata([_ | rest]), do: no_server_metadata(rest)
  defp no_server_metadata([]), do: :ok

  @reserved Enum.map(MarionetteDB.Migrations.reserved_tables(), &String.upcase/1)

  defp no_reserved_names(tokens) do
    reserved =
      Enum.find_value(tokens, fn
        {:word, w} when w in @reserved -> w
        {:ident, text} -> Enum.find(@reserved, &(&1 == String.upcase(text, :ascii)))
        _ -> nil
      end)

    if reserved,
      do: {:error, "#{String.downcase(reserved)} is reserved for MarionetteDB's own use"},
      else: :ok
  end

  defp no_denied_ddl(:ddl, tokens) do
    case Enum.find(tokens, &match?({:word, w} when w in @denied_ddl_words, &1)) do
      nil ->
        :ok

      {:word, w} ->
        {:error,
         "#{w} is not available: tables cannot be partitioned, system-versioned or sequences; " <>
           "if it is a column or table name, quote it with backticks"}
    end
  end

  defp no_denied_ddl(_, _), do: :ok

  defp leading([{:word, "SELECT"} | _]), do: {:ok, :read}

  # MariaDB accepts a WITH clause in front of UPDATE and DELETE as well as SELECT.
  defp leading([{:word, "WITH"} | rest]),
    do: if(with_verb(rest) in ~w(UPDATE DELETE INSERT REPLACE), do: {:ok, :write}, else: {:ok, :read})

  defp leading([{:word, w} | _]) when w in ~w(INSERT UPDATE DELETE REPLACE), do: {:ok, :write}
  defp leading([{:word, w} | _]) when w in ~w(DESCRIBE DESC EXPLAIN), do: {:ok, :read}
  defp leading([{:word, "TRUNCATE"} | _]), do: {:ok, :ddl}
  defp leading([{:word, "RENAME"}, {:word, "TABLE"} | _]), do: {:ok, :ddl}
  defp leading([{:word, "SHOW"}, {:word, "CREATE"}, {:word, "TABLE"} | _]), do: {:ok, :read}

  defp leading([{:word, "SHOW"}, {:word, "FULL"}, {:word, w} | _]) when w in ~w(TABLES COLUMNS FIELDS),
    do: {:ok, :read}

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
