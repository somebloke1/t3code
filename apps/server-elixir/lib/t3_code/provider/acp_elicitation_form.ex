defmodule T3Code.Provider.AcpElicitationForm do
  @moduledoc """
  Parses ACP `elicitation/create` JSON schemas into T3 user-input question forms
  and validates/types user answers back into `ElicitationContentValue` responses.

  Direct port of `packages/provider-acp/src/server/elicitationForm.ts` in T3 Code v0.1.17.
  """

  @type option :: %{
          label: String.t(),
          description: String.t(),
          value: String.t()
        }

  @type question :: %{
          required(:id) => String.t(),
          required(:header) => String.t(),
          required(:question) => String.t(),
          required(:options) => [option()],
          optional(:allow_custom_answer) => boolean(),
          optional(:multi_select) => boolean(),
          optional(:min_selections) => non_neg_integer(),
          optional(:required) => boolean()
        }

  @type elicitation_form :: %{
          questions: [question()],
          content: (map() -> map() | nil)
        }

  @type elicitation_question_form :: %{
          questions: [question()],
          respond: (map() -> map())
        }

  @doc """
  Applies a schema's `required` list to a question form mapped outside
  `parse_elicitation_form/3`: optional single-choice questions become skippable,
  and missing required answers produce `%{"action" => "cancel"}`.
  """
  @spec with_optional_choices(elicitation_question_form(), term()) :: elicitation_question_form()
  def with_optional_choices(%{questions: questions, respond: respond}, requested_schema) do
    schema = if is_map(requested_schema), do: requested_schema, else: %{}
    properties = if is_map(schema["properties"]), do: schema["properties"], else: %{}
    required = required_ids(schema)

    updated_questions =
      Enum.map(questions, fn q ->
        if not Map.has_key?(q, :required) and Map.get(q, :multi_select) != true and
             q.options != [] and Map.has_key?(properties, q.id) and
             not MapSet.member?(required, q.id) do
          Map.put(q, :required, false)
        else
          q
        end
      end)

    %{
      questions: updated_questions,
      respond: fn answers ->
        missing_required? =
          Enum.any?(questions, fn q ->
            MapSet.member?(required, q.id) and not Map.has_key?(answers, q.id)
          end)

        if missing_required? do
          %{"action" => "cancel"}
        else
          respond.(answers)
        end
      end
    }
  end

  @doc """
  Parses an ACP form elicitation `requestedSchema` and prompt `message` into an
  `elicitation_form` (`%{questions, content}`), or `nil` when the schema contains
  unsupported/unaskable fields.

  Options:
  - `:allow_other` (boolean, default `false`): allows single-choice fields to
    accept custom typed text when no companion `<id>__other`/`<id>_other` field exists.
  """
  @spec parse_elicitation_form(term(), String.t(), keyword()) :: elicitation_form() | nil
  def parse_elicitation_form(requested_schema, message, opts \\ []) do
    allow_other? = Keyword.get(opts, :allow_other, false)
    schema = if is_map(requested_schema), do: requested_schema, else: nil
    required = required_ids(schema)

    raw_props =
      if is_map(schema) and is_map(schema["properties"]), do: schema["properties"], else: %{}

    parsed_result =
      Enum.reduce_while(raw_props, {:ok, %{}, []}, fn {id, value}, {:ok, fields_acc, list_acc} ->
        property = if is_map(value), do: value, else: nil
        parsed = if property, do: parse_field(property), else: nil

        if is_nil(property) or is_nil(parsed) or non_empty_trimmed(id) != id do
          {:halt, :invalid}
        else
          {:cont,
           {:ok, Map.put(fields_acc, id, parsed.field),
            [%{id: id, property: property, options: parsed.options} | list_acc]}}
        end
      end)

    case parsed_result do
      :invalid ->
        nil

      {:ok, fields, parsed_fields_rev} ->
        parsed_fields = Enum.reverse(parsed_fields_rev)

        companions =
          Enum.reduce(fields, %{}, fn {id, field}, acc ->
            if field.kind == :choice and not MapSet.member?(required, id) do
              companion_id =
                Enum.find(["#{id}__other", "#{id}_other"], fn candidate ->
                  case Map.get(fields, candidate) do
                    %{kind: :text} -> not MapSet.member?(required, candidate)
                    _ -> false
                  end
                end)

              if companion_id, do: Map.put(acc, id, companion_id), else: acc
            else
              acc
            end
          end)

        folded = companions |> Map.values() |> MapSet.new()

        {questions_rev, _idx} =
          Enum.reduce(parsed_fields, {[], 0}, fn %{id: id, property: property, options: options},
                                                 {q_acc, idx} ->
            if MapSet.member?(folded, id) do
              {q_acc, idx}
            else
              field = Map.fetch!(fields, id)
              kind = field.kind

              q =
                %{
                  id: id,
                  header: non_empty_trimmed(property["title"]) || "Question #{idx + 1}",
                  question: non_empty_trimmed(property["description"]) || message,
                  options: options
                }
                |> then(fn m ->
                  if kind in [:text, :number] or Map.has_key?(companions, id) or
                       (allow_other? and kind == :choice) do
                    m
                  else
                    Map.put(m, :allow_custom_answer, false)
                  end
                end)
                |> then(fn m ->
                  if kind == :multi_choice, do: Map.put(m, :multi_select, true), else: m
                end)
                |> then(fn m ->
                  if kind == :multi_choice and field.min_items > 1 do
                    Map.put(m, :min_selections, field.min_items)
                  else
                    m
                  end
                end)
                |> then(fn m ->
                  cond do
                    kind == :multi_choice and field.min_items > 0 and MapSet.member?(required, id) ->
                      Map.put(m, :required, true)

                    kind != :multi_choice and not MapSet.member?(required, id) ->
                      Map.put(m, :required, false)

                    true ->
                      m
                  end
                end)

              {[q | q_acc], idx + 1}
            end
          end)

        questions = Enum.reverse(questions_rev)

        content_fn = fn answers ->
          answers = if is_map(answers), do: answers, else: %{}

          Enum.reduce_while(fields, {:ok, %{}}, fn {id, field}, {:ok, out} ->
            if MapSet.member?(folded, id) do
              {:cont, {:ok, out}}
            else
              answer =
                cond do
                  Map.has_key?(answers, id) -> {:ok, Map.get(answers, id)}
                  true -> :missing
                end

              typed =
                case answer do
                  {:ok, val} -> typed_answer(field, val)
                  :missing -> :invalid
                end

              companion_id = Map.get(companions, id)
              companion = companion_id && Map.get(fields, companion_id)

              cond do
                typed != :invalid ->
                  {:cont, {:ok, Map.put(out, id, typed)}}

                not is_nil(companion_id) and not is_nil(companion) ->
                  comp_val =
                    case answer do
                      {:ok, val} -> typed_answer(companion, val)
                      :missing -> :invalid
                    end

                  if comp_val != :invalid do
                    {:cont, {:ok, Map.put(out, companion_id, comp_val)}}
                  else
                    if MapSet.member?(required, id),
                      do: {:halt, :error},
                      else: {:cont, {:ok, out}}
                  end

                allow_other? and field.kind == :choice and
                  match?({:ok, v} when is_binary(v), answer) and
                    String.trim(elem(answer, 1)) != "" ->
                  {:cont, {:ok, Map.put(out, id, elem(answer, 1))}}

                MapSet.member?(required, id) ->
                  {:halt, :error}

                true ->
                  {:cont, {:ok, out}}
              end
            end
          end)
          |> case do
            {:ok, content} -> content
            :error -> nil
          end
        end

        %{questions: questions, content: content_fn}
    end
  end

  @doc """
  Convenience wrapper returning an `elicitation_question_form` whose `:respond`
  function yields `%{"action" => "accept", "content" => content}` or
  `%{"action" => "cancel"}`.
  """
  @spec parse_elicitation_question_form(term(), String.t(), keyword()) ::
          elicitation_question_form() | nil
  def parse_elicitation_question_form(requested_schema, message, opts \\ []) do
    case parse_elicitation_form(requested_schema, message, opts) do
      nil ->
        nil

      %{questions: questions, content: content_fn} ->
        %{
          questions: questions,
          respond: fn
            nil ->
              %{"action" => "cancel"}

            answers when is_map(answers) ->
              case content_fn.(answers) do
                nil -> %{"action" => "cancel"}
                content -> %{"action" => "accept", "content" => content}
              end

            _ ->
              %{"action" => "cancel"}
          end
        }
    end
  end

  # --- Field Parsing ---

  defp parse_field(%{"type" => "string"} = prop) do
    enum_val = Map.get(prop, "enum")
    one_of_val = Map.get(prop, "oneOf")

    if is_nil(enum_val) and is_nil(one_of_val) do
      allows_empty = not (is_number(prop["minLength"]) and prop["minLength"] > 0)
      %{field: %{kind: :text, allows_empty: allows_empty}, options: []}
    else
      options =
        if is_list(one_of_val) do
          choice_options(one_of_val, &titled_option/1)
        else
          enum_options(enum_val)
        end

      if is_nil(options) do
        nil
      else
        values = MapSet.new(options, &option_value/1)
        %{field: %{kind: :choice, values: values}, options: options}
      end
    end
  end

  defp parse_field(%{"type" => "array"} = prop) do
    items = if is_map(prop["items"]), do: prop["items"], else: nil

    options =
      cond do
        is_map(items) and items["type"] == "string" ->
          enum_options(items["enum"])

        is_map(items) and not Map.has_key?(items, "type") ->
          choice_options(items["anyOf"], &titled_option/1)

        true ->
          nil
      end

    if is_nil(options) do
      nil
    else
      values = MapSet.new(options, &option_value/1)
      min_items = if is_number(prop["minItems"]), do: prop["minItems"], else: 0
      max_items = if is_number(prop["maxItems"]), do: prop["maxItems"], else: :infinity

      max_too_small? = max_items == 0 or (is_number(max_items) and min_items > max_items)

      if max_too_small? or min_items > MapSet.size(values) do
        nil
      else
        %{
          field: %{
            kind: :multi_choice,
            values: values,
            min_items: min_items,
            max_items: max_items
          },
          options: options
        }
      end
    end
  end

  defp parse_field(%{"type" => "boolean"}) do
    %{
      field: %{kind: :boolean},
      options: [
        %{label: "true", description: "Yes", value: "true"},
        %{label: "false", description: "No", value: "false"}
      ]
    }
  end

  defp parse_field(%{"type" => type}) when type in ["number", "integer"] do
    %{field: %{kind: :number, integer: type == "integer"}, options: []}
  end

  defp parse_field(_), do: nil

  # --- Answer Validation & Typing ---

  defp typed_answer(%{kind: :text, allows_empty: allows_empty}, answer) when is_binary(answer) do
    if answer != "" or allows_empty, do: answer, else: :invalid
  end

  defp typed_answer(%{kind: :text}, _), do: :invalid

  defp typed_answer(%{kind: :boolean}, answer) when is_boolean(answer), do: answer
  defp typed_answer(%{kind: :boolean}, "true"), do: true
  defp typed_answer(%{kind: :boolean}, "false"), do: false
  defp typed_answer(%{kind: :boolean}, _), do: :invalid

  defp typed_answer(%{kind: :number, integer: integer?}, answer) do
    parsed = parse_number(answer)

    case parsed do
      :invalid ->
        :invalid

      n when is_integer(n) ->
        n

      n when is_float(n) ->
        if integer? do
          if Float.floor(n) == n, do: trunc(n), else: :invalid
        else
          n
        end
    end
  end

  defp typed_answer(%{kind: :choice, values: values}, answer) when is_binary(answer) do
    if MapSet.member?(values, answer), do: answer, else: :invalid
  end

  defp typed_answer(%{kind: :choice}, _), do: :invalid

  defp typed_answer(
         %{kind: :multi_choice, values: values, min_items: min_items, max_items: max_items},
         answer
       )
       when is_list(answer) do
    selected =
      answer
      |> Enum.filter(&(is_binary(&1) and MapSet.member?(values, &1)))
      |> Enum.uniq()

    count = length(selected)

    cond do
      count == 0 and answer != [] ->
        :invalid

      count < min_items ->
        :invalid

      is_number(max_items) and count > max_items ->
        :invalid

      true ->
        selected
    end
  end

  defp typed_answer(%{kind: :multi_choice}, _), do: :invalid

  defp parse_number(n) when is_integer(n), do: n
  defp parse_number(n) when is_float(n), do: n

  defp parse_number(s) when is_binary(s) do
    trimmed = String.trim(s)

    if trimmed == "" do
      :invalid
    else
      case Integer.parse(trimmed) do
        {int, ""} ->
          int

        _ ->
          case Float.parse(trimmed) do
            {flt, ""} -> flt
            _ -> :invalid
          end
      end
    end
  end

  defp parse_number(_), do: :invalid

  # --- Option Formatting & Label Disambiguation ---

  defp choice_options(entries, to_option) when is_list(entries) and entries != [] do
    options = Enum.map(entries, to_option)
    if Enum.all?(options, &(not is_nil(&1))), do: distinct_labels(options), else: nil
  end

  defp choice_options(_, _), do: nil

  defp enum_options(entries) when is_list(entries) and entries != [] do
    if Enum.all?(entries, &is_binary/1) do
      counts =
        Enum.reduce(entries, %{}, fn val, acc ->
          key = String.trim(val)
          Map.update(acc, key, 1, &(&1 + 1))
        end)

      options =
        Enum.map(entries, fn value ->
          plain = String.trim(value)

          label =
            if plain != "" and Map.get(counts, plain) == 1 do
              plain
            else
              JSON.encode!(value)
            end

          %{label: label, description: label, value: value}
        end)

      if has_distinct_labels?(options) do
        options
      else
        Enum.map(options, fn opt ->
          label = JSON.encode!(opt.value)
          %{label: label, description: label, value: opt.value}
        end)
      end
    else
      nil
    end
  end

  defp enum_options(_), do: nil

  defp titled_option(entry) when is_map(entry) do
    case entry["const"] do
      const when is_binary(const) ->
        label =
          non_empty_trimmed(entry["title"]) ||
            non_empty_trimmed(const) ||
            JSON.encode!(const)

        description = non_empty_trimmed(entry["description"]) || label
        %{label: label, description: description, value: const}

      _ ->
        nil
    end
  end

  defp titled_option(_), do: nil

  defp has_distinct_labels?(options) do
    options |> Enum.map(& &1.label) |> MapSet.new() |> MapSet.size() == length(options)
  end

  defp quoted_label(opt) do
    label = JSON.encode!(opt.value)
    description = if opt.description == opt.label, do: label, else: opt.description
    %{opt | label: label, description: description}
  end

  defp distinct_labels(options) do
    if has_distinct_labels?(options) do
      options
    else
      counts =
        Enum.reduce(options, %{}, fn opt, acc ->
          Map.update(acc, opt.label, 1, &(&1 + 1))
        end)

      relabeled =
        Enum.map(options, fn opt ->
          if Map.get(counts, opt.label) == 1, do: opt, else: quoted_label(opt)
        end)

      if has_distinct_labels?(relabeled) do
        relabeled
      else
        Enum.map(options, &quoted_label/1)
      end
    end
  end

  defp option_value(opt), do: opt.value || opt.label

  defp required_ids(schema) when is_map(schema) do
    case schema["required"] do
      list when is_list(list) ->
        list |> Enum.filter(&is_binary/1) |> MapSet.new()

      _ ->
        MapSet.new()
    end
  end

  defp required_ids(_), do: MapSet.new()

  defp non_empty_trimmed(v) when is_binary(v) do
    trimmed = String.trim(v)
    if trimmed == "", do: nil, else: trimmed
  end

  defp non_empty_trimmed(_), do: nil
end
