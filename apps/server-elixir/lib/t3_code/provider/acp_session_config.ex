defmodule T3Code.Provider.AcpSessionConfig do
  @moduledoc """
  Parses ACP session setup responses (`session/new`, `session/load`, `session/fork`,
  `session/resume`) into normalized session mode states and T3 `ProviderOptionDescriptor`
  lists. Mirrors `packages/provider-acp/src/server/sessionConfig.ts` in T3 Code v0.1.17.
  """

  @acp_session_mode_option_id "_t3/session-mode"
  @acp_empty_option_value "_t3/empty"
  @acp_literal_empty_option_value String.pad_trailing("_t3/empty/", 257, "_")

  @max_option_descriptors 16
  @max_option_choices 64
  @max_text_length 256
  @max_description_length 1_024

  @type session_mode :: %{
          required(:id) => String.t(),
          required(:name) => String.t(),
          optional(:description) => String.t()
        }

  @type session_mode_state :: %{
          current_mode_id: String.t(),
          available_modes: [session_mode()]
        }

  @type option_choice :: %{
          required(:id) => String.t(),
          required(:label) => String.t(),
          optional(:description) => String.t()
        }

  @type option_descriptor :: map()

  @doc "Synthetic T3 option ID used when exposing ACP `modes` as a select control."
  @spec session_mode_option_id() :: String.t()
  def session_mode_option_id, do: @acp_session_mode_option_id

  @doc "Sentinel encoding an empty ACP select value (`\"\"`) as a non-empty T3 choice ID."
  @spec empty_option_value() :: String.t()
  def empty_option_value, do: @acp_empty_option_value

  @doc "Sentinel encoding a literal `\"_t3/empty\"` choice value without colliding with `\"\"`."
  @spec literal_empty_option_value() :: String.t()
  def literal_empty_option_value, do: @acp_literal_empty_option_value

  @doc """
  Maps an ACP select value onto its T3 choice ID, or `nil` when the value cannot
  be offered (surrounding whitespace or exceeding #{@max_text_length} chars).
  """
  @spec acp_choice_id(String.t()) :: String.t() | nil
  def acp_choice_id(""), do: @acp_empty_option_value
  def acp_choice_id(@acp_empty_option_value), do: @acp_literal_empty_option_value

  def acp_choice_id(value) when is_binary(value) do
    bounded_opaque_value(value, @max_text_length)
  end

  def acp_choice_id(_), do: nil

  @doc """
  Reverses `acp_choice_id/1` before sending a selected value back to the ACP agent
  via `session/set_config_option` or `session/set_mode`.
  """
  @spec decode_choice_value(String.t()) :: String.t()
  def decode_choice_value(@acp_empty_option_value), do: ""
  def decode_choice_value(@acp_literal_empty_option_value), do: @acp_empty_option_value
  def decode_choice_value(value) when is_binary(value), do: value

  @doc """
  Returns true for ACP thought/reasoning level options, including Mistral Vibe 3.1's
  `category: "thinking"` select option.
  """
  @spec thought_level_option?(map()) :: boolean()
  def thought_level_option?(option) when is_map(option) do
    category = get_field(option, "category", :category)
    type = get_field(option, "type", :type)
    category == "thought_level" or (category == "thinking" and type == "select")
  end

  def thought_level_option?(_), do: false

  @doc """
  Flattens grouped or ungrouped ACP `SessionConfigSelectOptions` into a flat list
  of option maps.
  """
  @spec flatten_select_choices([map()] | nil) :: [map()]
  def flatten_select_choices(options) when is_list(options) do
    Enum.flat_map(options, fn
      candidate when is_map(candidate) ->
        if Map.has_key?(candidate, "value") or Map.has_key?(candidate, :value) do
          [candidate]
        else
          case get_field(candidate, "options", :options) do
            nested when is_list(nested) -> nested
            _ -> []
          end
        end

      _ ->
        []
    end)
  end

  def flatten_select_choices(_), do: []

  @doc """
  Extracts a validated `session_mode_state` from an ACP session setup response
  (`session/new`, `session/load`, `session/fork`, or `session/resume`).
  Prefers `modes`, falling back to a `category: "mode"` select config option.
  """
  @spec parse_session_mode_state(map() | nil) :: session_mode_state() | nil
  def parse_session_mode_state(session_response) when is_map(session_response) do
    config_options = get_field(session_response, "configOptions", :config_options) || []

    mode_config =
      if is_list(config_options) do
        Enum.find(config_options, fn opt ->
          is_map(opt) and get_field(opt, "category", :category) == "mode" and
            get_field(opt, "type", :type) == "select"
        end)
      else
        nil
      end

    raw_modes =
      get_field(session_response, "modes", :modes) ||
        if is_map(mode_config) do
          %{
            "currentModeId" => get_field(mode_config, "currentValue", :current_value),
            "availableModes" =>
              mode_config
              |> get_field("options", :options)
              |> flatten_select_choices()
              |> Enum.map(fn opt ->
                %{
                  "id" => get_field(opt, "value", :value),
                  "name" => get_field(opt, "name", :name),
                  "description" => get_field(opt, "description", :description)
                }
              end)
          }
        else
          nil
        end

    with true <- is_map(raw_modes),
         current_raw when is_binary(current_raw) <-
           get_field(raw_modes, "currentModeId", :current_mode_id),
         current_mode_id when current_mode_id != "" <- String.trim(current_raw),
         available_raw when is_list(available_raw) <-
           get_field(raw_modes, "availableModes", :available_modes) do
      available_modes =
        Enum.flat_map(available_raw, fn
          mode when is_map(mode) ->
            id = trim_string(get_field(mode, "id", :id))
            name = trim_string(get_field(mode, "name", :name))
            desc = trim_non_empty(get_field(mode, "description", :description))

            if id != "" and name != "" do
              entry = %{id: id, name: name}
              [if(desc, do: Map.put(entry, :description, desc), else: entry)]
            else
              []
            end

          _ ->
            []
        end)

      if available_modes == [] do
        nil
      else
        %{current_mode_id: current_mode_id, available_modes: available_modes}
      end
    else
      _ -> nil
    end
  end

  def parse_session_mode_state(_), do: nil

  @doc """
  Builds T3 `ProviderOptionDescriptor` entries from ACP `configOptions` and
  `mode_state`, mirroring `acpProviderOptionDescriptors` in v0.1.17.
  """
  @spec provider_option_descriptors(%{
          optional(:config_options) => [map()] | nil,
          optional(:mode_state) => session_mode_state() | nil
        }) :: [option_descriptor()]
  def provider_option_descriptors(input) when is_map(input) do
    config_options = Map.get(input, :config_options) || []
    mode_state = Map.get(input, :mode_state)

    acc = %{
      descriptors: [],
      seen: MapSet.new(),
      mirrored_mode_choice_sets: [],
      has_mode_category: false
    }

    acc =
      Enum.reduce_while(config_options, acc, fn option, state ->
        case build_config_option_descriptor(option, state) do
          {:cont, next_state} ->
            if length(next_state.descriptors) >= @max_option_descriptors do
              {:halt, next_state}
            else
              {:cont, next_state}
            end

          :skip ->
            {:cont, state}
        end
      end)

    descriptors = Enum.reverse(acc.descriptors)

    descriptors =
      if length(descriptors) < @max_option_descriptors and not is_nil(mode_state) and
           not acc.has_mode_category do
        maybe_append_mode_descriptor(descriptors, mode_state, acc)
      else
        descriptors
      end

    Enum.take(descriptors, @max_option_descriptors)
  end

  # --- Internal Helpers ---

  defp build_config_option_descriptor(option, _state) when not is_map(option), do: :skip

  defp build_config_option_descriptor(option, state) do
    category = get_field(option, "category", :category)
    raw_id = get_field(option, "id", :id)
    id = if is_binary(raw_id), do: bounded_opaque_value(raw_id, @max_text_length), else: nil

    cond do
      category in ["model", "collaboration_mode"] ->
        :skip

      is_nil(id) or MapSet.member?(state.seen, id) ->
        :skip

      true ->
        name = bounded_text(get_field(option, "name", :name), @max_text_length)

        desc =
          bounded_text(get_field(option, "description", :description), @max_description_length)

        base =
          %{id: id, label: if(name != "", do: name, else: id)}
          |> maybe_put_non_empty(:description, desc)

        case get_field(option, "type", :type) do
          "boolean" ->
            desc_map =
              base
              |> Map.put(:type, :boolean)
              |> Map.put(:current_value, get_field(option, "currentValue", :current_value))
              |> then(fn m -> if category == "mode", do: Map.put(m, :role, :mode), else: m end)

            {:cont,
             %{
               state
               | descriptors: [desc_map | state.descriptors],
                 seen: MapSet.put(state.seen, id),
                 has_mode_category: state.has_mode_category or category == "mode"
             }}

          _ ->
            raw_current = get_field(option, "currentValue", :current_value)
            current_value = if is_binary(raw_current), do: acp_choice_id(raw_current), else: nil
            raw_options = flatten_select_choices(get_field(option, "options", :options))
            choices = select_choices(raw_options, current_value)

            if choices == [] do
              :skip
            else
              thought? = thought_level_option?(option)

              mirrored =
                if thought? do
                  [MapSet.new(capped_choice_ids(choices)) | state.mirrored_mode_choice_sets]
                else
                  state.mirrored_mode_choice_sets
                end

              desc_map =
                base
                |> Map.put(:type, :select)
                |> Map.put(:options, choices)
                |> then(fn m ->
                  if current_value && Enum.any?(choices, &(&1.id == current_value)) do
                    Map.put(m, :current_value, current_value)
                  else
                    m
                  end
                end)
                |> then(fn m ->
                  cond do
                    thought? -> Map.put(m, :role, :reasoning)
                    category == "mode" -> Map.put(m, :role, :mode)
                    true -> m
                  end
                end)

              {:cont,
               %{
                 state
                 | descriptors: [desc_map | state.descriptors],
                   seen: MapSet.put(state.seen, id),
                   mirrored_mode_choice_sets: mirrored,
                   has_mode_category: state.has_mode_category or category == "mode"
               }}
            end
        end
    end
  end

  defp maybe_append_mode_descriptor(descriptors, mode_state, acc) do
    current_value = acp_choice_id(mode_state.current_mode_id)

    candidates =
      Enum.map(mode_state.available_modes, fn mode ->
        %{
          "value" => mode.id,
          "name" => mode.name,
          "description" => Map.get(mode, :description)
        }
      end)

    choices = select_choices(candidates, current_value)
    mode_ids = capped_choice_ids(choices)

    duplicates? =
      Enum.any?(acc.mirrored_mode_choice_sets, fn choice_set ->
        MapSet.size(choice_set) == length(mode_ids) and
          Enum.all?(mode_ids, &MapSet.member?(choice_set, &1))
      end)

    if length(choices) > 1 and not duplicates? and
         not MapSet.member?(acc.seen, @acp_session_mode_option_id) do
      mode_desc =
        %{
          id: @acp_session_mode_option_id,
          label: "Mode",
          description: "Session mode advertised by the ACP agent.",
          type: :select,
          options: choices,
          role: :mode
        }
        |> then(fn m ->
          if current_value && Enum.any?(choices, &(&1.id == current_value)) do
            Map.put(m, :current_value, current_value)
          else
            m
          end
        end)

      descriptors ++ [mode_desc]
    else
      descriptors
    end
  end

  defp select_choices(candidates, current_value) do
    {choices_rev, _seen} =
      Enum.reduce_while(candidates, {[], MapSet.new()}, fn candidate, {acc, seen} ->
        raw_val = get_field(candidate, "value", :value)
        id = if is_binary(raw_val), do: acp_choice_id(raw_val), else: nil

        cond do
          is_nil(id) or MapSet.member?(seen, id) ->
            {:cont, {acc, seen}}

          length(acc) >= @max_option_choices and id != current_value ->
            {:cont, {acc, seen}}

          true ->
            seen = MapSet.put(seen, id)
            name = bounded_text(get_field(candidate, "name", :name), @max_text_length)

            label =
              cond do
                name != "" -> name
                is_binary(raw_val) and raw_val != "" -> raw_val
                true -> id
              end

            desc =
              bounded_text(
                get_field(candidate, "description", :description),
                @max_description_length
              )

            choice =
              %{id: id, label: label}
              |> maybe_put_non_empty(:description, desc)

            next_acc = [choice | acc]

            if length(next_acc) >= @max_option_choices and
                 (is_nil(current_value) or MapSet.member?(seen, current_value)) do
              {:halt, {next_acc, seen}}
            else
              {:cont, {next_acc, seen}}
            end
        end
      end)

    Enum.reverse(choices_rev)
  end

  defp capped_choice_ids(choices) do
    choices
    |> Enum.take(@max_option_choices)
    |> Enum.map(& &1.id)
  end

  defp bounded_text(value, max_len) when is_binary(value) do
    value |> String.trim() |> String.slice(0, max_len)
  end

  defp bounded_text(_, _), do: ""

  defp bounded_opaque_value(value, max_len) when is_binary(value) do
    len = String.length(value)
    if len > 0 and value == String.trim(value) and len <= max_len, do: value, else: nil
  end

  defp trim_string(v) when is_binary(v), do: String.trim(v)
  defp trim_string(_), do: ""

  defp trim_non_empty(v) when is_binary(v) do
    trimmed = String.trim(v)
    if trimmed == "", do: nil, else: trimmed
  end

  defp trim_non_empty(_), do: nil

  defp maybe_put_non_empty(map, _key, ""), do: map
  defp maybe_put_non_empty(map, key, val), do: Map.put(map, key, val)

  defp get_field(map, str_key, atom_key) do
    cond do
      Map.has_key?(map, atom_key) -> Map.get(map, atom_key)
      Map.has_key?(map, str_key) -> Map.get(map, str_key)
      true -> nil
    end
  end
end
