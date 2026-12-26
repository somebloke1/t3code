defmodule T3Code.Provider.AcpSessionConfigTest do
  use ExUnit.Case, async: true

  alias T3Code.Provider.AcpSessionConfig

  describe "acp_choice_id/1 and decode_choice_value/1" do
    test "encodes empty strings and literal sentinel without collisions" do
      assert AcpSessionConfig.acp_choice_id("") == "_t3/empty"
      assert AcpSessionConfig.decode_choice_value("_t3/empty") == ""

      literal = AcpSessionConfig.acp_choice_id("_t3/empty")
      assert literal == AcpSessionConfig.literal_empty_option_value()
      assert String.length(literal) == 257
      assert AcpSessionConfig.decode_choice_value(literal) == "_t3/empty"

      assert AcpSessionConfig.acp_choice_id("high") == "high"
      assert AcpSessionConfig.decode_choice_value("high") == "high"
    end

    test "rejects whitespace-padded or overly long opaque values" do
      assert AcpSessionConfig.acp_choice_id(" padded") == nil
      assert AcpSessionConfig.acp_choice_id("padded ") == nil
      assert AcpSessionConfig.acp_choice_id(String.duplicate("a", 257)) == nil
      assert AcpSessionConfig.acp_choice_id(String.duplicate("a", 256)) != nil
    end
  end

  describe "parse_session_mode_state/1" do
    test "parses explicit modes and falls back to category=mode select config option" do
      explicit = %{
        "modes" => %{
          "currentModeId" => " code ",
          "availableModes" => [
            %{"id" => "code", "name" => "Code", "description" => " Coding mode "},
            %{"id" => " ", "name" => "Ignored"},
            %{"id" => "plan", "name" => "Plan"}
          ]
        }
      }

      assert AcpSessionConfig.parse_session_mode_state(explicit) == %{
               current_mode_id: "code",
               available_modes: [
                 %{id: "code", name: "Code", description: "Coding mode"},
                 %{id: "plan", name: "Plan"}
               ]
             }

      fallback = %{
        "configOptions" => [
          %{
            "id" => "mode_opt",
            "name" => "Mode",
            "category" => "mode",
            "type" => "select",
            "currentValue" => "architect",
            "options" => [
              %{
                "group" => "Default",
                "options" => [
                  %{"value" => "code", "name" => "Code"},
                  %{"value" => "architect", "name" => "Architect"}
                ]
              }
            ]
          }
        ]
      }

      assert AcpSessionConfig.parse_session_mode_state(fallback) == %{
               current_mode_id: "architect",
               available_modes: [
                 %{id: "code", name: "Code"},
                 %{id: "architect", name: "Architect"}
               ]
             }
    end

    test "returns nil when currentModeId is blank or no valid modes exist" do
      assert AcpSessionConfig.parse_session_mode_state(%{
               "modes" => %{
                 "currentModeId" => "  ",
                 "availableModes" => [%{"id" => "a", "name" => "A"}]
               }
             }) == nil

      assert AcpSessionConfig.parse_session_mode_state(%{
               "modes" => %{"currentModeId" => "a", "availableModes" => []}
             }) == nil
    end
  end

  describe "provider_option_descriptors/1" do
    test "skips model and collaboration_mode categories, maps thought_level and thinking to reasoning, and appends synthetic mode control when not duplicated" do
      config_options = [
        %{
          "id" => "model",
          "name" => "Model",
          "category" => "model",
          "type" => "select",
          "currentValue" => "m1",
          "options" => [%{"value" => "m1", "name" => "M1"}]
        },
        %{
          "id" => "collab",
          "name" => "Collab",
          "category" => "collaboration_mode",
          "type" => "select",
          "currentValue" => "plan",
          "options" => [%{"value" => "plan", "name" => "Plan"}]
        },
        %{
          "id" => "thinking_lvl",
          "name" => "Thinking",
          "category" => "thinking",
          "type" => "select",
          "currentValue" => "",
          "options" => [
            %{"value" => "", "name" => "Off"},
            %{"value" => "high", "name" => "High"}
          ]
        },
        %{
          "id" => "verbose",
          "name" => "Verbose",
          "type" => "boolean",
          "currentValue" => true
        }
      ]

      mode_state = %{
        current_mode_id: "code",
        available_modes: [
          %{id: "code", name: "Code"},
          %{id: "plan", name: "Plan"}
        ]
      }

      descriptors =
        AcpSessionConfig.provider_option_descriptors(%{
          config_options: config_options,
          mode_state: mode_state
        })

      assert Enum.map(descriptors, & &1.id) == ["thinking_lvl", "verbose", "_t3/session-mode"]

      [thinking, verbose, mode] = descriptors
      assert thinking.role == :reasoning
      assert thinking.current_value == "_t3/empty"
      assert Enum.map(thinking.options, & &1.id) == ["_t3/empty", "high"]

      assert verbose.type == :boolean
      assert verbose.current_value == true

      assert mode.role == :mode
      assert mode.current_value == "code"
      assert Enum.map(mode.options, & &1.id) == ["code", "plan"]
    end

    test "deduplicates synthetic session mode when already mirrored by a thought-level descriptor or mode category option" do
      config_options = [
        %{
          "id" => "effort",
          "name" => "Effort",
          "category" => "thought_level",
          "type" => "select",
          "currentValue" => "low",
          "options" => [
            %{"value" => "low", "name" => "Low"},
            %{"value" => "high", "name" => "High"}
          ]
        }
      ]

      mirrored_mode_state = %{
        current_mode_id: "low",
        available_modes: [
          %{id: "low", name: "Low"},
          %{id: "high", name: "High"}
        ]
      }

      descriptors =
        AcpSessionConfig.provider_option_descriptors(%{
          config_options: config_options,
          mode_state: mirrored_mode_state
        })

      assert Enum.map(descriptors, & &1.id) == ["effort"]
    end

    test "caps choices at 64 while keeping active choice past the cap as one extra row" do
      candidates =
        for i <- 1..70 do
          %{"value" => "opt_#{i}", "name" => "Option #{i}"}
        end

      descriptors =
        AcpSessionConfig.provider_option_descriptors(%{
          config_options: [
            %{
              "id" => "many",
              "name" => "Many",
              "type" => "select",
              "currentValue" => "opt_69",
              "options" => candidates
            }
          ]
        })

      [many] = descriptors
      assert length(many.options) == 65
      assert List.last(many.options).id == "opt_69"
      assert many.current_value == "opt_69"
    end
  end
end
