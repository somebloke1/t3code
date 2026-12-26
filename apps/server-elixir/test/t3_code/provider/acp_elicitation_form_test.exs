defmodule T3Code.Provider.AcpElicitationFormTest do
  use ExUnit.Case, async: true

  alias T3Code.Provider.AcpElicitationForm

  describe "parse_elicitation_form/3" do
    test "parses text, integer, number, boolean, enum, oneOf, and multi-select fields and types answers" do
      schema = %{
        "type" => "object",
        "required" => ["name", "count", "env", "tags"],
        "properties" => %{
          "name" => %{"type" => "string", "title" => "Name", "minLength" => 1},
          "count" => %{"type" => "integer", "title" => "Count"},
          "ratio" => %{"type" => "number", "title" => "Ratio"},
          "confirm" => %{"type" => "boolean", "title" => "Confirm"},
          "env" => %{
            "type" => "string",
            "title" => "Env",
            "oneOf" => [
              %{"const" => "dev", "title" => "Development", "description" => "Dev cluster"},
              %{"const" => "prod", "title" => "Production"}
            ]
          },
          "tags" => %{
            "type" => "array",
            "title" => "Tags",
            "minItems" => 1,
            "maxItems" => 2,
            "items" => %{"type" => "string", "enum" => ["fast", "safe", "nightly"]}
          }
        }
      }

      form = AcpElicitationForm.parse_elicitation_form(schema, "Fill fields")
      assert form != nil
      assert length(form.questions) == 6

      tags_q = Enum.find(form.questions, &(&1.id == "tags"))
      assert tags_q.multi_select == true
      assert tags_q.required == true

      content =
        form.content.(%{
          "name" => "release",
          "count" => "42",
          "ratio" => "0.75",
          "confirm" => "true",
          "env" => "prod",
          "tags" => ["fast", "safe", "unknown_ignored"],
          "extra_unknown" => "dropped"
        })

      assert content == %{
               "name" => "release",
               "count" => 42,
               "ratio" => 0.75,
               "confirm" => true,
               "env" => "prod",
               "tags" => ["fast", "safe"]
             }

      # Non-integer for integer field fails required validation
      assert form.content.(%{
               "name" => "release",
               "count" => "3.14",
               "env" => "prod",
               "tags" => ["fast"]
             }) == nil

      # Only unknown selections in multi-select fails required validation
      assert form.content.(%{
               "name" => "release",
               "count" => 1,
               "env" => "prod",
               "tags" => ["bogus"]
             }) == nil
    end

    test "folds optional <id>__other companion field into single-choice question" do
      schema = %{
        "type" => "object",
        "properties" => %{
          "framework" => %{"type" => "string", "enum" => ["phoenix", "plug"]},
          "framework__other" => %{"type" => "string", "title" => "Other"}
        }
      }

      form = AcpElicitationForm.parse_elicitation_form(schema, "Pick framework")
      assert Enum.map(form.questions, & &1.id) == ["framework"]
      [q] = form.questions
      # Companion allows custom answer (allow_custom_answer not set to false)
      refute Map.has_key?(q, :allow_custom_answer)

      assert form.content.(%{"framework" => "phoenix"}) == %{"framework" => "phoenix"}
      assert form.content.(%{"framework" => "bandit"}) == %{"framework__other" => "bandit"}
    end

    test "disambiguates colliding enum/oneOf labels by quoting values" do
      schema = %{
        "type" => "object",
        "properties" => %{
          "ws" => %{"type" => "string", "enum" => ["a", " a "]}
        }
      }

      form = AcpElicitationForm.parse_elicitation_form(schema, "Pick")
      [q] = form.questions
      assert Enum.map(q.options, & &1.label) == ["\"a\"", "\" a \""]
    end

    test "supports allow_other option for free-text single choice answers" do
      schema = %{
        "type" => "object",
        "required" => ["color"],
        "properties" => %{
          "color" => %{"type" => "string", "enum" => ["red", "blue"]}
        }
      }

      strict_form = AcpElicitationForm.parse_elicitation_form(schema, "Color")
      assert strict_form.content.(%{"color" => "green"}) == nil

      open_form = AcpElicitationForm.parse_elicitation_form(schema, "Color", allow_other: true)
      assert open_form.content.(%{"color" => "green"}) == %{"color" => "green"}
    end

    test "returns nil for unsupported field types, invalid ids, or impossible array bounds" do
      assert AcpElicitationForm.parse_elicitation_form(
               %{"properties" => %{"obj" => %{"type" => "object"}}},
               "bad"
             ) == nil

      assert AcpElicitationForm.parse_elicitation_form(
               %{"properties" => %{" spaced " => %{"type" => "string"}}},
               "bad"
             ) == nil

      assert AcpElicitationForm.parse_elicitation_form(
               %{
                 "properties" => %{
                   "arr" => %{
                     "type" => "array",
                     "minItems" => 3,
                     "items" => %{"type" => "string", "enum" => ["a", "b"]}
                   }
                 }
               },
               "bad"
             ) == nil
    end
  end

  describe "with_optional_choices/2" do
    test "marks optional single-choice questions required: false and cancels if required answer missing" do
      base = %{
        questions: [
          %{
            id: "req",
            header: "Req",
            question: "Req?",
            options: [%{label: "A", description: "A", value: "a"}]
          },
          %{
            id: "opt",
            header: "Opt",
            question: "Opt?",
            options: [%{label: "B", description: "B", value: "b"}]
          }
        ],
        respond: fn answers -> %{"action" => "accept", "content" => answers} end
      }

      schema = %{
        "required" => ["req"],
        "properties" => %{"req" => %{}, "opt" => %{}}
      }

      wrapped = AcpElicitationForm.with_optional_choices(base, schema)
      assert Enum.find(wrapped.questions, &(&1.id == "opt")).required == false
      refute Map.has_key?(Enum.find(wrapped.questions, &(&1.id == "req")), :required)

      assert wrapped.respond.(%{"opt" => "b"}) == %{"action" => "cancel"}

      assert wrapped.respond.(%{"req" => "a"}) == %{
               "action" => "accept",
               "content" => %{"req" => "a"}
             }
    end
  end
end
