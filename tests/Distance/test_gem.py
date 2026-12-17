import jinja2
import jinja2.nodes
import pytest
from prophecy.cb.server.base.ComponentBuilderBase import SeverityLevelEnum

from conftest import (
    Distance,
    macro_parameters,
    make_component,
    make_context,
    props,
    schema_of,
)

CTX = make_context()
GEM = Distance()
SRC_DST = schema_of("src", "dst")


def validate(properties, schema=SRC_DST, has_input=True):
    diagnostics = GEM.validate(CTX, make_component(properties, schema, has_input))
    return [d for d in diagnostics if d.path]


def valid_props(**overrides):
    values = dict(sourceColumnNames="src", destinationColumnNames="dst", outputDistance=True)
    values.update(overrides)
    return props(**values)


@pytest.mark.parametrize(
    "schema, has_input",
    [(None, True), ("{}", True), (None, False)],
    ids=["schema_none", "schema_empty_object", "no_input_port"],
)
def test_given_no_input_schema_when_validating_then_asks_to_connect_an_input(schema, has_input):
    diagnostics = validate(valid_props(), schema, has_input)

    assert len(diagnostics) == 1
    assert diagnostics[0].severity == SeverityLevelEnum.Error
    assert diagnostics[0].path == "component.properties.sourceColumnNames"
    assert "Connect an input" in diagnostics[0].message


def test_given_no_input_and_blank_columns_when_validating_then_only_asks_to_connect_an_input():
    diagnostics = validate(props(outputDistance=True), None)

    assert [d.message for d in diagnostics] == [
        "Connect an input to choose the source and destination columns."
    ]


@pytest.mark.parametrize(
    "schema, has_input",
    [(None, True), (None, False)],
    ids=["schema_none", "no_input_port"],
)
def test_given_no_input_schema_when_on_change_or_slug_update_then_does_not_raise(schema, has_input):
    component = make_component(props(), schema, has_input)

    GEM.onChange(CTX, component, component)
    GEM.updateInputPortSlug(component, CTX)


@pytest.mark.parametrize(
    "overrides, column",
    [
        (dict(sourceColumnNames="nope"), "nope"),
        (dict(destinationColumnNames="nope"), "nope"),
    ],
    ids=["source", "destination"],
)
def test_given_column_missing_from_input_when_validating_then_message_names_the_setting(
    overrides, column
):
    which = "Source" if "sourceColumnNames" in overrides else "Destination"
    path = "component.properties." + next(iter(overrides))

    diagnostics = [d for d in validate(valid_props(**overrides)) if d.path == path]

    assert len(diagnostics) == 1
    assert diagnostics[0].message == f"{which} column '{column}' is not in the input. Choose another column."
    assert "recordId" not in diagnostics[0].message


@pytest.mark.parametrize(
    "field, label",
    [("sourceColumnNames", "source"), ("destinationColumnNames", "destination")],
)
def test_given_blank_column_when_validating_then_asks_to_select_a_column(field, label):
    diagnostics = [
        d for d in validate(valid_props(**{field: "   "})) if d.path == f"component.properties.{field}"
    ]

    assert [d.message for d in diagnostics] == [f"Please select a {label} column."]


def test_given_upper_case_column_when_input_has_lower_case_then_no_missing_column_error():
    diagnostics = validate(valid_props(sourceColumnNames="SRC", destinationColumnNames="DST"))

    assert not any("is not in the input" in d.message for d in diagnostics)


def test_given_no_output_selected_when_validating_then_error_is_anchored_on_output_distance():
    diagnostics = validate(valid_props(outputDistance=False))

    assert [d.path for d in diagnostics] == ["component.properties.outputDistance"]
    assert diagnostics[0].severity == SeverityLevelEnum.Error


@pytest.mark.parametrize(
    "units, column",
    [
        ("kms", "distanceKilometers"),
        ("mls", "distanceMiles"),
        ("mtr", "distanceMeters"),
        ("feet", "distanceFeet"),
        ("other", "distance"),
    ],
)
def test_given_input_has_distance_column_when_distance_output_on_then_warns(units, column):
    schema = schema_of("src", "dst", column.upper())

    diagnostics = validate(valid_props(units=units), schema)

    assert len(diagnostics) == 1
    assert diagnostics[0].severity == SeverityLevelEnum.Warning
    assert diagnostics[0].path == "component.properties.outputDistance"
    assert "already has a column" in diagnostics[0].message
    assert column in diagnostics[0].message


@pytest.mark.parametrize(
    "flag, column",
    [
        ("outputCardDirection", "cardinal_direction"),
        ("outputDirectionDegrees", "direction_degrees"),
    ],
)
def test_given_input_has_direction_column_when_direction_output_on_then_warns(flag, column):
    schema = schema_of("src", "dst", column.upper())

    diagnostics = validate(valid_props(outputDistance=False, **{flag: True}), schema)

    assert len(diagnostics) == 1
    assert diagnostics[0].severity == SeverityLevelEnum.Warning
    assert diagnostics[0].path == f"component.properties.{flag}"
    assert "already has a column" in diagnostics[0].message


def test_given_clashing_columns_when_outputs_not_selected_then_no_warning():
    schema = schema_of("src", "dst", "cardinal_direction", "direction_degrees")

    assert validate(valid_props(), schema) == []


def test_given_missing_parameters_when_loading_then_uses_dataclass_defaults():
    loaded = GEM.loadProperties(
        macro_parameters(
            relation_name="['pairs']",
            schema="[]",
            sourceColumnNames="'src'",
            destinationColumnNames="'dst'",
            outputDistance="true",
            outputCardDirection="false",
        )
    )

    defaults = props()
    assert loaded.units == defaults.units
    assert loaded.outputDirectionDegrees == defaults.outputDirectionDegrees
    assert loaded.sourceType == defaults.sourceType
    assert loaded.sourceColumnNames == "src"
    assert loaded.relation_name == ["pairs"]


def split_arguments(call):
    body = call[len("{{ prophecy_spatial.Distance(") : -len(") }}")]
    args, current, depth, quote, escaped = [], "", 0, None, False
    for ch in body:
        if quote:
            current += ch
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == quote:
                quote = None
            continue
        if ch in "'\"":
            quote = ch
        elif ch in "[{(":
            depth += 1
        elif ch in "]})":
            depth -= 1
        elif ch == "," and depth == 0:
            args.append(current)
            current = ""
            continue
        current += ch
    args.append(current)
    return args


ARGUMENT_NAMES = [
    "relation_name",
    "schema",
    "sourceColumnNames",
    "destinationColumnNames",
    "sourceType",
    "destinationType",
    "outputDistance",
    "units",
    "outputCardDirection",
    "outputDirectionDegrees",
]


def load_from_call(call):
    return GEM.loadProperties(macro_parameters(**dict(zip(ARGUMENT_NAMES, split_arguments(call)))))


@pytest.mark.parametrize(
    "source, destination, relation",
    [
        ("o'brien", "dst", "Bob's"),
        ("src", "a\\b", "pairs"),
        ("it's a\\'b", "d\\", "O'Neil's \\ table"),
    ],
)
def test_given_awkward_names_when_applying_then_call_parses_and_round_trips(
    source, destination, relation
):
    original = props(
        relation_name=[relation],
        schema="[]",
        sourceColumnNames=source,
        destinationColumnNames=destination,
        outputDistance=True,
    )

    call = GEM.apply(original)

    parsed_call = jinja2.Environment().parse(call).find(jinja2.nodes.Call)
    assert parsed_call.args[2].value == source
    assert parsed_call.args[3].value == destination
    loaded = load_from_call(call)
    assert loaded.relation_name == [relation]
    assert loaded.sourceColumnNames == source
    assert loaded.destinationColumnNames == destination


def test_given_double_quoted_literal_when_loading_then_quotes_are_removed():
    loaded = GEM.loadProperties(
        macro_parameters(
            relation_name="['pairs']",
            schema="[]",
            sourceColumnNames='"src"',
            destinationColumnNames="'dst'",
            sourceType="'point'",
            destinationType="'point'",
            outputDistance="true",
            units="'kms'",
            outputCardDirection="false",
            outputDirectionDegrees="false",
        )
    )

    assert loaded.sourceColumnNames == "src"


def test_given_plain_names_when_applying_then_call_is_unchanged_from_before():
    call = GEM.apply(
        props(
            relation_name=["pairs"],
            schema="[]",
            sourceColumnNames="src",
            destinationColumnNames="dst",
            outputDistance=True,
        )
    )

    assert call == (
        "{{ prophecy_spatial.Distance(['pairs'],[],'src','dst','point','point',true,'kms',false,false) }}"
    )
