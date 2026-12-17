import dataclasses
import json

import pytest

from spatialmatch_helpers import (
    NodePorts,
    SpatialMatch,
    make_component,
    make_context,
    props,
    schema_of,
)

SOURCE_PATH = "component.properties.source_column"
TARGET_PATH = "component.properties.target_column"
MATCH_PATH = "component.properties.match_type"
CONNECT_SOURCE = "Connect the source input to choose the source column."
CONNECT_TARGET = "Connect the target input to choose the target column."


def validate(component, context=None):
    diagnostics = SpatialMatch().validate(context or make_context(), component)
    return [(d.path, d.message) for d in diagnostics if d.path]


def valid_component(**overrides):
    values = dict(source_column="geom", target_column="shape", match_type="intersects")
    values.update(overrides)
    return make_component(props(**values), schema_of("id", "geom"), schema_of("id", "shape"))


def test_given_valid_component_when_validate_then_no_diagnostics():
    assert validate(valid_component()) == []


@pytest.mark.parametrize(
    "match_type",
    ["intersects", "contains", "within", "touches", "touches_or_intersects", "envelope"],
)
def test_given_allowed_match_type_when_validate_then_no_match_type_error(match_type):
    assert validate(valid_component(match_type=match_type)) == []


def test_given_unknown_match_type_when_validate_then_choose_from_list_error():
    assert validate(valid_component(match_type="bogus")) == [
        (MATCH_PATH, "Choose a match type from the list.")
    ]


def test_given_blank_match_type_when_validate_then_please_select_error():
    assert validate(valid_component(match_type="")) == [(MATCH_PATH, "Please select a match type")]


def test_given_source_column_missing_when_validate_then_message_names_source_input():
    component = valid_component(source_column="nope")

    assert validate(component) == [
        (SOURCE_PATH, "Source column 'nope' is not in the source input. Choose another column.")
    ]


def test_given_target_column_missing_when_validate_then_message_names_target_input():
    component = valid_component(target_column="nope")

    assert validate(component) == [
        (TARGET_PATH, "Target column 'nope' is not in the target input. Choose another column.")
    ]


def test_given_blank_columns_when_validate_then_please_select_errors():
    component = valid_component(source_column="", target_column="")

    assert validate(component) == [
        (SOURCE_PATH, "Please select a source column"),
        (TARGET_PATH, "Please select a target column"),
    ]


NO_SCHEMA = [
    pytest.param(None, id="no-schema"),
    pytest.param("{}", id="empty-schema-object"),
    pytest.param(schema_of(), id="zero-fields"),
]


@pytest.mark.parametrize("source_schema", NO_SCHEMA)
@pytest.mark.parametrize("source_column", ["geom", ""])
def test_given_source_without_columns_when_validate_then_only_connect_source_error(
    source_schema, source_column
):
    component = make_component(
        props(source_column=source_column, target_column="shape", match_type="intersects"),
        source_schema,
        schema_of("id", "shape"),
    )

    assert validate(component) == [(SOURCE_PATH, CONNECT_SOURCE)]


@pytest.mark.parametrize("target_schema", NO_SCHEMA)
@pytest.mark.parametrize("target_column", ["shape", ""])
def test_given_target_without_columns_when_validate_then_only_connect_target_error(
    target_schema, target_column
):
    component = make_component(
        props(source_column="geom", target_column=target_column, match_type="intersects"),
        schema_of("id", "geom"),
        target_schema,
    )

    assert validate(component) == [(TARGET_PATH, CONNECT_TARGET)]


@pytest.mark.parametrize(
    "labels, expected",
    [
        pytest.param((None, "regions"), [(SOURCE_PATH, CONNECT_SOURCE)], id="source-unconnected"),
        pytest.param(("points", None), [(TARGET_PATH, CONNECT_TARGET)], id="target-unconnected"),
        pytest.param(
            (None, None),
            [(SOURCE_PATH, CONNECT_SOURCE), (TARGET_PATH, CONNECT_TARGET)],
            id="both-unconnected",
        ),
    ],
)
def test_given_unconnected_input_with_schema_when_validate_then_connect_error(labels, expected):
    assert validate(valid_component(), make_context(labels)) == expected


def test_given_unconnected_input_when_validate_then_no_please_select_errors():
    component = valid_component(source_column="", target_column="")

    assert validate(component, make_context((None, None))) == [
        (SOURCE_PATH, CONNECT_SOURCE),
        (TARGET_PATH, CONNECT_TARGET),
    ]


def test_given_only_one_input_port_when_validate_then_connect_target_error_without_raising():
    component = valid_component()
    component = dataclasses.replace(component, ports=NodePorts(inputs=[component.ports.inputs[0]]))

    assert validate(component) == [(TARGET_PATH, CONNECT_TARGET)]


def test_given_no_input_ports_when_validate_then_connect_errors_without_raising():
    component = valid_component()
    component = dataclasses.replace(component, ports=NodePorts(inputs=[]))

    assert validate(component) == [(SOURCE_PATH, CONNECT_SOURCE), (TARGET_PATH, CONNECT_TARGET)]


def find_nodes(node, kind):
    if isinstance(node, dict):
        found = [node] if node.get("kind") == kind else []
        for value in node.values():
            found += find_nodes(value, kind)
        return found
    if isinstance(node, list):
        return [n for item in node for n in find_nodes(item, kind)]
    return []


def match_type_values(branch):
    select_boxes = find_nodes(branch, "Atoms.SelectBox")
    assert len(select_boxes) == 1
    return [o["value"] for o in select_boxes[0]["properties"]["options"]]


def test_given_dialog_when_rendered_then_envelope_only_outside_bigquery():
    dialog = SpatialMatch().dialog().json()
    conditions = [
        c for c in find_nodes(dialog, "Condition") if c["properties"]["test_right"] == "bigquery"
    ]

    assert len(conditions) == 1
    properties = conditions[0]["properties"]
    assert "envelope" not in match_type_values(properties["consequent"])
    assert "envelope" in match_type_values(properties["alternate"])
    assert len(match_type_values(properties["alternate"])) == 6
