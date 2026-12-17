import dataclasses
import json

import pytest

from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import DBTMacroType, MacroDefFromSqlSource, NodeConnection, SqlContext, SqlGraph

from gems.HeatMap import HeatMap

gem = HeatMap()
Props = HeatMap.HeatMapProperties

MACRO = MacroDefFromSqlSource(
    name="HeatMap",
    macroType=DBTMacroType.Macro,
    definition="",
    parameters=[],
    staleState="None",
    macroDependencies=[],
    description=None,
)

CONNECT_INPUT = "Please connect an input to this gem."


def schema_json(heat_type="Double", heat_name="heat"):
    return json.dumps(
        {
            "fields": [
                {"name": "lon", "dataType": {"type": "Double"}},
                {"name": "lat", "dataType": {"type": "Double"}},
                {"name": heat_name, "dataType": {"type": heat_type}},
            ]
        }
    )


def valid_props(**overrides):
    values = dict(
        relation_name=["src"],
        longitudeColumnName="lon",
        latitudeColumnName="lat",
        heatColumnName="heat",
    )
    values.update(overrides)
    return Props(**values)


def build(props, schema=None, inputs=True):
    schema = schema_json() if schema is None else schema
    ports = [NodePort(id="in0", slug="in0", schema=schema)] if inputs else []
    component = Component(
        id="c1",
        component="HeatMap",
        metadata=SqlNodeMetadata(label="H"),
        ports=NodePorts(inputs=ports, outputs=[]),
        properties=props,
    )
    context = SqlContext(
        graph=SqlGraph(
            connections=[NodeConnection(id="k", source="n0", sourcePort="out0", target="c1", targetPort="in0")],
            nodes={"n0": SqlNodeMetadata(label="src")},
        ),
        projectName="prophecy_spatial",
        projectMacros=[MACRO],
        dependencyProjectMacros={},
    )
    return component, context


def validate(props, **kwargs):
    component, context = build(props, **kwargs)
    return [(d.path, d.message) for d in gem.validate(context, component)]


def test_given_fully_valid_config_when_validated_then_no_diagnostics():
    assert validate(valid_props()) == []


def test_given_heat_column_renamed_upstream_when_validated_then_one_heat_diagnostic():
    component, context = build(valid_props())
    assert gem.validate(context, component) == []
    renamed = schema_json(heat_name="intensity")
    component = dataclasses.replace(
        component,
        ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema=renamed)], outputs=[]),
    )
    diagnostics = [(d.path, d.message) for d in gem.validate(context, component)]
    assert len(diagnostics) == 1
    path, message = diagnostics[0]
    assert path == "component.properties.heatColumnName"
    assert "heat column" in message and "heat" in message
    assert "latitude" not in message


@pytest.mark.parametrize("schema", [None, {}, "{}", json.dumps({"name": "x"})])
def test_given_missing_input_schema_when_validated_then_only_connect_input_and_empty_column_errors(schema):
    component, context = build(valid_props(longitudeColumnName="", latitudeColumnName=""), schema=schema)
    # schema=None above falls back to the default schema, so build the port explicitly
    component = dataclasses.replace(
        component,
        ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema=schema)], outputs=[]),
    )
    result = [(d.path, d.message) for d in gem.validate(context, component)]
    assert ("component.ports.inputs", CONNECT_INPUT) in result
    assert ("component.properties.longitudeColumnName", "Please select the longitude column") in result
    assert ("component.properties.latitudeColumnName", "Please select the latitude column") in result
    assert len(result) == 3


def test_given_no_input_port_when_validated_then_single_connect_input_error():
    result = validate(valid_props(relation_name=[]), inputs=False)
    assert result == [("component.ports.inputs", CONNECT_INPUT)]


@pytest.mark.parametrize("relation_name", [[], [""], ["src", ""], ["  "]])
def test_given_input_not_connected_when_validated_then_connect_input_reported_once(relation_name):
    result = validate(valid_props(relation_name=relation_name), schema="{}")
    assert result == [("component.ports.inputs", CONNECT_INPUT)]


@pytest.mark.parametrize("relation_name", [[], [""]])
def test_given_connected_input_before_relation_name_is_filled_when_validated_then_no_diagnostics(relation_name):
    assert validate(valid_props(relation_name=relation_name)) == []


@pytest.mark.parametrize("value", [float("inf"), float("nan")])
def test_given_non_finite_resolution_when_validated_then_error_not_exception(value):
    assert validate(valid_props(resolution=value)) == [
        ("component.properties.resolution", "Resolution must be a whole number from 0 to 15.")
    ]


@pytest.mark.parametrize("blank", ["", "   "])
def test_given_blank_longitude_when_validated_then_select_longitude_message(blank):
    assert validate(valid_props(longitudeColumnName=blank)) == [
        ("component.properties.longitudeColumnName", "Please select the longitude column")
    ]


@pytest.mark.parametrize("blank", ["", "   "])
def test_given_blank_latitude_when_validated_then_select_latitude_message(blank):
    assert validate(valid_props(latitudeColumnName=blank)) == [
        ("component.properties.latitudeColumnName", "Please select the latitude column")
    ]


@pytest.mark.parametrize("resolution", [None, -1, 16])
def test_given_resolution_out_of_range_when_validated_then_error(resolution):
    assert validate(valid_props(resolution=resolution)) == [
        ("component.properties.resolution", "Resolution must be a whole number from 0 to 15.")
    ]


@pytest.mark.parametrize("resolution", [0, 15])
def test_given_resolution_on_boundary_when_validated_then_no_diagnostics(resolution):
    assert validate(valid_props(resolution=resolution)) == []


@pytest.mark.parametrize("grid_distance", [None, -1])
def test_given_invalid_grid_distance_when_validated_then_error(grid_distance):
    assert validate(valid_props(gridDistance=grid_distance)) == [
        ("component.properties.gridDistance", "Grid distance must be a whole number, 0 or more.")
    ]


def test_given_grid_distance_zero_when_validated_then_no_diagnostics():
    assert validate(valid_props(gridDistance=0)) == []


@pytest.mark.parametrize("heat_type", ["long", "short", "byte", "real", "Long", "INT"])
def test_given_numeric_heat_type_when_validated_then_no_diagnostics(heat_type):
    assert validate(valid_props(), schema=schema_json(heat_type=heat_type)) == []


@pytest.mark.parametrize("heat_type", ["string", "boolean", "date"])
def test_given_non_numeric_heat_type_when_validated_then_not_numeric_error(heat_type):
    assert validate(valid_props(), schema=schema_json(heat_type=heat_type)) == [
        ("component.properties.heatColumnName", f"Selected heat column is of type '{heat_type}', which is not numeric.")
    ]


def test_given_whole_number_stored_as_float_when_validated_then_no_diagnostics():
    assert validate(valid_props(resolution=8.0, gridDistance=2.0)) == []


def test_given_fractional_resolution_when_validated_then_error():
    assert validate(valid_props(resolution=8.5)) == [
        ("component.properties.resolution", "Resolution must be a whole number from 0 to 15.")
    ]


def test_given_column_name_with_leading_space_in_schema_when_selected_then_no_diagnostics():
    schema = json.dumps(
        {
            "fields": [
                {"name": " lon", "dataType": {"type": "Double"}},
                {"name": "lat", "dataType": {"type": "Double"}},
            ]
        }
    )
    assert validate(valid_props(longitudeColumnName=" lon", heatColumnName=""), schema=schema) == []
