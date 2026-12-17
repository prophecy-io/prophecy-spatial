import dataclasses
import json

import pytest
from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import DBTMacroType, MacroDefFromSqlSource, NodeConnection, SqlContext, SqlGraph
from prophecy.cb.server.base.ComponentBuilderBase import SeverityLevelEnum

from gems.FindNearest import FindNearest

gem = FindNearest()
Props = FindNearest.FindNearestProperties

MACRO = MacroDefFromSqlSource(
    name="FindNearest",
    macroType=DBTMacroType.Macro,
    definition="",
    parameters=[],
    staleState="None",
    macroDependencies=[],
    description=None,
)

CONNECT = "Connect both the source and the target input."


def schema(cols):
    return json.dumps({"fields": [{"name": c, "dataType": {"type": "string"}} for c in cols]})


def build(props, source, target, labels=("src", "tgt")):
    inputs = [NodePort(id=f"in{i}", slug=f"in{i}", schema=s) for i, s in enumerate([source, target])]
    nodes = {f"n{i}": SqlNodeMetadata(label=label) for i, label in enumerate(labels)}
    connections = [
        NodeConnection(id=f"c{i}", source=f"n{i}", sourcePort="out0", target="c1", targetPort=f"in{i}")
        for i in range(2)
    ]
    component = Component(
        id="c1",
        component="FindNearest",
        metadata=SqlNodeMetadata(label="FN"),
        ports=NodePorts(inputs=inputs, outputs=[]),
        properties=props,
    )
    context = SqlContext(
        graph=SqlGraph(connections=connections, nodes=nodes),
        projectName="prophecy_spatial",
        projectMacros=[MACRO],
        dependencyProjectMacros={},
    )
    return component, context


def good_props(**overrides):
    return Props(sourceColumnName="geom", destinationColumnName="geom", **overrides)


def diagnostics(props, source=None, target=None, labels=("src", "tgt")):
    source = schema(["id", "geom"]) if source is None else source
    target = schema(["id", "geom"]) if target is None else target
    component, context = build(props, source, target, labels)
    return gem.validate(context, component)


def errors(found):
    return [(d.path, d.message) for d in found if d.severity == SeverityLevelEnum.Error]


def warnings(found):
    return [(d.path, d.message) for d in found if d.severity == SeverityLevelEnum.Warning]


def test_valid_setup_has_no_diagnostics():
    assert diagnostics(good_props()) == []


def test_on_change_fills_schemas_and_relation_names():
    component, context = build(good_props(), schema(["id", "geom"]), schema(["id", "geom"]))
    fields = json.dumps([{"name": "id", "dataType": "string"}, {"name": "geom", "dataType": "string"}])
    expected = dataclasses.replace(
        component.properties, source_schema=fields, target_schema=fields, relation_name=["src", "tgt"]
    )
    assert gem.onChange(context, component, component).properties == expected
    assert gem.updateInputPortSlug(component, context).properties == expected


@pytest.mark.parametrize("missing", [None, "", "{}"])
@pytest.mark.parametrize("side", [0, 1])
def test_missing_input_schema_does_not_raise(missing, side):
    schemas = [schema(["id", "geom"]), schema(["id", "geom"])]
    schemas[side] = missing
    component, context = build(good_props(), *schemas)
    for result in (gem.onChange(context, component, component), gem.updateInputPortSlug(component, context)):
        props = result.properties
        assert [props.source_schema, props.target_schema][side] == "[]"
    found = gem.validate(context, component)
    assert (("component.ports.inputs", CONNECT)) in errors(found)


def test_column_match_is_case_insensitive():
    found = diagnostics(Props(sourceColumnName="GEOM", destinationColumnName="Geom"))
    assert errors(found) == []


def test_empty_column_messages():
    found = diagnostics(Props(sourceColumnName="", destinationColumnName=""))
    messages = [m for _, m in errors(found)]
    assert "Choose a source centroid column." in messages
    assert "Choose a target centroid column." in messages


def test_missing_column_messages():
    found = diagnostics(Props(sourceColumnName="x", destinationColumnName="y"))
    messages = [m for _, m in errors(found)]
    assert "Source centroid column 'x' is not in the source input." in messages
    assert "Target centroid column 'y' is not in the target input." in messages


def test_unnamed_upstream_is_an_error():
    found = diagnostics(good_props(), labels=("src", ""))
    assert [p for p, _ in errors(found)] == ["component.ports.inputs"]
    assert "name" in errors(found)[0][1]


def test_duplicate_output_column_on_source_side():
    found = diagnostics(good_props(), source=schema(["source_id", "id", "geom"]))
    assert [m for _, m in errors(found) if "source_id" in m]
    assert not [m for _, m in errors(found) if "target_" in m]


def test_duplicate_output_column_on_target_side():
    found = diagnostics(good_props(), target=schema(["target_id", "id", "geom"]))
    assert [m for _, m in errors(found) if "target_id" in m]


@pytest.mark.parametrize(
    "overrides",
    [{"nearestPoints": 0}, {"maxDistance": -5}, {"units": "yards"}],
)
def test_range_and_unit_problems_are_warnings(overrides):
    found = diagnostics(good_props(**overrides))
    assert errors(found) == []
    assert len(warnings(found)) == 1


def test_warning_wording():
    assert "the result will be empty" in warnings(diagnostics(good_props(nearestPoints=0)))[0][1]
    assert "the result will be empty" in warnings(diagnostics(good_props(maxDistance=-1)))[0][1]
