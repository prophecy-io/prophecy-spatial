import dataclasses
import json

from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import DBTMacroType, MacroDefFromSqlSource, NodeConnection, SqlContext, SqlGraph

from gems.Simplify import Simplify

gem = Simplify()
Props = Simplify.SimplifyProperties

MACRO = MacroDefFromSqlSource(
    name="Simplify",
    macroType=DBTMacroType.Macro,
    definition="",
    parameters=[],
    staleState="None",
    macroDependencies=[],
    description=None,
)

SCHEMA = json.dumps(
    {
        "fields": [
            {"name": "id", "dataType": {"type": "string"}},
            {"name": "geom_wkt", "dataType": {"type": "string"}},
        ]
    }
)


def build(props):
    component = Component(
        id="c1",
        component="Simplify",
        metadata=SqlNodeMetadata(label="S"),
        ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema=SCHEMA)], outputs=[]),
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


def test_on_change_fills_relation_name_and_schema():
    component, context = build(Props(geom_column_name="geom_wkt"))
    fields = json.dumps([{"name": "id", "dataType": "string"}, {"name": "geom_wkt", "dataType": "string"}])
    expected = dataclasses.replace(component.properties, schema=fields, relation_name=["src"])
    assert gem.onChange(context, component, component).properties == expected


def test_apply_emits_macro_call():
    component, context = build(Props(geom_column_name="geom_wkt"))
    props = gem.onChange(context, component, component).properties
    assert gem.apply(props) == (
        "{{ prophecy_spatial.Simplify(['src'],"
        '[{"name": "id", "dataType": "string"}, {"name": "geom_wkt", "dataType": "string"}],'
        "'geom_wkt',1,'kms') }}"
    )


def test_valid_setup_has_no_diagnostics():
    component, context = build(Props(geom_column_name="geom_wkt"))
    assert gem.validate(context, component) == []


def ports_settings(node):
    if isinstance(node, dict):
        found = [node["allowInputAddOrDelete"]] if "allowInputAddOrDelete" in node else []
        return found + [v for child in node.values() for v in ports_settings(child)]
    if isinstance(node, list):
        return [v for child in node for v in ports_settings(child)]
    return []


def test_dialog_does_not_allow_adding_or_deleting_inputs():
    assert ports_settings(gem.dialog().json()) == [False]
