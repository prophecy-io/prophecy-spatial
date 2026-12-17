import dataclasses
import json

import jinja2
import pytest

from prophecy.cb.sql.Component import BasicMacroProperties, Component, MacroParameter, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import DBTMacroType, MacroDefFromSqlSource, NodeConnection, SqlContext, SqlGraph

from gems.Simplify import Simplify, jinja_string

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


def apply_for(column):
    return gem.apply(Props(relation_name=["src"], schema="[]", geom_column_name=column))


def load(geom_column_name, unit="'kms'"):
    return gem.loadProperties(
        BasicMacroProperties(
            macroName="Simplify",
            projectName="prophecy_spatial",
            parameters=[
                MacroParameter("relation_name", "['src']"),
                MacroParameter("schema", "[]"),
                MacroParameter("geom_column_name", geom_column_name),
                MacroParameter("tolerance", "1"),
                MacroParameter("unit", unit),
            ],
        )
    )


def test_apply_escapes_single_quote_in_column():
    call = apply_for("o'geom")
    jinja2.Environment().parse(call)
    assert "'o\\'geom'" in call


def test_apply_escapes_backslash_in_column():
    call = apply_for("a\\b")
    jinja2.Environment().parse(call)
    assert "'a\\\\b'" in call


def test_load_decodes_escaped_single_quote():
    assert load("'o\\'geom'").geom_column_name == "o'geom"


def test_load_decodes_escaped_backslash():
    assert load("'a\\\\b'").geom_column_name == "a\\b"


def test_load_accepts_double_quoted_arguments():
    props = load('"geom_wkt"', '"kms"')
    assert props.geom_column_name == "geom_wkt"
    assert props.unit == "kms"


@pytest.mark.parametrize("column", ["it's", "a\\b", "a\\nb", "tab\there", "caf\u00e9"])
def test_written_column_reads_back_the_same_in_jinja_and_on_reopen(column):
    written = jinja_string(column)
    assert jinja2.Environment().from_string("{{ " + written + " }}").render() == column
    assert load(written).geom_column_name == column
