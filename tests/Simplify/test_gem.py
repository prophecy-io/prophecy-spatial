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


NOT_A_NUMBER = "Tolerance must be a number, for example 0.5."


def tolerance_diagnostics(text):
    component, context = build(Props(geom_column_name="geom_wkt", tolerance=text))
    return [d.message for d in gem.validate(context, component) if d.path == "properties.tolerance"]


@pytest.mark.parametrize("text", ["nan", "inf", "1e400", "abc"])
def test_validate_rejects_tolerance_that_is_not_a_finite_number(text):
    assert tolerance_diagnostics(text) == [NOT_A_NUMBER]


@pytest.mark.parametrize("text", ["1", "0.5", ".5", "1.", "1e-3", " 2 "])
def test_validate_accepts_tolerance_that_is_a_finite_number(text):
    assert tolerance_diagnostics(text) == []


NOT_POSITIVE = "Tolerance must be greater than 0."


@pytest.mark.parametrize("text", ["0", "-1", "-0.5"])
def test_validate_rejects_tolerance_that_is_zero_or_negative(text):
    assert tolerance_diagnostics(text) == [NOT_POSITIVE]


def test_validate_accepts_a_small_positive_tolerance():
    assert tolerance_diagnostics("0.001") == []


BAD_UNIT = "Units must be Kilometers or Miles."


def unit_diagnostics(unit):
    component, context = build(Props(geom_column_name="geom_wkt", unit=unit))
    return [d.message for d in gem.validate(context, component) if d.path == "component.properties.unit"]


@pytest.mark.parametrize("unit", ["furlongs", ""])
def test_validate_rejects_an_unknown_unit(unit):
    assert unit_diagnostics(unit) == [BAD_UNIT]


@pytest.mark.parametrize("unit", ["kms", "miles", " KM ", "Mile"])
def test_validate_accepts_known_unit_spellings(unit):
    assert unit_diagnostics(unit) == []


@pytest.mark.parametrize(
    "text, emitted",
    [("1", 1), ("0.1", 0.1), ("1e-3", 1e-3), (" 2 ", 2), (".5", 0.5), ("1.", 1.0)],
)
def test_apply_emits_tolerance_as_a_literal_jinja_can_parse(text, emitted):
    call = gem.apply(Props(relation_name=["src"], schema="[]", geom_column_name="g", tolerance=text))
    argument = jinja2.Environment().parse(call).body[0].nodes[0].args[3]
    assert argument.value == emitted
    assert type(argument.value) is type(emitted)


def test_apply_keeps_plain_tolerance_text_unchanged():
    call = gem.apply(Props(relation_name=["src"], schema="[]", geom_column_name="g", tolerance="1e-3"))
    assert ",'g',1e-3,'kms'" in call


CONNECT = "Connect an input dataset."


def with_schema(component, schema):
    port = dataclasses.replace(component.ports.inputs[0], schema=schema)
    return component.bindPorts(dataclasses.replace(component.ports, inputs=[port]))


def without_input_port(component):
    return component.bindPorts(dataclasses.replace(component.ports, inputs=[]))


def without_upstream_label(context):
    return dataclasses.replace(context, graph=SqlGraph(connections=context.graph.connections, nodes={"n0": SqlNodeMetadata(label=None)}))


UNUSABLE_INPUTS = {
    "schema_none": lambda component: with_schema(component, None),
    "schema_empty_object": lambda component: with_schema(component, "{}"),
    "no_input_port": without_input_port,
}


@pytest.fixture(params=UNUSABLE_INPUTS)
def unusable(request):
    component, context = build(Props(geom_column_name="geom_wkt"))
    return UNUSABLE_INPUTS[request.param](component), context, request.param


def test_on_change_without_usable_input_gives_empty_fields(unusable):
    component, context, case = unusable
    result = gem.onChange(context, component, component).properties
    assert result.schema == "[]"
    assert result.relation_name == ([] if case == "no_input_port" else ["src"])


def test_update_input_port_slug_without_usable_input_gives_empty_fields(unusable):
    component, context, case = unusable
    result = gem.updateInputPortSlug(component, context).properties
    assert result.schema == "[]"
    assert result.relation_name == ([] if case == "no_input_port" else ["src"])


def test_validate_without_input_port_asks_to_connect_a_dataset():
    component, context = build(Props(geom_column_name="geom_wkt"))
    assert [d.message for d in gem.validate(context, without_input_port(component))] == [CONNECT]


def test_validate_with_unconnected_input_port_asks_to_connect_a_dataset():
    component, context = build(Props(geom_column_name="geom_wkt"))
    context = dataclasses.replace(context, graph=SqlGraph(connections=[], nodes={}))
    assert [d.message for d in gem.validate(context, component)] == [CONNECT]


@pytest.mark.parametrize("schema", [None, "{}"])
def test_validate_connected_input_without_schema_yet_reports_nothing(schema):
    component, context = build(Props(geom_column_name="geom_wkt"))
    assert gem.validate(context, with_schema(component, schema)) == []


def test_validate_asks_to_connect_when_upstream_has_no_label():
    component, context = build(Props(geom_column_name="geom_wkt"))
    context = without_upstream_label(context)
    component = gem.onChange(context, component, component)
    assert component.properties.relation_name == [""]
    assert [d.message for d in gem.validate(context, component)] == [CONNECT]


def test_validate_names_the_missing_geometry_column():
    component, context = build(Props(geom_column_name="shape"))
    assert [d.message for d in gem.validate(context, component)] == [
        "Geometry column 'shape' is not in the input dataset. Select a column from the list."
    ]


def load_parameters(**arguments):
    return gem.loadProperties(
        BasicMacroProperties(
            macroName="Simplify",
            projectName="prophecy_spatial",
            parameters=[MacroParameter(name, value) for name, value in arguments.items()],
        )
    )


def test_load_defaults_a_missing_unit():
    assert load_parameters(relation_name="['src']", geom_column_name="'g'", tolerance="1").unit == "kms"


def test_load_defaults_a_missing_tolerance():
    assert load_parameters(relation_name="['src']", geom_column_name="'g'", unit="'miles'").tolerance == "1"


def test_load_with_every_argument_missing_gives_the_defaults():
    assert load_parameters() == Props()


def test_load_keeps_tolerance_text():
    assert load_parameters(tolerance="1e-3").tolerance == "1e-3"


@pytest.mark.parametrize("written, expected", [("['src']", ["src"]), ('["O\'Brien"]', ["O'Brien"])])
def test_load_decodes_relation_name_as_apply_writes_it(written, expected):
    assert load_parameters(relation_name=written).relation_name == expected


def test_apply_output_for_an_apostrophe_relation_name_loads_back():
    call = gem.apply(Props(relation_name=["O'Brien"], schema="[]", geom_column_name="g"))
    written = str(["O'Brien"])
    assert written in call
    assert load_parameters(relation_name=written).relation_name == ["O'Brien"]


def test_relation_name_with_apostrophe_survives_unload_then_load():
    props = Props(relation_name=["O'Brien"], schema="[]", geom_column_name="g")
    assert gem.loadProperties(gem.unloadProperties(props)).relation_name == ["O'Brien"]


def test_load_wraps_a_single_relation_name_in_a_list():
    assert load_parameters(relation_name="'src'").relation_name == ["src"]


def test_load_reads_a_quoted_tolerance_as_its_number_text():
    assert load_parameters(tolerance="'0.5'").tolerance == "0.5"


def test_load_keeps_an_empty_tolerance_for_validation_to_report():
    assert load_parameters(relation_name="['src']", geom_column_name="'g'", tolerance="", unit="'kms'").tolerance == ""


@pytest.mark.parametrize("raw", ["{}", "1", "None", "[1, 2]", "not a list"])
def test_load_ignores_relation_names_that_are_not_a_list_of_names(raw):
    assert load_parameters(relation_name=raw).relation_name == []
