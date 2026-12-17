import dataclasses
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "gems"))

import jinja2  # noqa: E402
from Buffer import Buffer  # noqa: E402
from prophecy.cb.sql.MacroBuilderBase import BasicMacroProperties, MacroParameter  # noqa: E402

ORDINARY_CALL = {
    "relation_name": "['roads']",
    "schema": "[]",
    "geometryColumnName": "'geom_wkt'",
    "distance": "2",
    "unit": "'miles'",
}


def saved_call(**texts):
    return BasicMacroProperties(
        macroName="Buffer",
        projectName="prophecy_spatial",
        parameters=[MacroParameter(name, text) for name, text in {**ORDINARY_CALL, **texts}.items()],
    )


def argument_texts(call_code):
    return call_code[call_code.index("Buffer(") + len("Buffer("): call_code.rindex(")")]



def load(**texts):
    return Buffer().loadProperties(saved_call(**texts))


def apply_arguments(props):
    return argument_texts(Buffer().apply(props))


def test_given_saved_fractional_distance_when_loaded_then_distance_is_float_and_applied_back():
    props = load(distance="0.5")

    assert props.distance == 0.5
    assert ",0.5," in apply_arguments(props)


def test_given_saved_integer_distance_when_loaded_then_distance_is_int_and_applied_unchanged():
    props = load(distance="2")

    assert props.distance == 2 and isinstance(props.distance, int)
    assert ",2," in apply_arguments(props)


def rendered_column(code):
    captured = {}

    def buffer_macro(relation_name, schema, geometry_column, distance, unit):
        captured["column"] = geometry_column

    jinja2.Environment().from_string(code).render(prophecy_spatial={"Buffer": buffer_macro})
    return captured["column"]


def test_given_column_with_quote_or_backslash_when_applied_then_dbt_sees_it_and_it_reloads_exactly():
    for name in ["it's", "a\\b", "it's\\"]:
        props = dataclasses.replace(load(), geometryColumnName=name)

        code = Buffer().apply(props)

        assert rendered_column(code) == name
        column_text = code.split(",")[-3]
        assert load(geometryColumnName=column_text).geometryColumnName == name


def test_given_hand_written_double_quoted_strings_when_loaded_then_quotes_are_removed():
    props = load(geometryColumnName='"geom_wkt"', unit='"kms"')

    assert props.geometryColumnName == "geom_wkt"
    assert props.unit == "kms"


def test_given_properties_when_unloaded_then_loaded_then_they_are_unchanged():
    props = dataclasses.replace(load(), geometryColumnName="geom_wkt", distance=3, unit="kms")

    assert Buffer().loadProperties(Buffer().unloadProperties(props)) == props


def test_given_ordinary_saved_call_when_loaded_then_applied_then_same_arguments_are_generated():
    props = load()

    assert apply_arguments(props) == "['roads'],[],'geom_wkt',2,'miles'"
