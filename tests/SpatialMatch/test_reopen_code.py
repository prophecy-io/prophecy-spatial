import ast

import jinja2
import pytest
from prophecy.cb.sql.MacroBuilderBase import BasicMacroProperties, MacroParameter

from spatialmatch_helpers import SpatialMatch, props

OLD_CALL = {
    "relation_name": "['pts', 'polys']",
    "schemas": "[['id', 'geom'], ['id', 'geom', 'name']]",
    "source_column": "'geom'",
    "target_column": "'geom'",
    "match_type": "'intersects'",
}
OLD_CODE = (
    "{{ prophecy_spatial.SpatialMatch(['pts', 'polys'],[['id', 'geom'], ['id', 'geom', 'name']],"
    "'geom','geom','intersects') }}"
)


def saved_call(**texts):
    merged = {**OLD_CALL, **texts}
    return BasicMacroProperties(
        macroName="SpatialMatch",
        projectName="prophecy_spatial",
        parameters=[MacroParameter(name, text) for name, text in merged.items()],
    )


def load(**texts):
    return SpatialMatch().loadProperties(saved_call(**texts))


ARGUMENT_NAMES = ["relation_name", "schemas", "source_column", "target_column", "match_type"]


def argument_texts(code):
    arguments = "f(" + code[code.index("SpatialMatch(") + len("SpatialMatch("): code.rindex(")")] + ")"
    return [ast.get_source_segment(arguments, arg) for arg in ast.parse(arguments, mode="eval").body.args]


def reload(code):
    return load(**dict(zip(ARGUMENT_NAMES, argument_texts(code))))


def rendered_arguments(code):
    captured = {}

    def spatial_match_macro(relation_name, schemas, source_column, target_column, match_type):
        captured.update(
            relation_name=relation_name,
            schemas=schemas,
            source_column=source_column,
            target_column=target_column,
            match_type=match_type,
        )

    jinja2.Environment().from_string(code).render(
        prophecy_spatial={"SpatialMatch": spatial_match_macro}
    )
    return captured


def test_given_old_style_call_when_loaded_then_applied_back_the_code_is_byte_identical():
    loaded = load()

    assert loaded == props(
        relation_name=["pts", "polys"],
        schemas=[["id", "geom"], ["id", "geom", "name"]],
        source_column="geom",
        target_column="geom",
        match_type="intersects",
    )
    assert SpatialMatch().apply(loaded) == OLD_CODE


@pytest.mark.parametrize("column", ["O'Brien", 'a"b', "a\\b", "it's\\"], ids=repr)
def test_given_schema_column_with_quote_or_backslash_when_applied_then_loaded_it_is_unchanged(column):
    original = props(
        relation_name=["pts", "polys"],
        schemas=[["id", column], ["id", "geom"]],
        source_column="geom",
        target_column="geom",
        match_type="intersects",
    )
    code = SpatialMatch().apply(original)

    assert reload(code) == original
    assert rendered_arguments(code)["schemas"] == original.schemas


@pytest.mark.parametrize("column", ["o'geom", "o\\geom", 'o"geom'], ids=repr)
def test_given_geometry_column_with_quote_when_applied_then_jinja_parses_and_it_loads_back(column):
    original = props(
        relation_name=["pts", "polys"],
        schemas=[["id", "geom"], ["id", "geom"]],
        source_column=column,
        target_column="geom",
        match_type="intersects",
    )

    code = SpatialMatch().apply(original)

    assert rendered_arguments(code)["source_column"] == column
    assert reload(code) == original


def test_given_double_quoted_hand_written_call_when_loaded_then_values_have_no_quotes():
    loaded = load(
        relation_name='["pts", "polys"]',
        schemas='[["id", "geom"], ["id", "geom", "name"]]',
        source_column='"geom"',
        target_column='"geom"',
        match_type='"intersects"',
    )

    assert loaded == load()


def test_given_missing_parameters_when_loaded_then_defaults_are_used():
    loaded = SpatialMatch().loadProperties(
        BasicMacroProperties(macroName="SpatialMatch", projectName="prophecy_spatial", parameters=[])
    )

    assert loaded == props()


def test_given_properties_when_unloaded_then_loaded_they_are_unchanged():
    original = props(
        relation_name=["pts", "polys"],
        schemas=[["id", "geom"], ["id", "geom", "name"]],
        source_column="geom",
        target_column="geom",
        match_type="intersects",
    )

    unloaded = SpatialMatch().unloadProperties(original)

    assert SpatialMatch().loadProperties(unloaded) == original
