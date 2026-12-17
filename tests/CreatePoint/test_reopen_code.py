import json

import jinja2
import pytest
from createpoint_helpers import point, props
from CreatePoint import CreatePoint
from prophecy.cb.sql.MacroBuilderBase import BasicMacroProperties, MacroParameter

SCHEMA = '[{"name": "lon", "dataType": "double"}]'


def saved_call(relation="'src'", match_fields='[["lon", "lat", "pt"]]', schema=SCHEMA):
    return BasicMacroProperties(
        macroName="CreatePoint",
        projectName="prophecy_spatial",
        parameters=[
            MacroParameter("relation", relation),
            MacroParameter("matchFields", match_fields),
            MacroParameter("schema", schema),
        ],
    )


def argument_texts(code):
    inner = code[code.index("CreatePoint(") + len("CreatePoint("): code.rindex(")")]
    relation_end = inner.index("',") + 1
    schema_start = inner.index(",[{") if ",[{" in inner else inner.rindex(",[")
    return inner[:relation_end], inner[relation_end + 1: schema_start], inner[schema_start + 1:]


def rendered_call(code):
    captured = {}

    def create_point(relation, match_fields, schema):
        captured.update(relation=relation, match_fields=match_fields, schema=schema)

    jinja2.Environment().from_string(code).render(prophecy_spatial={"CreatePoint": create_point})
    return captured


def reopened(properties):
    code = CreatePoint().apply(properties)
    relation, match_fields, schema = argument_texts(code)
    return code, CreatePoint().loadProperties(saved_call(relation, match_fields, schema))


@pytest.mark.parametrize("target", ["driver's_pt", 'a"b', "a\\b", "pünkt"])
def test_given_target_name_with_special_characters_when_reopened_then_dbt_sees_exact_name_and_it_is_unchanged(target):
    original = props(point("lon", "lat", target), relation_name=["src"], schema=SCHEMA)

    code, loaded = reopened(original)

    assert rendered_call(code)["match_fields"] == [["lon", "lat", target]]
    assert loaded.addFields == original.addFields
    assert CreatePoint().apply(loaded) == code


def test_given_emoji_target_name_when_applied_then_dbt_sees_exact_name_and_it_reloads():
    target = "pt\U0001F600"
    original = props(point("lon", "lat", target), relation_name=["src"], schema=SCHEMA)

    code, loaded = reopened(original)

    assert rendered_call(code)["match_fields"] == [["lon", "lat", target]]
    assert loaded.addFields[0].targetColumnName == target


def test_given_emoji_target_name_when_unloaded_then_match_fields_keep_the_emoji_and_reload():
    target = "pt\U0001F600"
    original = props(point("lon", "lat", target), relation_name=["src"], schema=SCHEMA)

    parameters = {p.name: p.value for p in CreatePoint().unloadProperties(original).parameters}

    assert target in parameters["matchFields"]
    assert json.loads(parameters["matchFields"]) == [["lon", "lat", target]]


@pytest.mark.parametrize(
    "match_fields",
    [
        '[["lon", "lat", "pt"]]',
        "[['lon', 'lat', 'pt']]",
        "[{'longitudeColumnName': 'lon', 'latitudeColumnName': 'lat', 'targetColumnName': 'pt'}]",
    ],
)
def test_given_accepted_match_fields_form_when_loaded_then_point_is_restored(match_fields):
    loaded = CreatePoint().loadProperties(saved_call(match_fields=match_fields))

    assert loaded.addFields == [point("lon", "lat", "pt")]


@pytest.mark.parametrize("relation", ["'src'", "src", "['src']", '["src"]'])
def test_given_accepted_relation_form_when_loaded_then_relation_name_is_src(relation):
    loaded = CreatePoint().loadProperties(saved_call(relation=relation))

    assert loaded.relation_name == ["src"]


def test_given_hand_written_json_with_null_when_loaded_then_null_becomes_empty_name():
    loaded = CreatePoint().loadProperties(saved_call(match_fields='[["lon", "lat", null]]'))

    assert loaded.addFields == [point("lon", "lat", "")]


def test_given_unparseable_relation_with_commas_when_loaded_then_it_is_split_on_commas():
    loaded = CreatePoint().loadProperties(saved_call(relation="a,b"))

    assert loaded.relation_name == ["a", "b"]


def test_given_unparseable_match_fields_when_loaded_then_no_points_are_restored():
    loaded = CreatePoint().loadProperties(saved_call(match_fields="[[unterminated"))

    assert loaded.addFields == []


def test_given_unloaded_properties_when_loaded_then_relation_and_points_are_the_same():
    original = props(point("lon", "lat", "pt"), point("a", "b", "driver's"), relation_name=["src"], schema=SCHEMA)

    loaded = CreatePoint().loadProperties(CreatePoint().unloadProperties(original))

    assert loaded.relation_name == ["src"]
    assert loaded.addFields == original.addFields


def test_given_unloaded_properties_when_inspected_then_relation_is_quoted_like_apply():
    original = props(point("lon", "lat", "pt"), relation_name=["src"], schema=SCHEMA)

    parameters = {p.name: p.value for p in CreatePoint().unloadProperties(original).parameters}

    assert parameters["relation"] == "'src'"
