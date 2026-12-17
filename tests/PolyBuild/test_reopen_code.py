import dataclasses
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "gems"))

import jinja2  # noqa: E402
from PolyBuild import PolyBuild  # noqa: E402
from prophecy.cb.sql.MacroBuilderBase import BasicMacroProperties, MacroParameter  # noqa: E402

ORDINARY_CALL = {
    "relation_name": "['tracks']",
    "buildMethod": "'SequencePolygon'",
    "longitudeColumnName": "'lon'",
    "latitudeColumnName": "'lat'",
    "groupColumnName": "'route_id'",
    "sequenceColumnName": "'seq'",
}


def saved_call(omit=(), **texts):
    merged = {**ORDINARY_CALL, **texts}
    return BasicMacroProperties(
        macroName="PolyBuild",
        projectName="prophecy_spatial",
        parameters=[MacroParameter(name, text) for name, text in merged.items() if name not in omit],
    )


def load(omit=(), **texts):
    return PolyBuild().loadProperties(saved_call(omit, **texts))


def rendered_arguments(code):
    captured = {}

    def polybuild_macro(*arguments):
        captured["arguments"] = arguments

    jinja2.Environment().from_string(code).render(prophecy_spatial={"PolyBuild": polybuild_macro})
    return captured["arguments"]


def test_given_saved_call_without_group_and_sequence_when_loaded_then_both_are_empty_and_applied_back():
    props = load(omit=("groupColumnName", "sequenceColumnName"))

    assert props.groupColumnName == ""
    assert props.sequenceColumnName == ""
    assert PolyBuild().apply(props) == (
        "{{ prophecy_spatial.PolyBuild(['tracks'],'SequencePolygon','lon','lat','','') }}"
    )


def test_given_hand_written_double_quoted_strings_when_loaded_then_quotes_are_removed():
    props = load(longitudeColumnName='"lon"', latitudeColumnName='"lat"', buildMethod='"SequencePolygon"')

    assert props.longitudeColumnName == "lon"
    assert props.latitudeColumnName == "lat"
    assert props.buildMethod == "SequencePolygon"


def test_given_column_with_quote_or_backslash_when_applied_then_dbt_sees_it_and_it_reloads_exactly():
    for name in ["it's lon", "a\\b", "it's\\"]:
        props = dataclasses.replace(load(), longitudeColumnName=name)

        code = PolyBuild().apply(props)

        assert rendered_arguments(code)[2] == name
        column_text = code.split(",")[2]
        assert load(longitudeColumnName=column_text).longitudeColumnName == name


def test_given_relation_name_with_apostrophe_when_applied_then_loaded_then_it_is_unchanged():
    props = dataclasses.replace(load(), relation_name=["it's tracks", "b"])

    code = PolyBuild().apply(props)

    assert rendered_arguments(code)[0] == ["it's tracks", "b"]
    relation_text = code[code.index("PolyBuild(") + len("PolyBuild("): code.index(",'SequencePolygon'")]
    assert load(relation_name=relation_text).relation_name == ["it's tracks", "b"]


def test_given_properties_when_unloaded_then_loaded_then_they_are_unchanged():
    props = dataclasses.replace(
        load(), relation_name=["it's", "b"], longitudeColumnName="it's lon", groupColumnName="a\\b"
    )

    assert PolyBuild().loadProperties(PolyBuild().unloadProperties(props)) == props


def test_given_ordinary_saved_call_when_loaded_then_applied_then_same_call_is_generated():
    assert PolyBuild().apply(load()) == (
        "{{ prophecy_spatial.PolyBuild(['tracks'],'SequencePolygon','lon','lat','route_id','seq') }}"
    )


def test_given_saved_call_without_relation_name_when_loaded_then_relation_list_is_empty():
    assert load(omit=("relation_name",)).relation_name == []
