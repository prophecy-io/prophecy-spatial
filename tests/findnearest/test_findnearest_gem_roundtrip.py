import jinja2
import pytest

from gems.FindNearest import FindNearest
from prophecy.cb.sql.MacroBuilderBase import BasicMacroProperties, MacroParameter

Props = FindNearest.FindNearestProperties
SCHEMA = '[{"name": "id", "dataType": "string"}]'


def make_props(**overrides):
    values = dict(
        relation_name=["src", "tgt"],
        source_schema=SCHEMA,
        target_schema=SCHEMA,
        sourceColumnName="geom",
        destinationColumnName="geom2",
        sourceType="point",
        targetType="point",
        nearestPoints=3,
        maxDistance=50,
        units="kms",
        ignoreZeroDistance=True,
    )
    values.update(overrides)
    return Props(**values)


CANONICAL_CALL = (
    "{{ prophecy_spatial.FindNearest(['src', 'tgt'],"
    + SCHEMA + "," + SCHEMA
    + ",'geom','geom2','point','point',3,50,'kms',true) }}"
)

CANONICAL_ARGS = {
    "relation_name": "['src', 'tgt']",
    "source_schema": SCHEMA,
    "target_schema": SCHEMA,
    "sourceColumnName": "'geom'",
    "destinationColumnName": "'geom2'",
    "sourceType": "'point'",
    "targetType": "'point'",
    "nearestPoints": "3",
    "maxDistance": "50",
    "units": "'kms'",
    "ignoreZeroDistance": "true",
}


def load(**overrides):
    args = {**CANONICAL_ARGS, **overrides}
    parameters = [MacroParameter(k, v) for k, v in args.items() if v is not None]
    gem = FindNearest()
    return gem.loadProperties(
        BasicMacroProperties(macroName="FindNearest", projectName="prophecy_spatial", parameters=parameters)
    )


def evaluated_args(call_text):
    out = {}
    template = jinja2.Environment().from_string(
        "{% set _ = " + call_text[len("{{ "):-len(" }}")].replace("prophecy_spatial.FindNearest", "capture") + " %}"
    )
    template.render(capture=lambda *args: out.setdefault("args", args) or "")
    return out["args"]


def test_canonical_call_loads_to_expected_properties():
    assert load() == make_props()


def test_apply_output_is_byte_identical_to_today():
    assert FindNearest().apply(make_props()) == CANONICAL_CALL


def test_omitted_units_and_ignore_zero_distance_use_defaults():
    props = load(units=None, ignoreZeroDistance=None)
    assert props.units == "kms"
    assert props.ignoreZeroDistance is False


def test_fractional_max_distance_loads_and_applies():
    props = load(maxDistance="2.5")
    assert props.maxDistance == 2.5
    assert ",3,2.5,'kms'," in FindNearest().apply(props)


def test_whole_max_distance_applies_without_decimal():
    assert ",3,50,'kms'," in FindNearest().apply(make_props(maxDistance=50.0))
    assert load(maxDistance="50").maxDistance == 50


def test_double_quoted_strings_load_without_quotes():
    props = load(
        sourceColumnName='"geom"',
        units='"kms"',
        relation_name='["src", "tgt"]',
    )
    assert props == make_props()


@pytest.mark.parametrize(
    "overrides",
    [
        {"sourceColumnName": "o'brien"},
        {"relation_name": ["bob's pts", "tgt"]},
        {"sourceColumnName": "back\\slash", "destinationColumnName": "a'b\\'c"},
    ],
)
def test_special_characters_survive_apply_and_unload_load(overrides):
    props = make_props(**overrides)
    gem = FindNearest()
    args = evaluated_args(gem.apply(props))
    assert list(args[0]) == props.relation_name
    assert args[3] == props.sourceColumnName
    assert args[4] == props.destinationColumnName
    assert gem.loadProperties(gem.unloadProperties(props)) == props
