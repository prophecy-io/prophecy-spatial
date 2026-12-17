import jinja2
import pytest

from prophecy.cb.sql.Component import BasicMacroProperties, MacroParameter

from gems.HeatMap import HeatMap

gem = HeatMap()
Props = HeatMap.HeatMapProperties


def macro_properties(**arguments):
    return BasicMacroProperties(
        macroName="HeatMap",
        projectName="prophecy_spatial",
        parameters=[MacroParameter(name, text) for name, text in arguments.items()],
    )


def reopen(**arguments):
    props = gem.loadProperties(macro_properties(**arguments))
    return props, gem.apply(props)


def test_given_call_without_heat_and_decay_when_loaded_then_macro_defaults_are_used():
    props, call = reopen(
        relation_name="['src']", longitudeColumnName="'lon'", latitudeColumnName="'lat'", resolution="8", gridDistance="2"
    )
    assert props == Props(
        relation_name=["src"], longitudeColumnName="lon", latitudeColumnName="lat",
        heatColumnName="", decayType="constant", resolution=8, gridDistance=2,
    )
    assert call == "{{ prophecy_spatial.HeatMap(['src'],'lon','lat',8,2,'','constant') }}"


def test_given_call_with_only_heat_column_when_loaded_then_decay_defaults_to_constant():
    props, _ = reopen(
        relation_name="['src']", longitudeColumnName="'lon'", latitudeColumnName="'lat'",
        resolution="8", gridDistance="2", heatColumnName="'weight'",
    )
    assert (props.heatColumnName, props.decayType) == ("weight", "constant")


def test_given_call_with_only_named_decay_type_when_loaded_then_heat_column_is_empty():
    props, _ = reopen(
        relation_name="['src']", longitudeColumnName="'lon'", latitudeColumnName="'lat'",
        resolution="8", gridDistance="2", decayType="'exp'",
    )
    assert (props.heatColumnName, props.decayType) == ("", "exp")


def test_given_double_quoted_arguments_when_loaded_then_quotes_are_removed():
    props, call = reopen(
        relation_name='["src"]', longitudeColumnName='"lon"', latitudeColumnName='"lat"',
        resolution="8", gridDistance="2", heatColumnName='"weight"', decayType='"exp"',
    )
    assert (props.longitudeColumnName, props.latitudeColumnName) == ("lon", "lat")
    assert (props.heatColumnName, props.decayType) == ("weight", "exp")
    assert call == "{{ prophecy_spatial.HeatMap(['src'],'lon','lat',8,2,'weight','exp') }}"


def longitude_seen_by_macro(call):
    stand_in = {"HeatMap": lambda relation, longitude, *rest: longitude}
    return jinja2.Environment().from_string(call).render(prophecy_spatial=stand_in)


def test_given_column_with_apostrophe_when_applied_then_macro_receives_exact_name():
    call = gem.apply(Props(relation_name=["src"], longitudeColumnName="it's", latitudeColumnName="lat"))

    assert "'it\\'s'" in call
    assert longitude_seen_by_macro(call) == "it's"


def test_given_escaped_apostrophe_in_call_when_loaded_then_name_is_decoded():
    props, _ = reopen(
        relation_name="['src']", longitudeColumnName="'it\\'s'", latitudeColumnName="'lat'",
        resolution="8", gridDistance="1",
    )
    assert props.longitudeColumnName == "it's"


def test_given_column_named_with_quotes_when_loaded_then_quotes_are_kept():
    props, call = reopen(
        relation_name="['src']", longitudeColumnName="'\\'q\\''", latitudeColumnName="'lat'",
        resolution="8", gridDistance="1",
    )
    assert props.longitudeColumnName == "'q'"
    assert "'\\'q\\''" in call


def test_given_column_with_backslash_when_round_tripped_then_name_is_unchanged():
    props = Props(relation_name=["src"], longitudeColumnName="a\\b", latitudeColumnName="lat")
    call = gem.apply(props)
    assert "'a\\\\b'" in call
    assert longitude_seen_by_macro(call) == "a\\b"
    reloaded = gem.loadProperties(macro_properties(
        relation_name="['src']", longitudeColumnName="'a\\\\b'", latitudeColumnName="'lat'",
        resolution="8", gridDistance="1",
    ))
    assert reloaded.longitudeColumnName == "a\\b"


def test_given_normal_config_when_unloaded_and_loaded_then_properties_and_call_are_unchanged():
    props = Props(
        relation_name=["src"], longitudeColumnName="lon", latitudeColumnName="lat",
        heatColumnName="weight", decayType="linear", resolution=8, gridDistance=2,
    )
    assert gem.loadProperties(gem.unloadProperties(props)) == props
    assert gem.apply(props) == "{{ prophecy_spatial.HeatMap(['src'],'lon','lat',8,2,'weight','linear') }}"


def test_given_old_single_quoted_call_when_loaded_then_values_are_unchanged():
    props, call = reopen(
        relation_name="['src']", longitudeColumnName="'lon'", latitudeColumnName="'lat'",
        resolution="8", gridDistance="2", heatColumnName="'weight'", decayType="'linear'",
    )
    assert props == Props(
        relation_name=["src"], longitudeColumnName="lon", latitudeColumnName="lat",
        heatColumnName="weight", decayType="linear", resolution=8, gridDistance=2,
    )
    assert call == "{{ prophecy_spatial.HeatMap(['src'],'lon','lat',8,2,'weight','linear') }}"


@pytest.mark.parametrize("text", ["'src'", '"src"', '["src"]', "['src']"])
def test_given_relation_name_in_any_supported_form_when_loaded_then_it_is_a_list(text):
    props, _ = reopen(
        relation_name=text, longitudeColumnName="'lon'", latitudeColumnName="'lat'", resolution="8", gridDistance="1"
    )
    assert props.relation_name == ["src"]


@pytest.mark.parametrize("name", ["a\\nb", "a\\tb"])
def test_given_backslash_before_a_letter_when_round_tripped_then_it_is_not_turned_into_a_control_character(name):
    call = gem.apply(Props(relation_name=["src"], longitudeColumnName=name, latitudeColumnName="lat"))
    source_text = call.split(",")[1]

    reloaded = gem.loadProperties(macro_properties(
        relation_name="['src']", longitudeColumnName=source_text, latitudeColumnName="'lat'",
        resolution="8", gridDistance="1",
    ))

    assert reloaded.longitudeColumnName == name
    assert longitude_seen_by_macro(call) == name
