import pytest

from spatialmatch_helpers import SpatialMatch, make_component, make_context, props, schema_of

NO_SCHEMA = [
    pytest.param(None, id="no-schema"),
    pytest.param("{}", id="empty-schema-object"),
]


@pytest.mark.parametrize("schema", NO_SCHEMA)
def test_given_port_without_schema_when_on_change_then_schema_is_empty_list(schema):
    component = make_component(props(), schema, schema_of("id", "shape"))

    result = SpatialMatch().onChange(make_context(), component, component)

    assert result.properties.schemas == [[], ["id", "shape"]]


@pytest.mark.parametrize("schema", NO_SCHEMA)
def test_given_port_without_schema_when_update_input_port_slug_then_schema_is_empty_list(schema):
    component = make_component(props(), schema_of("id", "geom"), schema)

    result = SpatialMatch().updateInputPortSlug(component, make_context())

    assert result.properties.schemas == [["id", "geom"], []]


def test_given_unconnected_input_when_on_change_then_relation_name_is_blank():
    component = make_component(props(), schema_of("id"), schema_of("id"))

    result = SpatialMatch().onChange(make_context((None, "regions")), component, component)

    assert result.properties.relation_name == ["", "regions"]
