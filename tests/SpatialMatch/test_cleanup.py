import json

import pytest

from spatialmatch_helpers import (
    SpatialMatch,
    make_component,
    make_context,
    props,
    schema_of,
)


def connected_component():
    return make_component(
        props(source_column="geom", target_column="geom"),
        schema_of("geom", "id"),
        schema_of("geom", "name"),
    )


def test_given_connected_component_when_input_port_slug_updated_then_same_as_on_change():
    component = connected_component()
    context = make_context()
    gem = SpatialMatch()

    from_slug = gem.updateInputPortSlug(component, context)
    from_change = gem.onChange(context, component, component)

    assert from_slug.properties == from_change.properties
    assert from_slug.properties.relation_name == ["points", "regions"]


@pytest.mark.parametrize("stale_text", ["Private Preview", "Destination", "smaller geometry"])
def test_given_dialog_when_built_then_stale_wording_is_absent(stale_text):
    dialog_json = json.dumps(SpatialMatch().dialog().json())

    assert stale_text not in dialog_json
