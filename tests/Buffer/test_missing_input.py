import pytest

from buffer_helpers import Buffer, make_component, make_context, props, schema_of

GEOMETRY_PATH = "component.properties.geometryColumnName"
CONNECT_MESSAGE = "Connect an input to choose the geometry column."

NO_SCHEMA_STATES = [
    pytest.param(None, True, id="input-without-schema"),
    pytest.param("{}", True, id="input-with-empty-schema-object"),
    pytest.param(None, False, id="no-input-port"),
]


def validate(component):
    diagnostics = Buffer().validate(make_context(), component)
    return [d for d in diagnostics if d.path]


def messages_on_geometry_path(diagnostics):
    return [d.message for d in diagnostics if d.path == GEOMETRY_PATH]


@pytest.mark.parametrize("schema, has_input", NO_SCHEMA_STATES)
def test_given_no_input_schema_when_validate_then_only_connect_input_error(schema, has_input):
    component = make_component(props(geometryColumnName="geom"), schema, has_input)

    diagnostics = validate(component)

    assert [(d.path, d.message) for d in diagnostics] == [(GEOMETRY_PATH, CONNECT_MESSAGE)]


@pytest.mark.parametrize("schema, has_input", NO_SCHEMA_STATES)
def test_given_no_input_schema_and_blank_column_when_validate_then_only_connect_input_error(
    schema, has_input
):
    component = make_component(props(geometryColumnName=""), schema, has_input)

    diagnostics = validate(component)

    assert [(d.path, d.message) for d in diagnostics] == [(GEOMETRY_PATH, CONNECT_MESSAGE)]


@pytest.mark.parametrize("has_input", [True, False])
def test_given_no_input_schema_when_on_change_then_does_not_raise(has_input):
    component = make_component(props(geometryColumnName="geom"), None, has_input)

    result = Buffer().onChange(make_context(), component, component)

    assert result.properties.schema == "[]"


@pytest.mark.parametrize("has_input", [True, False])
def test_given_no_input_schema_when_update_input_port_slug_then_does_not_raise(has_input):
    component = make_component(props(geometryColumnName="geom"), None, has_input)

    result = Buffer().updateInputPortSlug(component, make_context())

    assert result.properties.schema == "[]"


def test_given_column_in_schema_when_validate_then_no_geometry_error():
    component = make_component(props(geometryColumnName="geom"), schema_of("id", "geom"))

    assert messages_on_geometry_path(validate(component)) == []


def test_given_column_missing_from_schema_when_validate_then_not_present_error():
    component = make_component(props(geometryColumnName="geom"), schema_of("id"))

    assert messages_on_geometry_path(validate(component)) == [
        "Selected geometry column geom is not present in input schema."
    ]


def test_given_blank_column_and_schema_when_validate_then_select_column_error():
    component = make_component(props(geometryColumnName=""), schema_of("id", "geom"))

    assert messages_on_geometry_path(validate(component)) == ["Please select the geometry column"]


def test_given_input_with_zero_fields_when_validate_then_not_present_error():
    component = make_component(props(geometryColumnName="geom"), schema_of())

    assert messages_on_geometry_path(validate(component)) == [
        "Selected geometry column geom is not present in input schema."
    ]


def find_ports(node):
    if type(node).__name__ == "Ports":
        return [node]
    found = []
    children = vars(node).values() if hasattr(node, "__dict__") else []
    for value in children:
        for item in value if isinstance(value, (list, tuple)) else [value]:
            if hasattr(item, "__dict__"):
                found += find_ports(item)
    return found


def test_given_dialog_when_inspecting_ports_then_input_add_or_delete_is_disabled():
    ports = find_ports(Buffer().dialog())

    assert len(ports) == 1
    assert ports[0].allowInputAddOrDelete is False
