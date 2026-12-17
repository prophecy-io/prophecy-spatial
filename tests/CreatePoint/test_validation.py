import pytest

from createpoint_helpers import CreatePoint, make_component, make_context, point, props, schema_of, validation_messages

ADD_FIELDS_PATH = "component.properties.addFields"
CONNECT_MESSAGE = "Connect an input to choose the longitude and latitude columns."

NO_SCHEMA_STATES = [
    pytest.param(None, True, id="input-without-schema"),
    pytest.param("", True, id="input-with-blank-schema"),
    pytest.param("{}", True, id="input-with-empty-schema-object"),
    pytest.param(None, False, id="no-input-port"),
]


def component_for(*points, schema=None):
    return make_component(props(*points), schema or schema_of(lon="double", lat="double", name="string"))


@pytest.mark.parametrize("data_type", ["short", "byte"])
def test_given_short_or_byte_columns_when_validate_then_no_messages(data_type):
    component = component_for(point("lon", "lat", "geom"), schema=schema_of(lon=data_type, lat=data_type))

    assert validation_messages(component) == []


@pytest.mark.parametrize("schema, has_input", NO_SCHEMA_STATES)
def test_given_no_input_schema_when_validate_then_only_connect_input_error(schema, has_input):
    component = make_component(props(point("lon", "lat", "geom")), schema, has_input)

    diagnostics = CreatePoint().validate(make_context(), component)

    assert [(d.path, d.message) for d in diagnostics if d.path] == [(ADD_FIELDS_PATH, CONNECT_MESSAGE)]


@pytest.mark.parametrize("schema, has_input", NO_SCHEMA_STATES)
def test_given_no_input_schema_and_no_points_when_validate_then_asks_for_point_and_input(schema, has_input):
    component = make_component(props(), schema, has_input)

    assert validation_messages(component) == ["Please add at least one point", CONNECT_MESSAGE]


@pytest.mark.parametrize("has_input", [True, False])
def test_given_no_input_schema_when_on_change_then_does_not_raise(has_input):
    component = make_component(props(point("lon", "lat", "geom")), None, has_input)

    result = CreatePoint().onChange(make_context(), component, component)

    assert result.properties.schema == "[]"


@pytest.mark.parametrize("has_input", [True, False])
def test_given_no_input_schema_when_update_input_port_slug_then_does_not_raise(has_input):
    component = make_component(props(point("lon", "lat", "geom")), None, has_input)

    result = CreatePoint().updateInputPortSlug(component, make_context())

    assert result.properties.schema == "[]"


def test_given_input_schema_when_update_input_port_slug_then_matches_on_change():
    component = component_for(point("lon", "lat", "geom"))

    assert CreatePoint().updateInputPortSlug(component, make_context()) == CreatePoint().onChange(
        make_context(), component, component
    )


@pytest.mark.parametrize("target", ["   ", "\t"])
def test_given_whitespace_only_target_when_validate_then_asks_for_target_name(target):
    component = component_for(point("lon", "lat", target))

    assert validation_messages(component) == ["Row 1: Please provide a target column name"]


def test_given_padded_target_when_validate_then_asks_to_remove_spaces():
    component = component_for(point("lon", "lat", " geom "))

    assert validation_messages(component) == [
        "Row 1: target column name ' geom ' starts or ends with a space or tab. Remove them."
    ]


def test_given_state_with_point_when_add_point_clicked_then_old_state_is_unchanged():
    old = component_for(point("lon", "lat", "geom"))

    new = CreatePoint().onButtonClick(old)

    assert len(old.properties.addFields) == 1
    assert new.properties.addFields == [point("lon", "lat", "geom"), CreatePoint.AddMatchField()]


def test_given_removed_longitude_column_when_validate_then_one_message_for_that_row():
    component = component_for(point("lon", "lat", "a"), point("gone", "lat", "b"))

    assert validation_messages(component) == ["Row 2: longitude column 'gone' is not in the input. Choose another column."]


def test_given_removed_latitude_column_when_validate_then_one_message_for_that_row():
    component = component_for(point("lon", "gone", "a"))

    assert validation_messages(component) == ["Row 1: latitude column 'gone' is not in the input. Choose another column."]


def test_given_non_numeric_columns_when_validate_then_one_message_per_column():
    component = component_for(point("name", "name", "a"))

    assert validation_messages(component) == [
        "Row 1: longitude column 'name' is string; choose a numeric column.",
        "Row 1: latitude column 'name' is string; choose a numeric column.",
    ]


def test_given_empty_names_when_validate_then_messages_name_the_row():
    component = component_for(point("lon", "lat", "a"), point("", "", ""))

    assert validation_messages(component) == [
        "Row 2: Please select the longitude column name",
        "Row 2: Please select the latitude column name",
        "Row 2: Please provide a target column name",
    ]
