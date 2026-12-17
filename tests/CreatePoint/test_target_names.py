import pytest

from createpoint_helpers import make_component, point, props, schema_of, validation_messages


def component_for(*points):
    return make_component(props(*points), schema_of(lon="double", lat="double", name="string"))


@pytest.mark.parametrize("target", [" geom", "geom ", " geom ", "\tgeom"])
def test_given_padded_target_when_validate_then_asks_to_remove_spaces(target):
    component = component_for(point("lon", "lat", target))

    assert validation_messages(component) == [
        f"Row 1: target column name '{target}' starts or ends with a space or tab. Remove them."
    ]


@pytest.mark.parametrize("target", ["lon", "LON", "Name"])
def test_given_target_equal_to_input_column_when_validate_then_asks_for_new_name(target):
    component = component_for(point("lon", "lat", target))

    assert validation_messages(component) == [
        f"Row 1: target column name '{target}' already exists in the input. Choose a new name."
    ]


@pytest.mark.parametrize("second", ["pt", "Pt", "PT"])
def test_given_target_used_by_earlier_row_when_validate_then_message_on_later_row(second):
    component = component_for(point("lon", "lat", "pt"), point("lon", "lat", second))

    assert validation_messages(component) == [
        f"Row 2: target column name '{second}' is already used by row 1. Choose a new name."
    ]


def test_given_rows_one_and_three_clash_when_validate_then_message_on_row_three_names_row_one():
    component = component_for(point("lon", "lat", "pt"), point("lon", "lat", "other"), point("lon", "lat", "pt"))

    assert validation_messages(component) == [
        "Row 3: target column name 'pt' is already used by row 1. Choose a new name."
    ]


def test_given_target_clashing_with_input_and_earlier_row_when_validate_then_only_input_message():
    component = component_for(point("lon", "lat", "lon"), point("lon", "lat", "lon"))

    assert validation_messages(component) == [
        "Row 1: target column name 'lon' already exists in the input. Choose a new name.",
        "Row 2: target column name 'lon' already exists in the input. Choose a new name.",
    ]


def test_given_valid_two_row_config_when_validate_then_no_messages():
    component = component_for(point("lon", "lat", "pt_a"), point("lat", "lon", "pt_b"))

    assert validation_messages(component) == []


def test_given_empty_target_when_validate_then_only_existing_message():
    component = component_for(point("lon", "lat", ""), point("lon", "lat", ""))

    assert validation_messages(component) == [
        "Row 1: Please provide a target column name",
        "Row 2: Please provide a target column name",
    ]
