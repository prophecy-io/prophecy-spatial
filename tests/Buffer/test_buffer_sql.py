import pytest

from macro_harness import render_macro


def render_buffer(unit):
    return render_macro("Buffer", "Buffer", ["roads"], [], "geom_wkt", 1, unit)


@pytest.mark.parametrize("unit", ["kms", "KILOMETERS", " Kilometers "])
def test_given_kilometer_unit_when_rendered_then_radius_is_1000_meters(unit):
    assert "1000" in render_buffer(unit)


@pytest.mark.parametrize("unit", ["miles", "Miles", " MILES "])
def test_given_miles_unit_when_rendered_then_radius_is_1609_34_meters(unit):
    assert "1609.34" in render_buffer(unit)


@pytest.mark.parametrize("unit", ["km", "meters", ""])
def test_given_unknown_unit_when_rendered_then_error_names_unit_and_accepted_values(unit):
    with pytest.raises(RuntimeError) as error:
        render_buffer(unit)
    message = str(error.value)
    assert f"unknown unit '{unit}'" in message
    assert "'miles', 'kms' or 'kilometers'" in message
