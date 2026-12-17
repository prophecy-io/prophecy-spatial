import pytest

from macro_harness import render_macro


@pytest.mark.parametrize("data_type", ["Short", "Byte"])
def test_given_short_or_byte_columns_when_render_then_point_is_built(data_type):
    schema = [{"name": "lon", "dataType": data_type}, {"name": "lat", "dataType": data_type}]

    sql = render_macro("CreatePoint", "CreatePoint", "t", [["lon", "lat", "geom"]], schema)

    assert "CONCAT('POINT (', `lon`, ' ', `lat`, ')') as `geom`" in sql
