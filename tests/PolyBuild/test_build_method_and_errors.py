import pytest
from polybuild_sql import build, polybuild_sql

SQUARE = [(1, "a", 0.0, 0.0), (2, "a", 1.0, 0.0), (3, "a", 1.0, 1.0), (4, "a", 0.0, 1.0)]
SQUARE_POLYGON = "POLYGON((0.0 0.0, 1.0 0.0, 1.0 1.0, 0.0 1.0, 0.0 0.0))"
SQUARE_POLYLINE = "LINESTRING(0.0 0.0, 1.0 0.0, 1.0 1.0, 0.0 1.0)"


def test_given_null_group_key_with_one_point_when_built_then_error_names_group_null(spark):
    with pytest.raises(Exception, match="group NULL has fewer than 3 distinct points"):
        build(spark, [(1, None, 0.0, 0.0)])


def test_given_named_group_with_one_point_when_built_then_error_names_that_group(spark):
    rows = SQUARE + [(1, "r2", 5.0, 5.0)]
    with pytest.raises(Exception, match="group r2 has fewer than 3 distinct points"):
        build(spark, rows)


def test_given_unknown_build_method_when_rendered_then_compile_error_lists_allowed_methods():
    with pytest.raises(RuntimeError, match="SequencePolygon.*SequencePolyline"):
        polybuild_sql(build_method="Polygon")


def test_given_build_method_with_quote_when_rendered_then_compile_error_not_sql_error():
    with pytest.raises(RuntimeError, match="unknown build method"):
        polybuild_sql(build_method="Sequence'Polygon")


@pytest.mark.parametrize(
    "method, expected",
    [
        ("sequencepolyline", SQUARE_POLYLINE),
        ("SEQUENCEPOLYGON", SQUARE_POLYGON),
    ],
)
def test_given_build_method_in_other_case_when_built_then_geometry_is_same(spark, method, expected):
    assert build(spark, SQUARE, build_method=method) == [{"grouping_column_name": "a", "geometry_wkt": expected}]


def test_given_square_when_built_as_polygon_then_ring_is_closed(spark):
    result = build(spark, SQUARE, build_method="SequencePolygon")
    assert result == [{"grouping_column_name": "a", "geometry_wkt": SQUARE_POLYGON}]


def test_given_square_when_built_as_polyline_then_ring_is_open(spark):
    result = build(spark, SQUARE, build_method="SequencePolyline")
    assert result == [{"grouping_column_name": "a", "geometry_wkt": SQUARE_POLYLINE}]
