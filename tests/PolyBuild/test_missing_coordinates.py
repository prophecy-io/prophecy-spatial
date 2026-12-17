import pytest

from polybuild_sql import build

SQUARE_WKT = "POLYGON((0.0 0.0, 1.0 0.0, 1.0 1.0, 0.0 1.0, 0.0 0.0))"
SCHEMA = "seq int, g string, lon double, lat double"
NO_SEQUENCE_SCHEMA = "g string, lon double, lat double"


def wkt_of(result):
    return result[0]["geometry_wkt"]


def test_given_null_longitude_on_first_vertex_when_building_polygon_then_row_is_skipped(spark):
    rows = [(1, "a", None, 0.0), (2, "a", 0.0, 0.0), (3, "a", 1.0, 0.0), (4, "a", 1.0, 1.0), (5, "a", 0.0, 1.0)]

    assert wkt_of(build(spark, rows)) == SQUARE_WKT


def test_given_null_latitude_on_middle_vertex_when_building_polygon_then_polygon_matches_input_without_that_row(spark):
    with_null = [(1, "a", 0.0, 0.0), (2, "a", 1.0, 0.0), (3, "a", 5.0, None), (4, "a", 1.0, 1.0), (5, "a", 0.0, 1.0)]
    without_row = [row for row in with_null if row[0] != 3]

    assert wkt_of(build(spark, with_null)) == wkt_of(build(spark, without_row)) == SQUARE_WKT


def test_given_two_real_points_and_one_null_row_when_building_polygon_then_raises_too_few_points(spark):
    rows = [(1, "a", 0.0, 0.0), (2, "a", 1.0, 0.0), (3, "a", None, 1.0)]

    with pytest.raises(Exception, match="fewer than 3 distinct points"):
        build(spark, rows)


def test_given_null_longitude_and_no_sequence_field_when_building_polygon_then_geometry_is_not_null(spark):
    rows = [("a", 0.0, 0.0), ("a", 1.0, 0.0), ("a", 1.0, 1.0), ("a", None, 1.0)]

    wkt = wkt_of(build(spark, rows, sequence="", schema=NO_SEQUENCE_SCHEMA))

    assert wkt is not None
    assert "NULL" not in wkt.upper()


def test_given_complete_square_when_building_polygon_then_ring_is_closed_as_before(spark):
    rows = [(1, "a", 0.0, 0.0), (2, "a", 1.0, 0.0), (3, "a", 1.0, 1.0), (4, "a", 0.0, 1.0)]

    assert wkt_of(build(spark, rows)) == SQUARE_WKT


def test_given_null_latitude_row_when_building_polyline_then_row_is_skipped(spark):
    rows = [(1, "a", 0.0, 0.0), (2, "a", 5.0, None), (3, "a", 1.0, 1.0)]

    assert wkt_of(build(spark, rows, build_method="SequencePolyline")) == "LINESTRING(0.0 0.0, 1.0 1.0)"
