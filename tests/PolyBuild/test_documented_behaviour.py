from polybuild_sql import build, polybuild_sql

SQUARE = [(1, "a", 0.0, 0.0), (2, "a", 4.0, 0.0), (3, "a", 4.0, 4.0), (4, "a", 0.0, 4.0)]


def test_given_a_group_and_sequence_when_rendering_then_coords_does_not_project_unused_lon_and_lat():
    sql = polybuild_sql()

    assert "AS lon," not in sql
    assert "AS lat," not in sql


def test_given_a_group_column_when_building_then_output_columns_are_grouping_column_name_and_geometry_wkt(spark):
    rows = build(spark, SQUARE)

    assert list(rows[0].keys()) == ["grouping_column_name", "geometry_wkt"]


def test_given_no_group_column_when_building_then_output_column_is_only_geometry_wkt(spark):
    rows = build(spark, SQUARE, group="")

    assert list(rows[0].keys()) == ["geometry_wkt"]


def test_given_square_points_when_building_polygon_then_wkt_closes_the_ring(spark):
    rows = build(spark, SQUARE)

    assert rows[0]["geometry_wkt"] == "POLYGON((0.0 0.0, 4.0 0.0, 4.0 4.0, 0.0 4.0, 0.0 0.0))"


def test_given_square_points_when_building_polyline_then_wkt_is_an_open_linestring(spark):
    rows = build(spark, SQUARE, build_method="SequencePolyline")

    assert rows[0]["geometry_wkt"] == "LINESTRING(0.0 0.0, 4.0 0.0, 4.0 4.0, 0.0 4.0)"


def test_given_tied_sequence_values_when_building_then_ties_are_broken_by_coordinate_text(spark):
    rows = build(
        spark,
        [(1, "a", 5.0, 0.0), (1, "a", 1.0, 0.0), (2, "a", 3.0, 3.0)],
        build_method="SequencePolyline",
    )

    assert rows[0]["geometry_wkt"] == "LINESTRING(1.0 0.0, 5.0 0.0, 3.0 3.0)"
