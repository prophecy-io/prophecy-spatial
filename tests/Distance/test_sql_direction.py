import pytest

from conftest import render_distance

pytest.importorskip("pyspark")


def run_pair(spark, source, destination):
    spark.createDataFrame([(source, destination)], schema="src string, dst string").createOrReplaceTempView("pairs")
    fields = [{"name": c, "dataType": "string"} for c in ("src", "dst")]
    sql = render_distance(["pairs"], fields, "src", "dst", "point", "point", True, "kms", True, True)
    return spark.sql(str(sql)).collect()[0]


@pytest.mark.parametrize("source, destination", [(None, "POINT (2 3)"), ("POINT (2 3)", None)])
def test_given_null_point_when_running_then_direction_and_distance_are_null(spark, source, destination):
    row = run_pair(spark, source, destination)

    assert row["distanceKilometers"] is None
    assert row["cardinal_direction"] is None
    assert row["direction_degrees"] is None


def test_given_pair_across_antimeridian_eastward_when_running_then_direction_is_east(spark):
    row = run_pair(spark, "POINT (179 0)", "POINT (-179 0)")

    assert row["cardinal_direction"] == "E"
    assert row["direction_degrees"] == pytest.approx(90.0, abs=1e-9)
    assert row["distanceKilometers"] == pytest.approx(222.390, abs=1e-3)


def test_given_pair_across_antimeridian_westward_when_running_then_direction_is_west(spark):
    row = run_pair(spark, "POINT (-179 0)", "POINT (179 0)")

    assert row["cardinal_direction"] == "W"
    assert row["direction_degrees"] == pytest.approx(270.0, abs=1e-9)


def test_given_new_york_to_tokyo_when_running_then_rhumb_line_heads_west(spark):
    row = run_pair(spark, "POINT (-74.006 40.7128)", "POINT (139.6917 35.6895)")

    assert row["cardinal_direction"] == "W"
    assert row["direction_degrees"] == pytest.approx(267.50, abs=0.01)


def test_given_london_to_paris_when_running_then_direction_is_unchanged(spark):
    row = run_pair(spark, "POINT (-0.1278 51.5074)", "POINT (2.3522 48.8566)")

    assert row["cardinal_direction"] == "SE"
    assert row["direction_degrees"] == pytest.approx(149.083, abs=1e-3)


def test_given_source_at_south_pole_when_running_then_direction_is_null(spark):
    row = run_pair(spark, "POINT (0 -90)", "POINT (0 0)")

    assert row["cardinal_direction"] is None
    assert row["direction_degrees"] is None


def test_given_destination_at_south_pole_when_running_then_direction_is_null(spark):
    row = run_pair(spark, "POINT (0 0)", "POINT (0 -90)")

    assert row["cardinal_direction"] is None
    assert row["direction_degrees"] is None


def test_given_source_at_north_pole_when_running_then_direction_is_defined_and_south(spark):
    row = run_pair(spark, "POINT (0 90)", "POINT (10 0)")

    assert row["cardinal_direction"] == "S"
    assert row["direction_degrees"] == pytest.approx(179.7321, abs=1e-3)


@pytest.mark.parametrize("source, destination", [("POINT (0 0)", "POINT (180 0)"), ("POINT (180 0)", "POINT (0 0)")])
def test_given_exact_half_world_longitude_gap_when_running_then_tie_resolves_to_west(spark, source, destination):
    row = run_pair(spark, source, destination)

    assert row["cardinal_direction"] == "W"
    assert row["direction_degrees"] == pytest.approx(270.0, abs=1e-9)
