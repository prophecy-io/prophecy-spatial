import pytest

from test_sql import LONDON, PARIS, run_distance

pytest.importorskip("pyspark")


def distance_km(spark, source, destination):
    rows = run_distance(
        spark, ["src", "dst"], [(source, destination)], "src", "dst", outputs=(True, False, False)
    )
    return rows[0]["distanceKilometers"]


@pytest.mark.parametrize(
    "source, destination",
    [
        ("POINT Z (0 0 50)", "POINT (0 0)"),
        ("POINT M (10 20 7)", "POINT (10 20)"),
        ("POINT ZM (1 2 3 4)", "POINT (1 2)"),
        ("POINT ( 1 2 )", "POINT (1 2)"),
        ("point (1 2)", "POINT(1 2)"),
    ],
    ids=["z", "m", "zm", "spaces_inside_brackets", "lowercase_no_space"],
)
def test_given_equivalent_points_when_computing_distance_then_zero(spark, source, destination):
    assert distance_km(spark, source, destination) == pytest.approx(0.0, abs=1e-9)


def test_given_tabs_and_repeated_spaces_when_computing_distance_then_parsed(spark):
    assert distance_km(spark, "POINT(1 2)", "POINT  (1\t 3)") == pytest.approx(111.195, abs=1e-3)


def test_given_london_and_paris_when_computing_distance_then_unchanged(spark):
    assert distance_km(spark, LONDON, PARIS) == pytest.approx(343.556, abs=1e-3)


def test_given_null_source_when_computing_distance_then_null(spark):
    rows = run_distance(
        spark, ["src", "dst"], [(LONDON, PARIS), (None, PARIS)], "src", "dst", outputs=(True, False, False)
    )

    assert rows[1]["distanceKilometers"] is None


@pytest.mark.parametrize("source", ["POINT EMPTY", ""], ids=["point_empty", "empty_string"])
def test_given_non_point_when_ansi_on_then_cast_fails(spark, source):
    with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
        distance_km(spark, source, PARIS)


@pytest.mark.parametrize("source", ["POINT EMPTY", ""], ids=["point_empty", "empty_string"])
def test_given_non_point_when_ansi_off_then_null(spark, source):
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        assert distance_km(spark, source, PARIS) is None
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "true")


@pytest.mark.parametrize("escaped", ["false", "true"])
@pytest.mark.parametrize(
    "source, destination, expected",
    [
        ("POINT Z (0 0 50)", "POINT (0 0)", 0.0),
        ("POINT ( 1 2 )", "POINT (1 2)", 0.0),
        (LONDON, PARIS, 343.556),
        ("POINT (\t1\r\n2\n)", "POINT (1 2)", 0.0),
    ],
    ids=["z", "spaces_inside_brackets", "london_paris", "tab_cr_lf_inside_brackets"],
)
def test_given_escaped_string_literals_mode_when_computing_distance_then_same_result(
    spark, escaped, source, destination, expected
):
    spark.conf.set("spark.sql.parser.escapedStringLiterals", escaped)
    try:
        assert distance_km(spark, source, destination) == pytest.approx(expected, abs=1e-3)
    finally:
        spark.conf.set("spark.sql.parser.escapedStringLiterals", "false")
