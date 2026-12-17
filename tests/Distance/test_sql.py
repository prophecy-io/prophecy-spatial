import pytest

from conftest import render_distance

pytest.importorskip("pyspark")

LONDON = "POINT (-0.1278 51.5074)"
PARIS = "POINT (2.3522 48.8566)"


def run_distance(spark, view_columns, rows, source, destination, units="kms", outputs=(True, True, True)):
    df = spark.createDataFrame(rows, schema=list(view_columns))
    df.createOrReplaceTempView("pairs")
    fields = [{"name": c, "dataType": "string"} for c in view_columns]
    sql = render_distance(["pairs"], fields, source, destination, "point", "point", outputs[0], units, outputs[1], outputs[2])
    return spark.sql(str(sql)).collect()


def test_given_backtick_in_source_column_name_when_running_then_distance_is_computed(spark):
    rows = run_distance(
        spark, ["my`pt", "dst"], [(LONDON, PARIS)], "my`pt", "dst", outputs=(True, False, False)
    )

    assert rows[0]["distanceKilometers"] == pytest.approx(343.556, abs=1e-3)


def test_given_london_to_paris_when_all_outputs_then_known_values(spark):
    rows = run_distance(spark, ["src", "dst"], [(LONDON, PARIS)], "src", "dst")

    assert rows[0]["distanceKilometers"] == pytest.approx(343.556, abs=1e-3)
    assert rows[0]["cardinal_direction"] == "SE"
    assert rows[0]["direction_degrees"] == pytest.approx(149.083, abs=1e-3)


@pytest.mark.parametrize(
    "units, column",
    [("mls", "distanceMiles"), ("mtr", "distanceMeters"), ("feet", "distanceFeet")],
)
def test_given_units_when_running_then_output_column_is_named_for_the_unit(spark, units, column):
    rows = run_distance(spark, ["src", "dst"], [(LONDON, PARIS)], "src", "dst", units=units)

    assert column in rows[0].asDict()


@pytest.mark.parametrize(
    "columns, source, destination, passthrough",
    [
        (["src", "my`dst"], "src", "my`dst", None),
        (["src", "dst", "extra`col"], "src", "dst", "extra`col"),
        (["o'brien", "dst"], "o'brien", "dst", None),
    ],
    ids=["backtick_destination", "backtick_passthrough", "apostrophe_source"],
)
def test_given_awkward_column_names_when_running_then_distance_is_computed(
    spark, columns, source, destination, passthrough
):
    row = tuple(LONDON if c == source else PARIS if c == destination else "kept" for c in columns)

    rows = run_distance(spark, columns, [row], source, destination, outputs=(True, False, False))

    assert rows[0]["distanceKilometers"] == pytest.approx(343.556, abs=1e-3)
    if passthrough:
        assert rows[0][passthrough] == "kept"


@pytest.mark.parametrize("clashing", ["lon1", "lat1", "lon2", "lat2", "bearing_deg"])
def test_given_input_column_named_like_a_helper_when_all_outputs_then_column_passes_through(spark, clashing):
    rows = run_distance(spark, ["src", "dst", clashing], [(LONDON, PARIS, 5.0)], "src", "dst")

    assert list(rows[0].asDict()) == ["src", "dst", clashing, "distanceKilometers", "cardinal_direction", "direction_degrees"]
    assert rows[0][clashing] == 5.0
    assert rows[0]["distanceKilometers"] == pytest.approx(343.556, abs=1e-3)
    assert rows[0]["cardinal_direction"] == "SE"
    assert rows[0]["direction_degrees"] == pytest.approx(149.083, abs=1e-3)


def test_given_input_column_named_lon1_when_only_distance_then_column_passes_through(spark):
    rows = run_distance(
        spark, ["src", "dst", "lon1"], [(LONDON, PARIS, 5.0)], "src", "dst", outputs=(True, False, False)
    )

    assert list(rows[0].asDict()) == ["src", "dst", "lon1", "distanceKilometers"]
    assert rows[0]["lon1"] == 5.0
    assert rows[0]["distanceKilometers"] == pytest.approx(343.556, abs=1e-3)
