import pytest

from macro_harness import make_view, render_macro


def find_nearest(spark, source_rows, target_rows, nearest=1, max_distance=50,
                 ignore_zero_distance=False):
    make_view(spark, "src_pts", "id string, geom_src string", source_rows)
    make_view(spark, "tgt_pts", "id string, geom_tgt string", target_rows)
    sql = render_macro(
        "FindNearest", "FindNearest",
        ["src_pts", "tgt_pts"],
        [{"name": "id", "dataType": "string"}, {"name": "geom_src", "dataType": "string"}],
        [{"name": "id", "dataType": "string"}, {"name": "geom_tgt", "dataType": "string"}],
        "geom_src", "geom_tgt", "point", "point",
        nearest, max_distance, "kms", ignore_zero_distance,
    )
    return spark.sql(sql).collect()


def target_ids(rows):
    return [row["target_id"] for row in rows]


def test_given_two_targets_when_nearest_one_then_closer_target_with_distance_and_direction(spark):
    rows = find_nearest(
        spark,
        [("a", "POINT (0 0)")],
        [("t_near", "POINT (0 0.1)"), ("t_far", "POINT (0 0.2)")],
    )

    assert target_ids(rows) == ["t_near"]
    assert rows[0]["distanceKilometers"] == pytest.approx(11.12, abs=0.01)
    assert rows[0]["cardinal_direction"] == "N"


def test_given_null_target_point_when_no_distance_limit_then_null_target_is_not_returned(spark):
    rows = find_nearest(
        spark,
        [("a", "POINT (0 0)")],
        [("t_good", "POINT (0 0.1)"), ("t_bad", None)],
        max_distance=0,
    )

    assert target_ids(rows) == ["t_good"]


def test_given_null_source_point_when_no_distance_limit_then_no_rows(spark):
    rows = find_nearest(
        spark,
        [("a", None)],
        [("t_good", "POINT (0 0.1)")],
        max_distance=0,
    )

    assert rows == []


def test_given_point_z_target_when_finding_nearest_then_latitude_is_second_number(spark):
    rows = find_nearest(
        spark,
        [("a", "POINT (0 0)")],
        [("t_z", "POINT Z (0 0.1 5)")],
    )

    assert target_ids(rows) == ["t_z"]
    assert rows[0]["distanceKilometers"] == pytest.approx(11.12, abs=0.01)
    assert rows[0]["cardinal_direction"] == "N"


@pytest.mark.parametrize("unparseable", ["POINT EMPTY", "", "POINT (0, 0)"])
def test_given_unparseable_target_when_finding_nearest_then_it_is_skipped_without_failing(spark, unparseable):
    rows = find_nearest(
        spark,
        [("a", "POINT (0 0)")],
        [("t_bad", unparseable), ("t_good", "POINT (0 0.1)")],
        nearest=2,
        max_distance=0,
    )

    assert target_ids(rows) == ["t_good"]


@pytest.mark.parametrize("wkt", ["POINT ( 0 0.1 )", "point (0 0.1)", "POINT (+0 +0.1)", "POINT (0. 0.1)", "POINT (0 1e-1)"])
def test_given_valid_number_or_spacing_variants_when_finding_nearest_then_point_is_parsed(spark, wkt):
    rows = find_nearest(spark, [("a", "POINT (0 0)")], [("t", wkt)])

    assert target_ids(rows) == ["t"]
    assert rows[0]["distanceKilometers"] == pytest.approx(11.12, abs=0.01)


@pytest.mark.parametrize(
    "quoted, typed",
    [
        ({"max_distance": "0", "ignore_zero_distance": "false"},
         {"max_distance": 0, "ignore_zero_distance": False}),
        ({"max_distance": "50", "ignore_zero_distance": "false"},
         {"max_distance": 50, "ignore_zero_distance": False}),
        ({"max_distance": "50", "ignore_zero_distance": "true"},
         {"max_distance": 50, "ignore_zero_distance": True}),
    ],
)
def test_given_quoted_arguments_when_finding_nearest_then_same_rows_as_typed_arguments(spark, quoted, typed):
    sources = [("a", "POINT (0 0)")]
    targets = [("t_same", "POINT (0 0)"), ("t_near", "POINT (0 0.1)"), ("t_far", "POINT (0 5)")]

    quoted_rows = find_nearest(spark, sources, targets, nearest=3, **quoted)
    typed_rows = find_nearest(spark, sources, targets, nearest=3, **typed)

    assert target_ids(quoted_rows) == target_ids(typed_rows)
    assert len(typed_rows) > 0


@pytest.mark.parametrize("escaped_string_literals", ["false", "true"])
def test_given_either_string_literal_mode_when_finding_nearest_then_points_are_parsed(spark, escaped_string_literals):
    spark.conf.set("spark.sql.parser.escapedStringLiterals", escaped_string_literals)
    try:
        rows = find_nearest(spark, [("a", "POINT (0 0)")], [("t", "POINT (0\t0.1)")])
    finally:
        spark.conf.unset("spark.sql.parser.escapedStringLiterals")

    assert target_ids(rows) == ["t"]
    assert rows[0]["distanceKilometers"] == pytest.approx(11.12, abs=0.01)
