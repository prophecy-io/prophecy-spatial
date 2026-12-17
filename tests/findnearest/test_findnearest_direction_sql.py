import pytest
from macro_harness import make_view, render_macro

SRC_SCHEMA = [{"name": "id", "dataType": "string"}, {"name": "geom_src", "dataType": "string"}]
TGT_SCHEMA = [{"name": "id", "dataType": "string"}, {"name": "geom_tgt", "dataType": "string"}]


def direction(spark, source_wkt, target_wkt):
    make_view(spark, "src_pts", "id string, geom_src string", [("a", source_wkt)])
    make_view(spark, "tgt_pts", "id string, geom_tgt string", [("t", target_wkt)])
    sql = render_macro(
        "FindNearest", "FindNearest", ["src_pts", "tgt_pts"], SRC_SCHEMA, TGT_SCHEMA,
        "geom_src", "geom_tgt", "point", "point", 1, 0, "kms", False,
    )
    rows = spark.sql(sql).collect()
    assert len(rows) == 1
    return rows[0]["cardinal_direction"]


@pytest.mark.parametrize(
    "source, target, expected",
    [
        ("POINT (179.9 0)", "POINT (-179.9 0)", "E"),
        ("POINT (-179.9 0)", "POINT (179.9 0)", "W"),
        ("POINT (0 -90)", "POINT (0 -89.9)", "N"),
        ("POINT (0 89.9)", "POINT (0 90)", "N"),
        ("POINT (0 0)", "POINT (0.1 0)", "E"),
        ("POINT (0 0)", "POINT (-0.1 -0.1)", "SW"),
        ("POINT (0 0)", "POINT (-0.1 0.1)", "NW"),
    ],
)
def test_given_point_pair_when_find_nearest_then_direction_follows_shortest_longitude_path(
    spark, source, target, expected
):
    assert direction(spark, source, target) == expected
