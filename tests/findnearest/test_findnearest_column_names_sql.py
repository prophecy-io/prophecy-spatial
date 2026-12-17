import pytest
from macro_harness import make_view, render_macro


def run(spark, src_cols, tgt_cols, units="kms", source_point="geom_src"):
    make_view(
        spark,
        "fn_src",
        ", ".join(f"`{c.replace(chr(96), chr(96) * 2)}` string" for c in src_cols),
        [tuple("POINT (0 0)" if c == "geom_src" else f"s:{c}" for c in src_cols)],
    )
    make_view(
        spark,
        "fn_tgt",
        ", ".join(f"`{c.replace(chr(96), chr(96) * 2)}` string" for c in tgt_cols),
        [tuple("POINT (0 0.1)" if c == "geom_tgt" else f"t:{c}" for c in tgt_cols)],
    )
    sql = render_macro(
        "FindNearest",
        "FindNearest",
        ["fn_src", "fn_tgt"],
        [{"name": c, "dataType": "string"} for c in src_cols],
        [{"name": c, "dataType": "string"} for c in tgt_cols],
        source_point,
        "geom_tgt",
        "point",
        "point",
        1,
        50,
        units,
        False,
    )
    return spark.sql(sql)


def test_shared_name_columns_and_order(spark):
    df = run(spark, ["id", "geom_src"], ["id", "geom_tgt"])
    assert df.columns == [
        "source_id",
        "geom_src",
        "target_id",
        "geom_tgt",
        "rank_number",
        "distanceKilometers",
        "cardinal_direction",
    ]


def test_shared_name_differing_in_case(spark):
    df = run(spark, ["ID", "geom_src"], ["id", "geom_tgt"])
    assert df.columns[0] == "source_ID"
    assert "target_id" in df.columns
    row = df.collect()[0]
    assert row["source_ID"] == "s:ID"
    assert row["target_id"] == "t:id"


def test_shared_name_needing_quoting(spark):
    df = run(spark, ["store name", "geom_src"], ["store name", "geom_tgt"])
    assert "source_store name" in df.columns
    assert "target_store name" in df.columns
    row = df.collect()[0]
    assert row["source_store name"] == "s:store name"
    assert row["target_store name"] == "t:store name"


@pytest.mark.parametrize(
    "reserved",
    [
        "distanceKilometers",
        "DISTANCEKILOMETERS",
        "lat1",
        "rn",
        "s_rowid",
        "src_point",
        "bearing_deg",
        "rank_number",
        "cardinal_direction",
    ],
)
def test_source_column_named_like_internal_name(spark, reserved):
    df = run(spark, ["id", "geom_src", reserved], ["tid", "geom_tgt"])
    assert f"source_{reserved}" in df.columns
    row = df.collect()[0]
    assert row[f"source_{reserved}"] == f"s:{reserved}"
    assert row["distanceKilometers"] == pytest.approx(11.12, abs=0.05)
    assert row["rank_number"] == 1


@pytest.mark.parametrize("reserved", ["rank_number", "dst_point", "lon2", "Rn"])
def test_target_column_named_like_internal_name(spark, reserved):
    df = run(spark, ["id", "geom_src"], ["tid", "geom_tgt", reserved])
    assert f"target_{reserved}" in df.columns
    row = df.collect()[0]
    assert row[f"target_{reserved}"] == f"t:{reserved}"
    assert row["rank_number"] == 1


def test_reserved_distance_name_follows_units(spark):
    df = run(spark, ["id", "geom_src", "distanceMiles"], ["tid", "geom_tgt"], "mls")
    assert "source_distanceMiles" in df.columns
    assert df.collect()[0]["distanceMiles"] == pytest.approx(6.91, abs=0.05)


def test_backtick_in_column_name(spark):
    df = run(spark, ["we`ird", "geom_src"], ["id", "geom_tgt"])
    assert "we`ird" in df.columns
    assert df.collect()[0]["we`ird"] == "s:we`ird"


def test_point_column_chosen_with_different_case_still_runs(spark):
    df = run(spark, ["id", "geom_src"], ["id", "geom_tgt"], source_point="GEOM_SRC")
    row = df.collect()[0]
    assert row["distanceKilometers"] == pytest.approx(11.12, abs=0.01)
