from macro_harness import make_view, render_macro


def create_point(spark, view, ddl_schema, rows, lon, lat, target, view_name="src"):
    make_view(spark, view, ddl_schema, rows)
    sql = render_macro("CreatePoint", "CreatePoint", view_name, [[lon, lat, target]])
    return spark.sql(sql)


def normalised(sql):
    return " ".join(sql.split())


def test_given_lon_lat_when_creating_point_then_wkt_column_added_and_input_columns_kept(spark):
    df = create_point(
        spark, "src", "id int, lon double, lat double",
        [(1, 1.5, 2.5), (2, 3.0, None)],
        "lon", "lat", "pt",
    )

    rows = {row["id"]: row for row in df.collect()}
    assert df.columns == ["id", "lon", "lat", "pt"]
    assert rows[1]["pt"] == "POINT (1.5 2.5)"
    assert rows[2]["pt"] is None
    assert rows[1]["lon"] == 1.5


def test_given_target_name_with_backtick_when_creating_point_then_column_has_exact_name(spark):
    df = create_point(
        spark, "src", "lon double, lat double", [(1.5, 2.5)],
        "lon", "lat", "a`b",
    )

    assert df.columns == ["lon", "lat", "a`b"]
    assert df.collect()[0]["a`b"] == "POINT (1.5 2.5)"


def test_given_lon_lat_names_with_backtick_when_creating_point_then_point_is_built(spark):
    df = create_point(
        spark, "src", "`lo``n` double, `la``t` double", [(1.5, 2.5)],
        "lo`n", "la`t", "pt",
    )

    assert df.collect()[0]["pt"] == "POINT (1.5 2.5)"


def test_given_relation_name_with_backtick_when_rendering_then_backtick_is_doubled():
    sql = render_macro("CreatePoint", "CreatePoint", "my`view", [["lon", "lat", "pt"]])

    assert normalised(sql).endswith("from `my``view`")


def test_given_names_without_backtick_when_rendering_then_sql_is_unchanged():
    sql = render_macro(
        "CreatePoint", "CreatePoint", "src",
        [["lon", "lat", "pt"], ["x", "y", "pt2"]],
    )

    assert normalised(sql) == (
        "select *, CONCAT('POINT (', `lon`, ' ', `lat`, ')') as `pt`, "
        "CONCAT('POINT (', `x`, ' ', `y`, ')') as `pt2` from `src`"
    )
