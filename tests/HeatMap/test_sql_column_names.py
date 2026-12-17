from macro_harness import make_view, render_macro

POINTS = [(1.2, 2.1, 1.0), (0.8, 1.9, 3.0), (5.0, 6.0, 2.0)]


def densities_by_cell(h3_spark, sql):
    return {row.geometry_wkt: row.density for row in h3_spark.sql(sql).collect()}


def run_heatmap(h3_spark, view, lon, lat, heat="weight"):
    sql = render_macro("HeatMap", "HeatMap", [view], lon, lat, 8, 0, heat, "constant")
    return densities_by_cell(h3_spark, sql)


def test_given_plain_column_names_when_rendered_then_density_per_cell(h3_spark):
    make_view(h3_spark, "hm_names_plain", "lon DOUBLE, lat DOUBLE, weight DOUBLE", POINTS)

    result = run_heatmap(h3_spark, "hm_names_plain", "lon", "lat")

    assert result == {"CELL(1002)": 4.0, "CELL(5006)": 2.0}


def test_given_longitude_column_with_spaces_when_rendered_then_same_densities(h3_spark):
    make_view(
        h3_spark, "hm_names_spaces", "`pick up lon` DOUBLE, lat DOUBLE, weight DOUBLE", POINTS
    )

    result = run_heatmap(h3_spark, "hm_names_spaces", "pick up lon", "lat")

    assert result == {"CELL(1002)": 4.0, "CELL(5006)": 2.0}


def test_given_latitude_column_with_dash_when_rendered_then_it_is_not_a_subtraction(h3_spark):
    make_view(
        h3_spark,
        "hm_names_dash",
        "lon DOUBLE, `geo-lat` DOUBLE, geo DOUBLE, lat DOUBLE, weight DOUBLE",
        [(row[0], row[1], 50.0, 20.0, row[2]) for row in POINTS],
    )

    result = run_heatmap(h3_spark, "hm_names_dash", "lon", "geo-lat")

    assert result == {"CELL(1002)": 4.0, "CELL(5006)": 2.0}


def test_given_column_name_with_backtick_when_rendered_then_it_is_escaped(h3_spark):
    make_view(h3_spark, "hm_names_tick", "`lon``x` DOUBLE, lat DOUBLE, weight DOUBLE", POINTS)

    result = run_heatmap(h3_spark, "hm_names_tick", "lon`x", "lat")

    assert result == {"CELL(1002)": 4.0, "CELL(5006)": 2.0}


def test_given_heat_expression_when_rendered_then_it_is_still_evaluated(h3_spark):
    make_view(h3_spark, "hm_names_heat", "lon DOUBLE, lat DOUBLE, weight DOUBLE", POINTS)

    result = run_heatmap(h3_spark, "hm_names_heat", "lon", "lat", heat="weight * 2")

    assert result == {"CELL(1002)": 8.0, "CELL(5006)": 4.0}


def test_given_unusual_column_names_when_rendered_then_they_are_backtick_quoted():
    sql = render_macro("HeatMap", "HeatMap", ["pts"], "pick up lon", "lon`x", 8, 0, "weight", "constant")

    assert "`pick up lon`" in sql
    assert "`lon``x`" in sql
