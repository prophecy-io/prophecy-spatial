import pytest

from macro_harness import make_view, render_macro

SCHEMA = "lon double, lat double, heat double"


@pytest.fixture
def one_point(h3_spark):
    make_view(h3_spark, "one_point", SCHEMA, [(10.0, 20.0, 3.0)])
    return "one_point"


def densities(spark, view, grid_distance, decay):
    sql = render_macro("HeatMap", "HeatMap", [view], "lon", "lat", 8, grid_distance, "heat", decay)
    rows = spark.sql(sql).collect()
    return sorted((row.geometry_wkt, row.density) for row in rows)


def cells(*pairs):
    return sorted((f"CELL({cell})", density) for cell, density in pairs)


def test_given_linear_decay_when_grid_distance_2_then_weight_falls_by_one_third_per_ring(h3_spark, one_point):
    expected = cells((10018, 1.0), (10019, 2.0), (10020, 3.0), (10021, 2.0), (10022, 1.0))
    assert densities(h3_spark, one_point, 2, "linear") == expected


def test_given_exp_decay_when_grid_distance_1_then_weight_halves_per_ring(h3_spark, one_point):
    expected = cells((10019, 1.5), (10020, 3.0), (10021, 1.5))
    assert densities(h3_spark, one_point, 1, "exp") == expected


def test_given_constant_decay_when_grid_distance_1_then_every_cell_gets_full_weight(h3_spark, one_point):
    expected = cells((10019, 3.0), (10020, 3.0), (10021, 3.0))
    assert densities(h3_spark, one_point, 1, "constant") == expected


def test_given_grid_distance_0_then_only_the_point_cell_is_returned(h3_spark, one_point):
    assert densities(h3_spark, one_point, 0, "linear") == cells((10020, 3.0))


def test_given_decay_with_mixed_case_and_spaces_then_it_behaves_as_linear(h3_spark, one_point):
    expected = cells((10019, 1.5), (10020, 3.0), (10021, 1.5))
    assert densities(h3_spark, one_point, 1, " Linear ") == expected


@pytest.mark.parametrize("decay", ["", None])
def test_given_empty_or_missing_decay_then_it_behaves_as_constant(h3_spark, one_point, decay):
    expected = cells((10019, 3.0), (10020, 3.0), (10021, 3.0))
    assert densities(h3_spark, one_point, 1, decay) == expected


@pytest.mark.parametrize("decay", ["constant", "linear", "exp"])
def test_given_any_decay_then_the_sql_has_no_always_true_case(decay):
    sql = render_macro("HeatMap", "HeatMap", ["t"], "lon", "lat", 8, 1, "heat", decay)
    assert "WHEN true" not in sql


def test_given_unknown_decay_when_grid_distance_above_0_then_compile_fails_naming_the_value():
    with pytest.raises(RuntimeError) as error:
        render_macro("HeatMap", "HeatMap", ["t"], "lon", "lat", 8, 1, "heat", "exponential")
    message = str(error.value)
    assert "exponential" in message
    assert "constant, linear or exp" in message


def test_given_unknown_decay_when_grid_distance_0_then_it_still_runs(h3_spark, one_point):
    assert densities(h3_spark, one_point, 0, "exponential") == cells((10020, 3.0))


def test_given_two_input_tables_then_compile_fails():
    with pytest.raises(RuntimeError, match="exactly one input table"):
        render_macro("HeatMap", "HeatMap", ["a", "b"], "lon", "lat", 8, 1, "heat", "constant")
