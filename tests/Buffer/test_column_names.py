"""Buffer macro SQL on Spark; ST_ functions are pass-through stubs, so geometry math is not exercised, only SQL shape/columns."""
import pytest
from macro_harness import render_macro

from spark_stubs import run_buffer

WKT = "POINT (1 2)"


def test_given_plain_column_when_buffered_then_input_and_output_hold_the_wkt(spark):
    result = run_buffer(spark, "geom_wkt string", [(WKT,)], "geom_wkt")

    assert result.columns == ["input", "output"]
    assert [tuple(row) for row in result.collect()] == [(WKT, WKT)]


def test_given_column_with_space_when_buffered_then_wkt_is_returned(spark):
    result = run_buffer(spark, "`geom wkt` string", [(WKT,)], "geom wkt")

    assert [tuple(row) for row in result.collect()] == [(WKT, WKT)]


def test_given_column_with_dash_and_columns_named_like_its_parts_when_buffered_then_dashed_value_is_returned(spark):
    ddl = "`geom-wkt` string, geom int, wkt int"
    result = run_buffer(spark, ddl, [(WKT, 1, 2)], "geom-wkt")

    assert [tuple(row) for row in result.collect()] == [(WKT, WKT)]


def test_given_column_with_backtick_when_buffered_then_wkt_is_returned(spark):
    result = run_buffer(spark, "`a``b` string", [(WKT,)], "a`b")

    assert [tuple(row) for row in result.collect()] == [(WKT, WKT)]


def test_given_already_quoted_column_when_buffered_then_wkt_is_returned(spark):
    result = run_buffer(spark, "`geom wkt` string", [(WKT,)], "`geom wkt`")

    assert [tuple(row) for row in result.collect()] == [(WKT, WKT)]


def test_given_blank_column_when_rendered_then_compiler_error_is_raised():
    with pytest.raises(RuntimeError, match="Buffer: Please select the geometry column."):
        render_macro("Buffer", "Buffer", ["roads"], [], "  ", 1, "kms")


def test_given_already_quoted_column_with_escaped_backtick_when_buffered_then_wkt_is_returned(spark):
    result = run_buffer(spark, "`a``b` string", [(WKT,)], "`a``b`")

    assert [tuple(row) for row in result.collect()] == [(WKT, WKT)]
