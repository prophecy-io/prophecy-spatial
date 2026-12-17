import re

import pytest

from macro_harness import render_macro


def sql(*args):
    return re.sub(r"\s+", "", render_macro("Simplify", "Simplify", *args))


def test_renders_kilometers_tolerance_in_meters():
    out = sql(["src"], [], "geom_wkt", 0.1, "kms")
    assert "ST_Simplify(ST_Transform(ST_GeomFromText(`geom_wkt`,4326),3857),100.0)" in out
    assert "FROMsrc" in out


def test_miles_tolerance_uses_miles_factor():
    assert "160.934" in sql(["src"], [], "geom_wkt", 0.1, "miles")


def test_empty_geometry_column_is_an_error():
    with pytest.raises(RuntimeError, match="geometry column"):
        sql(["src"], [], "", 0.1, "kms")


def test_plain_geometry_column_is_backtick_quoted():
    assert "SELECT`geom_wkt`asinput" in sql(["src"], [], "geom_wkt", 1, "kms")


def test_geometry_column_with_space_is_quoted_in_both_places():
    out = sql(["src"], [], "my geom", 1, "kms")
    assert out.count("`mygeom`") == 2


def test_backtick_in_geometry_column_is_doubled():
    out = sql(["src"], [], "a`b", 1, "kms")
    assert out.count("`a``b`") == 2


def test_quoted_kilometers_tolerance_is_treated_as_a_number():
    assert "500.0" in sql(["src"], [], "geom_wkt", "0.5", "kms")


def test_quoted_miles_tolerance_is_treated_as_a_number():
    assert "804.67" in sql(["src"], [], "geom_wkt", "0.5", "miles")


def test_non_numeric_tolerance_is_an_error():
    with pytest.raises(RuntimeError, match="tolerance must be a number"):
        sql(["src"], [], "geom_wkt", "abc", "kms")


@pytest.mark.parametrize("tolerance", ["nan", "inf", 1e308])
def test_tolerance_that_is_not_finite_in_meters_is_an_error(tolerance):
    with pytest.raises(RuntimeError, match="tolerance must be a finite number"):
        sql(["src"], [], "geom_wkt", tolerance, "miles")
