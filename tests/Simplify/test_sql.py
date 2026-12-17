import re

import pytest

from macro_harness import render_macro


def sql(*args):
    return re.sub(r"\s+", "", render_macro("Simplify", "Simplify", *args))


def test_renders_kilometers_tolerance_in_meters():
    out = sql(["src"], [], "geom_wkt", 0.1, "kms")
    assert "ST_Simplify(ST_Transform(ST_GeomFromText(geom_wkt,4326),3857),100.0)" in out
    assert "FROMsrc" in out


def test_miles_tolerance_uses_miles_factor():
    assert "160.934" in sql(["src"], [], "geom_wkt", 0.1, "miles")


def test_empty_geometry_column_is_an_error():
    with pytest.raises(RuntimeError, match="geometry column"):
        sql(["src"], [], "", 0.1, "kms")
