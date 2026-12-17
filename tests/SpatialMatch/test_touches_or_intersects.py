import pytest

import macro_harness
from spatialmatch_helpers import render_spatial_match

ARGS = (["points", "regions"], [["id", "geom"], ["id", "geom"]], "geom", "geom")


def render(match_type):
    return render_spatial_match(*ARGS, match_type)


def render_bigquery(match_type):
    render_spatial_match(*ARGS, match_type, quote_char="`")
    return macro_harness.render_macro("SpatialMatch", "bigquery__SpatialMatch", *ARGS, match_type)


def normalise(sql):
    return " ".join(sql.split())


def test_given_touches_or_intersects_when_render_then_only_intersects_predicate():
    where_clause = normalise(render("touches_or_intersects")).split("WHERE", 1)[1]

    assert "ST_Intersects(" in where_clause
    assert "ST_Touches" not in where_clause
    assert " OR " not in where_clause


def test_given_touches_or_intersects_when_render_then_same_sql_as_intersects():
    assert normalise(render("touches_or_intersects")) == normalise(render("intersects"))


def test_given_touches_or_intersects_when_render_bigquery_then_only_intersects_predicate():
    where_clause = normalise(render_bigquery("touches_or_intersects")).split("WHERE", 1)[1]

    assert "ST_INTERSECTS(" in where_clause
    assert "ST_TOUCHES" not in where_clause
    assert " OR " not in where_clause


EXPECTED_IDS = [
    pytest.param("intersects", {1, 2}, id="intersects"),
    pytest.param("touches_or_intersects", {1, 2}, id="touches-or-intersects"),
    pytest.param("touches", {2}, id="touches"),
    pytest.param("within", {1}, id="within"),
    pytest.param("contains", set(), id="contains"),
    pytest.param("envelope", {1, 2}, id="envelope"),
]


@pytest.fixture(scope="module")
def duckdb_connection():
    duckdb = pytest.importorskip("duckdb")
    connection = duckdb.connect()
    connection.execute("install spatial; load spatial")
    connection.execute(
        """
        create view points as select * from (values
            (1, 'POINT(1 1)'),
            (2, 'POINT(0 0)'),
            (3, 'POINT(5 5)'),
            (4, cast(null as varchar))
        ) as t(id, geom)
        """
    )
    connection.execute(
        "create view regions as select 10 as id, 'POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))' as geom"
    )
    return connection


@pytest.mark.parametrize("match_type, expected_ids", EXPECTED_IDS)
def test_given_points_and_region_when_run_on_duckdb_then_matches_expected_ids(
    duckdb_connection, match_type, expected_ids
):
    sql = render(match_type)

    rows = duckdb_connection.execute(sql).fetchall()

    assert {row[0] for row in rows} == expected_ids
