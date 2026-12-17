import pytest

from spatialmatch_helpers import (
    SpatialMatch,
    make_component,
    make_context,
    props,
    render_spatial_match,
    schema_of,
)

TARGET_PATH = "component.properties.target_column"


def validate(component, context=None):
    diagnostics = SpatialMatch().validate(context or make_context(), component)
    return [(d.path, d.message) for d in diagnostics if d.path]


def component_with(source_names, target_names):
    return make_component(
        props(source_column="geom", target_column="geom", match_type="intersects"),
        schema_of(*source_names) if source_names is not None else None,
        schema_of(*target_names) if target_names is not None else None,
    )


def clash_error(clash_list):
    return (
        TARGET_PATH,
        "Target columns are renamed to target_<name>, so these output columns would appear twice: "
        f"{clash_list}. Rename them in the source input before this gem.",
    )


def test_given_chained_source_when_validate_then_one_error_names_both_clashes():
    component = component_with(["id", "geom", "target_id", "target_geom"], ["id", "geom"])

    assert validate(component) == [clash_error("'target_id', 'target_geom'")]


def test_given_single_clash_when_validate_then_error_on_target_column():
    component = component_with(["id", "geom", "target_id"], ["id", "geom"])

    assert validate(component) == [clash_error("'target_id'")]


def test_given_clash_differing_only_in_case_when_validate_then_error():
    component = component_with(["id", "geom", "Target_ID"], ["id", "geom"])

    assert validate(component) == [clash_error("'Target_ID'")]


def test_given_normal_inputs_when_validate_then_no_clash_error():
    assert validate(component_with(["id", "geom"], ["id", "geom"])) == []


def test_given_source_column_without_matching_target_column_when_validate_then_no_clash_error():
    assert validate(component_with(["id", "geom", "target_x"], ["id", "geom"])) == []


@pytest.mark.parametrize(
    "source_names, target_names, upstream_labels",
    [
        pytest.param(["id", "geom", "target_id"], None, ("points", "regions"), id="target-has-no-schema"),
        pytest.param(None, ["id", "geom"], ("points", "regions"), id="source-has-no-schema"),
        pytest.param(["id", "geom", "target_id"], ["id", "geom"], ("points", None), id="target-not-connected"),
        pytest.param(["id", "geom", "target_id"], ["id", "geom"], (None, "regions"), id="source-not-connected"),
    ],
)
def test_given_unconnected_input_when_validate_then_no_clash_error(
    source_names, target_names, upstream_labels
):
    diagnostics = validate(component_with(source_names, target_names), make_context(upstream_labels))

    assert not [message for _, message in diagnostics if "would appear twice" in message]


def test_given_chained_schemas_when_render_and_run_then_output_has_duplicate_column_names():
    duckdb = pytest.importorskip("duckdb")
    connection = duckdb.connect()
    connection.execute("install spatial; load spatial")
    connection.execute("create table points as select 1 as id, 'POINT (1 1)' as geom, 9 as target_id, 'x' as target_geom")
    connection.execute("create table regions as select 2 as id, 'POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))' as geom")

    sql = render_spatial_match(
        ["points", "regions"],
        [["id", "geom", "target_id", "target_geom"], ["id", "geom"]],
        "geom",
        "geom",
        "intersects",
    )
    column_names = [d[0] for d in connection.execute(sql).description]

    assert column_names.count("target_id") == 2
    assert column_names.count("target_geom") == 2
