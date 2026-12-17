import sys

from macro_harness import REPO_ROOT, render_macro

sys.path.insert(0, str(REPO_ROOT / "gems"))

from Buffer import Buffer  # noqa: E402


def _normalise(sql):
    return " ".join(sql.split())


def _documented_resolved_query():
    header = (REPO_ROOT / "macros" / "Buffer.sql").read_text().split("#}")[0]
    resolved = header.split("Resolved query")[1].split("\n", 1)[1]
    return _normalise(resolved)


def test_given_documented_example_call_when_rendered_then_sql_matches_documented_resolved_query():
    rendered = render_macro("Buffer", "Buffer", ["roads"], [], "geom_wkt", 2, "kms")

    assert _normalise(rendered) == _documented_resolved_query()


def test_given_buffer_gem_when_dialog_built_then_it_has_no_private_preview_warning():
    dialog = Buffer().dialog()

    assert "Private Preview" not in str(dialog.json())
    assert "Private Preview" not in str(dialog)
