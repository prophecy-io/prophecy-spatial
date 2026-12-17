import sys

from macro_harness import REPO_ROOT

sys.path.insert(0, str(REPO_ROOT / "gems"))

from Buffer import Buffer


def test_given_buffer_gem_when_dialog_built_then_it_has_no_private_preview_warning():
    dialog = Buffer().dialog()

    assert "Private Preview" not in str(dialog.json())
    assert "Private Preview" not in str(dialog)
