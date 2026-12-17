import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "gems"))

from Buffer import Buffer  # noqa: E402
from prophecy.cb.sql.MacroBuilderBase import BasicMacroProperties, MacroParameter  # noqa: E402

ORDINARY_CALL = {
    "relation_name": "['roads']",
    "schema": "[]",
    "geometryColumnName": "'geom_wkt'",
    "distance": "2",
    "unit": "'miles'",
}


def saved_call(**texts):
    return BasicMacroProperties(
        macroName="Buffer",
        projectName="prophecy_spatial",
        parameters=[MacroParameter(name, text) for name, text in {**ORDINARY_CALL, **texts}.items()],
    )


def argument_texts(call_code):
    inner = call_code[call_code.index("Buffer(") + len("Buffer("): call_code.rindex(")")]
    return inner
