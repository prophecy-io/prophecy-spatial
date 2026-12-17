import json
import sys
import types
from pathlib import Path

import jinja2
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "gems"))

from prophecy.cb.sql.Component import (  # noqa: E402
    BasicMacroProperties,
    Component,
    MacroParameter,
    NodePort,
    NodePorts,
    SqlNodeMetadata,
)

from Distance import Distance  # noqa: E402

MACRO_SOURCE = (ROOT / "macros" / "Distance.sql").read_text()


def schema_of(*names):
    return json.dumps({"fields": [{"name": n, "dataType": {"type": "string"}} for n in names]})


def make_component(properties, schema=None, has_input=True):
    inputs = [NodePort("in0-id", "in0", schema)] if has_input else []
    return Component(
        "c1", "Distance", SqlNodeMetadata("Distance_1"), properties, NodePorts(inputs=inputs)
    )


def make_context():
    return types.SimpleNamespace(
        dependencyProjectMacros={"prophecy_spatial": []},
        projectMacros=[],
        projectName="p",
        graph=types.SimpleNamespace(connections=[], nodes={}),
    )


def props(**kwargs):
    return Distance.DistanceProperties(**kwargs)


def macro_parameters(**values):
    return BasicMacroProperties(
        macroName="Distance",
        projectName="prophecy_spatial",
        parameters=[MacroParameter(k, v) for k, v in values.items()],
    )


class _Exceptions:
    def raise_compiler_error(self, message):
        raise RuntimeError(message)


def render_distance(*args):
    env = jinja2.Environment()
    module = env.from_string(
        MACRO_SOURCE, globals={"exceptions": _Exceptions(), "adapter": None}
    ).module
    return module.default__Distance(*args)


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("distance-tests")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()
