import json
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "gems"))

from prophecy.cb.sql.Component import (  # noqa: E402
    Component,
    NodePort,
    NodePorts,
    SqlNodeMetadata,
)

from Buffer import Buffer  # noqa: E402


def schema_of(*names):
    return json.dumps({"fields": [{"name": n, "dataType": {"type": "string"}} for n in names]})


def make_component(properties, schema=None, has_input=True):
    inputs = [NodePort("in0-id", "in0", schema)] if has_input else []
    return Component(
        "c1", "Buffer", SqlNodeMetadata("Buffer_1"), properties, NodePorts(inputs=inputs)
    )


def make_context():
    return types.SimpleNamespace(
        dependencyProjectMacros={"prophecy_spatial": []},
        projectMacros=[],
        projectName="p",
        graph=types.SimpleNamespace(connections=[], nodes={}),
    )


def props(**kwargs):
    return Buffer.BufferProperties(**kwargs)
