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

import macro_harness  # noqa: E402
from SpatialMatch import SpatialMatch  # noqa: E402


def schema_of(*names):
    return json.dumps({"fields": [{"name": n, "dataType": {"type": "string"}} for n in names]})


def make_component(properties, source_schema=None, target_schema=None):
    inputs = [
        NodePort("in0-id", "in0", source_schema),
        NodePort("in1-id", "in1", target_schema),
    ]
    return Component(
        "c1", "SpatialMatch", SqlNodeMetadata("SpatialMatch_1"), properties, NodePorts(inputs=inputs)
    )


def make_context(upstream_labels=("points", "regions")):
    nodes = {}
    connections = []
    for index, label in enumerate(upstream_labels):
        if label is None:
            continue
        nodes[f"n{index}"] = SqlNodeMetadata(label)
        connections.append(types.SimpleNamespace(source=f"n{index}", targetPort=f"in{index}-id"))
    return types.SimpleNamespace(
        dependencyProjectMacros={"prophecy_spatial": []},
        projectMacros=[],
        projectName="p",
        graph=types.SimpleNamespace(connections=connections, nodes=nodes),
    )


def props(**kwargs):
    return SpatialMatch.SpatialMatchProperties(**kwargs)


def render_spatial_match(*args, quote_char='"'):
    macro_harness._Adapter.quote = staticmethod(lambda name: quote_char + name + quote_char)
    return macro_harness.render_macro("SpatialMatch", "SpatialMatch", *args)
