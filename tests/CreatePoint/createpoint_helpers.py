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

from CreatePoint import CreatePoint  # noqa: E402


def schema_of(**type_by_column):
    return json.dumps({"fields": [{"name": name, "dataType": {"type": data_type}} for name, data_type in type_by_column.items()]})


def point(longitude, latitude, target):
    return CreatePoint.AddMatchField(longitudeColumnName=longitude, latitudeColumnName=latitude, targetColumnName=target)


def props(*points, **kwargs):
    return CreatePoint.CreatePointProperties(addFields=list(points), **kwargs)


def make_component(properties, schema=None, has_input=True):
    inputs = [NodePort("in0-id", "in0", schema)] if has_input else []
    return Component("c1", "CreatePoint", SqlNodeMetadata("CreatePoint_1"), properties, NodePorts(inputs=inputs))


def make_context():
    return types.SimpleNamespace(
        dependencyProjectMacros={"prophecy_spatial": []},
        projectMacros=[],
        projectName="p",
        graph=types.SimpleNamespace(connections=[], nodes={}),
    )


def validation_messages(component):
    diagnostics = CreatePoint().validate(make_context(), component)
    return [d.message for d in diagnostics if d.path.startswith("component.properties")]
