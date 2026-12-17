import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "gems"))
from PolyBuild import PolyBuild
from prophecy.cb.server.base.ComponentBuilderBase import SeverityLevelEnum
from prophecy.cb.sql.MacroBuilderBase import MacroSpec

SCHEMA = {"fields": [{"name": n} for n in ("lon", "lat", "g", "seq")]}
LON_PATH = "component.properties.longitudeColumnName"
LAT_PATH = "component.properties.latitudeColumnName"
SEQ_PATH = "component.properties.sequenceColumnName"


@pytest.fixture(autouse=True)
def stub_base_validate(monkeypatch):
    monkeypatch.setattr(MacroSpec, "validate", lambda self, context, component: [])


def validate(schema=SCHEMA, has_input=True, lon="lon", lat="lat", group="g", sequence="seq"):
    inputs = [SimpleNamespace(schema=schema)] if has_input else []
    component = SimpleNamespace(
        properties=SimpleNamespace(
            longitudeColumnName=lon,
            latitudeColumnName=lat,
            groupColumnName=group,
            sequenceColumnName=sequence,
        ),
        ports=SimpleNamespace(inputs=inputs),
    )
    return PolyBuild().validate(None, component)


def summary(diagnostics):
    return [(d.path, d.severity, d.message) for d in diagnostics]


def test_given_full_valid_config_when_validate_then_no_diagnostics():
    assert validate() == []


def test_given_no_input_port_when_validate_then_no_exception_and_no_diagnostics():
    assert validate(has_input=False) == []


@pytest.mark.parametrize("schema", [None, "", "not json", "{}", {}])
def test_given_unusable_schema_when_validate_then_no_exception_and_no_diagnostics(schema):
    assert validate(schema=schema) == []


@pytest.mark.parametrize("schema", [None, "", "not json", "{}"])
def test_given_unusable_schema_and_missing_lon_when_validate_then_only_required_error(schema):
    diagnostics = validate(schema=schema, lon="")
    assert summary(diagnostics) == [
        (LON_PATH, SeverityLevelEnum.Error, "Please select the longitude column")
    ]


@pytest.mark.parametrize("as_json_string", [False, True])
def test_given_column_missing_from_schema_when_validate_then_not_present_error(as_json_string):
    schema = json.dumps(SCHEMA) if as_json_string else SCHEMA
    diagnostics = validate(schema=schema, lon="x")
    assert summary(diagnostics) == [
        (LON_PATH, SeverityLevelEnum.Error, "Selected longitude column x is not present in input schema.")
    ]


@pytest.mark.parametrize("blank", ["", "   "])
def test_given_blank_longitude_when_validate_then_asks_to_select_longitude(blank):
    diagnostics = validate(lon=blank)
    assert summary(diagnostics) == [
        (LON_PATH, SeverityLevelEnum.Error, "Please select the longitude column")
    ]


@pytest.mark.parametrize("blank", ["", "   "])
def test_given_blank_latitude_when_validate_then_asks_to_select_latitude(blank):
    diagnostics = validate(lat=blank)
    assert summary(diagnostics) == [
        (LAT_PATH, SeverityLevelEnum.Error, "Please select the latitude column")
    ]


@pytest.mark.parametrize("blank", ["", "   "])
def test_given_blank_group_when_validate_then_no_diagnostics(blank):
    assert validate(group=blank) == []


@pytest.mark.parametrize("blank", ["", "   ", None])
def test_given_empty_sequence_when_validate_then_exactly_one_warning(blank):
    diagnostics = validate(sequence=blank)
    assert len(diagnostics) == 1
    assert diagnostics[0].path == SEQ_PATH
    assert diagnostics[0].severity == SeverityLevelEnum.Warning
    assert "No Sequence Field selected" in diagnostics[0].message
