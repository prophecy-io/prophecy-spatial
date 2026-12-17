import pytest

import macro_harness


@pytest.fixture(autouse=True)
def databricks_quoting(monkeypatch):
    monkeypatch.setattr(macro_harness._Adapter, "quote", staticmethod(lambda name: f"`{name}`"), raising=False)
