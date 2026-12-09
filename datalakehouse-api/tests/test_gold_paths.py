# SPDX-License-Identifier: Apache-2.0
"""Tests for the GOLD_PATHS registry in lakehouse_query_api.py.

GOLD_PATHS is the allow-list for /query (via _get_hudi_data_sync) and the
set of temp views registered for /execute_sql (via _execute_sql_sync). It
must only expose curated gold tables and views: raw bronze (and silver)
data is un-masked and must not be reachable through these endpoints.
"""
import importlib
import sys
import types

import pytest


@pytest.fixture(scope="module")
def api(tmp_path_factory):
    # lakehouse_query_api calls findspark.init() at import time, which needs
    # a real Spark install. Stub it: these tests never start a SparkSession.
    stub = types.ModuleType("findspark")
    stub.init = lambda *a, **k: None
    saved = sys.modules.get("findspark")
    sys.modules["findspark"] = stub
    try:
        if "lakehouse_query_api" in sys.modules:
            module = importlib.reload(sys.modules["lakehouse_query_api"])
        else:
            import lakehouse_query_api as module
        yield module
    finally:
        if saved is None:
            sys.modules.pop("findspark", None)
        else:
            sys.modules["findspark"] = saved


@pytest.mark.parametrize("layer", ["bronze", "silver"])
def test_gold_paths_exclude_raw_layers(api, layer):
    marker = f"{api.WAREHOUSE_ROOT}/{layer}/"
    leaked = {name: p for name, p in api.GOLD_PATHS.items() if p.startswith(marker)}
    assert leaked == {}, f"{layer} paths exposed via GOLD_PATHS: {leaked}"


def test_gold_paths_only_gold_or_views(api):
    allowed = (f"{api.WAREHOUSE_ROOT}/gold/", f"{api.WAREHOUSE_ROOT}/views/")
    bad = {name: p for name, p in api.GOLD_PATHS.items() if not p.startswith(allowed)}
    assert bad == {}


def test_no_bronze_paths_defined(api):
    # The query API serves gold only; it has no reason to know where bronze
    # lives. Keeping such variables around invites re-adding them to GOLD_PATHS.
    bronze = sorted(
        name
        for name, value in vars(api).items()
        if isinstance(value, str) and f"{api.WAREHOUSE_ROOT}/bronze/" in value
    )
    assert bronze == []


@pytest.mark.parametrize(
    "table_name", ["alerts_bronze", "rules_bronze", "typologies_bronze"]
)
def test_query_gate_rejects_bronze_tables(api, monkeypatch, table_name):
    # Must be rejected by the registry gate before any Spark work happens.
    def _no_spark():
        raise AssertionError("get_spark() called for a non-gold table")

    monkeypatch.setattr(api, "get_spark", _no_spark)
    with pytest.raises(ValueError, match="not found in Gold registry"):
        api._get_hudi_data_sync(table_name, "tenant-a")
