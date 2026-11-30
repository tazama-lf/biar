# SPDX-License-Identifier: Apache-2.0
import sys
from unittest import mock

from api_key_auth import API_KEY_ENV
from fastapi.testclient import TestClient


def test_the_real_checksubmit_route_requires_the_key(monkeypatch):
    stubs = {
        name: mock.MagicMock()
        for name in (
            "uvicorn",
            "lakehouse_automation_pipeline",
            "spark_utils",
            "Table_ETLs",
            "Table_ETLs.views_orchestrator",
        )
    }
    monkeypatch.setenv(API_KEY_ENV, "k")
    with mock.patch.dict(sys.modules, stubs):
        sys.modules.pop("automation_orchestrator_api", None)
        from automation_orchestrator_api import app

        assert TestClient(app).post("/checksubmit", json={}).status_code == 401
