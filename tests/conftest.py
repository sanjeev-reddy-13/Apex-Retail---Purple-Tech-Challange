# PROMPT: Create shared pytest fixtures for FastAPI tests using isolated SQLite databases.
# CHANGES MADE: Kept the fixture minimal, set per-test environment paths, and reused the public app object.

from __future__ import annotations

import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("STORE_INTEL_DB", str(tmp_path / "test.db"))
    monkeypatch.setenv("POS_CSV_PATH", str(Path("data/pos_transactions.csv").resolve()))
    from app.main import app
    from app.storage import init_db

    init_db()
    with TestClient(app) as test_client:
        yield test_client
