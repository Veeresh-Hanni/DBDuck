from __future__ import annotations

import pytest

from DBDuck import UDOM
from DBDuck.core.exceptions import QueryError


def test_unimplemented_nosql_backend_fails_explicitly(monkeypatch) -> None:
    db = UDOM(db_type="nosql", db_instance="redis", url="redis://localhost:6379")

    def _no_convert(_uql):
        raise AssertionError("convert_uql must not be called for direct NoSQL CRUD path")

    monkeypatch.setattr(db.adapter, "convert_uql", _no_convert)

    with pytest.raises(QueryError, match="only mongodb"):
        db.create("events", {"ok": True, "type": "login"})


def test_unimplemented_nosql_bulk_create_fails_explicitly(monkeypatch) -> None:
    db = UDOM(db_type="nosql", db_instance="redis", url="redis://localhost:6379")

    def _no_convert(_uql):
        raise AssertionError("convert_uql must not be called for direct NoSQL CRUD path")

    monkeypatch.setattr(db.adapter, "convert_uql", _no_convert)
    with pytest.raises(QueryError, match="only mongodb"):
        db.create_many("events", [{"ok": True}, {"ok": False}])
