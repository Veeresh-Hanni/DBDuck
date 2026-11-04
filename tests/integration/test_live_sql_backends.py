from __future__ import annotations

import pytest

from DBDuck import UDOM

from ._helpers import drop_test_table, ensure_test_database, env_value, require_env_flag, unique_entity


LIVE_SQL_CASES = [
    pytest.param(
        "mysql",
        lambda: env_value("MYSQL_TEST_URL", "mysql+pymysql://username:pass@localhost:3306/dbduck_test"),
        id="mysql",
        marks=require_env_flag("RUN_MYSQL_INTEGRATION", reason="Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration"),
    ),
    pytest.param(
        "postgres",
        lambda: env_value(
            "POSTGRES_TEST_URL", "postgresql+psycopg2://username:pass@localhost:5432/dbduck_test"
        ),
        id="postgres",
        marks=require_env_flag("RUN_POSTGRES_INTEGRATION", reason="Set RUN_POSTGRES_INTEGRATION=1 to run PostgreSQL integration"),
    ),
]


@pytest.mark.parametrize(("db_instance", "url_factory"), LIVE_SQL_CASES)
def test_live_sql_backend_crud_and_transaction(db_instance: str, url_factory) -> None:
    """Exercise the public UDOM API against a real server, not SQLite emulation."""
    url = url_factory()
    ensure_test_database(url)
    db = UDOM(db_type="sql", db_instance=db_instance, url=url)
    entity = unique_entity(f"it_live_{db_instance}_records")

    try:
        created = db.create(entity, {"id": 1, "name": "before"})
        assert created["rows_affected"] == 1
        assert db.find(entity, where={"id": 1}) == [{"id": 1, "name": "before"}]

        with db.transaction():
            updated = db.update(entity, {"name": "after"}, {"id": 1})
            assert updated["rows_affected"] == 1

        assert db.find(entity, where={"id": 1}) == [{"id": 1, "name": "after"}]
        assert db.delete(entity, {"id": 1})["rows_affected"] == 1
        assert db.count(entity) == 0
    finally:
        try:
            drop_test_table(url, entity)
        finally:
            db.close()
