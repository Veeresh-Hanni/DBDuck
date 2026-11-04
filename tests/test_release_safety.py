from __future__ import annotations

import pytest
from sqlalchemy import inspect

from DBDuck import UDOM
from DBDuck.core.connection_manager import ConnectionManager
from DBDuck.core.exceptions import ConnectionError, QueryError, TransactionError
from DBDuck.core.transaction import TransactionManager
from DBDuck.models import Column, ForeignKey, Integer, String, UModel


def test_compat_model_first_write_creates_declared_constraints(tmp_path) -> None:
    class Account(UModel):
        class Meta:
            db_table = "release_accounts"

        id = Column(Integer, primary_key=True)
        email = Column(String, nullable=False, unique=True)

    class Invoice(UModel):
        class Meta:
            db_table = "release_invoices"

        id = Column(Integer, primary_key=True)
        account_id = ForeignKey(Account)

    db_file = tmp_path / "declared_schema.db"
    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{db_file.as_posix()}")
    Account.bind(db)
    Invoice.bind(db)

    try:
        Account(id=1, email="owner@example.test").save()
        Invoice(id=1, account_id=1).save()

        inspector = inspect(db.adapter.engine)
        account_columns = {column["name"]: column for column in inspector.get_columns("release_accounts")}
        assert account_columns["id"]["primary_key"] == 1
        assert account_columns["email"]["nullable"] is False
        assert any("email" in constraint["column_names"] for constraint in inspector.get_unique_constraints("release_accounts"))
        assert inspector.get_foreign_keys("release_invoices")[0]["referred_table"] == "release_accounts"

        with pytest.raises(Exception):
            Account(id=2, email="owner@example.test").save()
    finally:
        db.close()


def test_closing_one_shared_udom_does_not_dispose_another_instance(tmp_path) -> None:
    url = f"sqlite:///{(tmp_path / 'shared.db').as_posix()}"
    first = UDOM(db_type="sql", db_instance="sqlite", url=url)
    second = UDOM(db_type="sql", db_instance="sqlite", url=url)
    try:
        first.create("shared_connection_rows", {"id": 1, "value": "kept"})
        first.close()
        assert second.find("shared_connection_rows", where={"id": 1}) == [{"id": 1, "value": "kept"}]
    finally:
        second.close()
        ConnectionManager().dispose_engine(url)


def test_transaction_context_preserves_commit_error() -> None:
    manager = TransactionManager(engine=object())
    manager.begin = lambda: object()  # type: ignore[method-assign]

    def fail_commit() -> None:
        raise TransactionError("Commit failed")

    def unexpected_rollback() -> None:
        pytest.fail("rollback must not run after a failed commit")

    manager.commit = fail_commit  # type: ignore[method-assign]
    manager.rollback = unexpected_rollback  # type: ignore[method-assign]

    with pytest.raises(TransactionError, match="Commit failed"):
        with manager.transaction():
            pass


@pytest.mark.parametrize(
    ("db_type", "db_instance", "url", "exception"),
    [
        ("nosql", "redis", "redis://localhost:6379", QueryError),
        ("graph", "neo4j", None, ConnectionError),
        ("ai", "openai", None, QueryError),
    ],
)
def test_unimplemented_backends_fail_instead_of_simulating_success(db_type, db_instance, url, exception) -> None:
    db = UDOM(db_type=db_type, db_instance=db_instance, url=url)
    with pytest.raises(exception):
        db.create("records", {"id": 1})
