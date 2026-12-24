from __future__ import annotations

import pytest
from sqlalchemy import inspect

from DBDuck import UDOM
from DBDuck.core.connection_manager import ConnectionManager
from DBDuck.core.exceptions import ConnectionError, QueryError, TransactionError
from DBDuck.core.transaction import TransactionManager
from DBDuck.models import CASCADE, DO_NOTHING, SET_NULL, Column, ForeignKey, Integer, String, UModel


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


def test_closing_shared_adapter_twice_releases_only_one_reference(tmp_path) -> None:
    url = f"sqlite:///{(tmp_path / 'idempotent_close.db').as_posix()}"
    manager = ConnectionManager()
    first = UDOM(db_type="sql", db_instance="sqlite", url=url)
    second = UDOM(db_type="sql", db_instance="sqlite", url=url)
    try:
        assert manager._engine_refcounts[url] == 2
        first.close()
        first.close()
        assert manager._engine_refcounts[url] == 1
        assert manager._engines[url] is second.adapter.engine
    finally:
        second.close()
    assert url not in manager._engines


def test_foreign_key_rejects_invalid_delete_actions() -> None:
    class Parent(UModel):
        id = Column(Integer, primary_key=True)

    with pytest.raises(ValueError, match="Unsupported ForeignKey"):
        ForeignKey(Parent, on_delete="REMOVE")
    with pytest.raises(ValueError, match="requires nullable=True"):
        ForeignKey(Parent, on_delete=SET_NULL)
    assert ForeignKey(Parent, on_delete=DO_NOTHING).on_delete == "NO ACTION"


def test_sqlite_enforces_declared_foreign_keys_and_on_delete(tmp_path) -> None:
    class Parent(UModel):
        class Meta:
            db_table = "release_parents"

        id = Column(Integer, primary_key=True)

    class Child(UModel):
        class Meta:
            db_table = "release_children"

        id = Column(Integer, primary_key=True)
        parent_id = ForeignKey(Parent, on_delete=CASCADE)

    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{(tmp_path / 'fk.db').as_posix()}")
    Parent.bind(db)
    Child.bind(db)
    try:
        Parent(id=1).save()
        Child(id=1, parent_id=1).save()
        with pytest.raises(Exception):
            Child(id=2, parent_id=999).save()

        db.delete("release_parents", {"id": 1})
        assert db.find("release_children") == []
        assert inspect(db.adapter.engine).get_foreign_keys("release_children")[0]["options"]["ondelete"] == "CASCADE"
    finally:
        db.close()


def test_existing_raw_table_is_reconciled_with_declared_schema(tmp_path) -> None:
    class Account(UModel):
        class Meta:
            db_table = "existing_accounts"

        id = Column(Integer, primary_key=True)
        email = Column(String, nullable=False, unique=True)

    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{(tmp_path / 'existing.db').as_posix()}")
    try:
        db.create("existing_accounts", {"id": 1, "email": "owner@example.test"})
        Account.bind(db)
        Account(id=1, email="owner@example.test").save()

        inspector = inspect(db.adapter.engine)
        assert inspector.get_pk_constraint("existing_accounts")["constrained_columns"] == ["id"]
        assert any(
            constraint["column_names"] == ["email"]
            for constraint in inspector.get_unique_constraints("existing_accounts")
        )
        with pytest.raises(Exception):
            Account(id=2, email="owner@example.test").save()
    finally:
        db.close()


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


def test_closing_sql_adapter_rolls_back_active_transaction(tmp_path) -> None:
    url = f"sqlite:///{(tmp_path / 'close_transaction.db').as_posix()}"
    db = UDOM(db_type="sql", db_instance="sqlite", url=url)
    db.begin()
    db.create("close_transaction_rows", {"id": 1})
    db.close()

    reopened = UDOM(db_type="sql", db_instance="sqlite", url=url)
    try:
        assert reopened.find("close_transaction_rows") == []
    finally:
        reopened.close()


def test_foreign_key_uses_referenced_field_type(tmp_path) -> None:
    class Parent(UModel):
        class Meta:
            db_table = "string_parents"

        id = Column(String, primary_key=True)

    class Child(UModel):
        class Meta:
            db_table = "string_children"

        id = Column(Integer, primary_key=True)
        parent_id = ForeignKey(Parent)

    db = UDOM(db_type="sql", db_instance="sqlite", url=f"sqlite:///{(tmp_path / 'string_fk.db').as_posix()}")
    Parent.bind(db)
    Child.bind(db)
    try:
        Parent(id="parent-1").save()
        Child(id=1, parent_id="parent-1").save()
        assert inspect(db.adapter.engine).get_columns("string_children")[1]["type"].__class__.__name__ == "VARCHAR"
    finally:
        db.close()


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
