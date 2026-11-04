from __future__ import annotations

import os
import re
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url


_DATABASE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def env_enabled(name: str) -> bool:
    return os.getenv(name, "0") == "1"


def env_value(name: str, default: str = "") -> str:
    return os.getenv(name, default)


def unique_entity(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex[:10]}"


def require_env_flag(flag_name: str, *, reason: str):
    return pytest.mark.skipif(not env_enabled(flag_name), reason=reason)


def ensure_test_database(url: str) -> None:
    """Create the explicitly configured MySQL/PostgreSQL integration DB if needed."""
    database_url = make_url(url)
    backend = database_url.get_backend_name()
    if backend not in {"mysql", "postgresql"}:
        return

    database = database_url.database
    if not database or not _DATABASE_NAME_RE.fullmatch(database):
        raise ValueError("Integration test URLs must use a simple database name")

    if backend == "mysql":
        admin_url = database_url.set(database=None)
        engine = create_engine(admin_url, isolation_level="AUTOCOMMIT")
        statement = text(f"CREATE DATABASE IF NOT EXISTS `{database}`")  # nosec B608
    elif backend == "postgresql":
        admin_url = database_url.set(database="postgres")
        engine = create_engine(admin_url, isolation_level="AUTOCOMMIT")
        statement = text(f'CREATE DATABASE "{database}"')  # nosec B608
    try:
        with engine.connect() as connection:
            if backend == "postgresql":
                exists = connection.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :database"), {"database": database}
                ).scalar()
                if exists:
                    return
            connection.execute(statement)
    finally:
        engine.dispose()


def drop_test_table(url: str, table_name: str) -> None:
    """Remove an integration-test table using the target dialect's quoting."""
    if not _DATABASE_NAME_RE.fullmatch(table_name):
        raise ValueError("Integration test tables must use simple identifiers")
    engine = create_engine(url)
    try:
        quoted_name = engine.dialect.identifier_preparer.quote(table_name)
        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE IF EXISTS {quoted_name}"))  # nosec B608
    finally:
        engine.dispose()
