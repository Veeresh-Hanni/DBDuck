"""Thread-safe SQLAlchemy engine/session manager."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.orm import scoped_session, sessionmaker
from typing_extensions import Self

from ..utils.logger import get_logger, log_event
from .exceptions import ConnectionError


def _enable_sqlite_foreign_keys(dbapi_connection, _connection_record) -> None:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("PRAGMA foreign_keys = ON")
    finally:
        cursor.close()


@dataclass(frozen=True)
class ParsedDatabaseURL:
    """Normalized database URL details."""

    raw_url: str
    dialect: str
    host: str | None
    port: int | None
    database: str | None


class ConnectionManager:
    """Lazily creates and reuses engines/sessions per URL."""

    _instance: ConnectionManager | None = None
    _instance_lock = threading.Lock()

    def __new__(cls) -> Self:
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._engines = {}
                    cls._instance._engine_refcounts = {}
                    cls._instance._sessions = {}
                    cls._instance._lock = threading.RLock()
                    cls._instance._logger = get_logger()
        return cls._instance

    @staticmethod
    def normalize_url(url: str) -> str:
        """Normalize known driver aliases/typos in SQLAlchemy URLs."""
        if not isinstance(url, str):
            return url
        return url.replace("mysql+pymsql://", "mysql+pymysql://")

    @staticmethod
    def parse_url(url: str) -> ParsedDatabaseURL:
        """Parse and normalize SQLAlchemy-style database URL."""
        if not isinstance(url, str) or not url.strip():
            raise ConnectionError("Database URL must be a non-empty string")
        normalized_url = ConnectionManager.normalize_url(url)
        parsed = urlparse(normalized_url)
        if not parsed.scheme:
            raise ConnectionError(f"Invalid database URL: {url!r}")
        dialect = parsed.scheme.split("+", 1)[0].lower()
        database = parsed.path.lstrip("/") if parsed.path else None
        return ParsedDatabaseURL(
            raw_url=normalized_url,
            dialect=dialect,
            host=parsed.hostname,
            port=parsed.port,
            database=database or None,
        )

    @classmethod
    def is_private_sqlite_memory_url(cls, url: str) -> bool:
        """Whether an SQLite URL should create an isolated in-memory database."""
        parsed = cls.parse_url(url)
        return parsed.dialect == "sqlite" and parsed.database == ":memory:"

    def get_engine(
        self,
        url: str,
        *,
        pool_size: int = 5,
        max_overflow: int = 10,
        pool_timeout: int = 30,
        pool_recycle: int = 1800,
        pool_pre_ping: bool = True,
        echo: bool = False,
        isolated: bool = False,
    ) -> Engine:
        """Get or build an Engine for the URL with pooling."""
        url = self.normalize_url(url)
        with self._lock:
            if not isolated:
                engine = self._engines.get(url)
                if engine is not None:
                    self._engine_refcounts[url] = self._engine_refcounts.get(url, 0) + 1
                    return engine
            try:
                parsed = self.parse_url(url)
                kwargs: dict[str, Any] = {"echo": echo}
                if parsed.dialect != "sqlite":
                    kwargs.update(
                        {
                            "pool_size": pool_size,
                            "max_overflow": max_overflow,
                            "pool_timeout": pool_timeout,
                            "pool_recycle": pool_recycle,
                            "pool_pre_ping": pool_pre_ping,
                        }
                    )
                engine = create_engine(url, future=True, **kwargs)
                if parsed.dialect == "sqlite":
                    event.listen(engine, "connect", _enable_sqlite_foreign_keys)
                if not isolated:
                    self._engines[url] = engine
                    self._engine_refcounts[url] = 1
                log_event(
                    self._logger,
                    20,
                    "Database engine created",
                    event="connection.create",
                    db=parsed.dialect,
                )
                return engine
            except Exception as exc:
                raise ConnectionError(f"Failed to create engine for URL {url!r}") from exc

    def get_scoped_session(self, url: str):
        """Get scoped_session bound to the URL engine."""
        with self._lock:
            session = self._sessions.get(url)
            if session is not None:
                return session
            # A scoped session belongs to the adapter that already acquired the
            # engine.  Do not acquire a second reference merely to build it.
            engine = self._engines.get(url)
            if engine is None:
                engine = self.get_engine(url)
            factory = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)
            session = scoped_session(factory)
            self._sessions[url] = session
            return session

    def dispose_engine(self, url: str, *, engine: Engine | None = None, isolated: bool = False) -> None:
        """Release one adapter's reference and dispose only the final user."""
        url = self.normalize_url(url)
        if isolated:
            if engine is not None:
                engine.dispose()
            return
        with self._lock:
            references = self._engine_refcounts.get(url, 0)
            if references > 1:
                self._engine_refcounts[url] = references - 1
                return
            self._engine_refcounts.pop(url, None)
            session = self._sessions.pop(url, None)
            if session is not None:
                session.remove()
            engine = self._engines.pop(url, None)
            if engine is not None:
                engine.dispose()

    def dispose_all(self) -> None:
        """Dispose all cached engines and sessions."""
        with self._lock:
            for session in self._sessions.values():
                session.remove()
            self._sessions.clear()
            self._engine_refcounts.clear()
            for engine in self._engines.values():
                engine.dispose()
            self._engines.clear()
