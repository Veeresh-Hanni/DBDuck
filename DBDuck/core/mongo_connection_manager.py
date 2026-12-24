"""Thread-safe MongoDB client manager."""

from __future__ import annotations

import threading

from typing_extensions import Self

from ..utils.logger import get_logger, log_event
from .exceptions import ConnectionError


class MongoConnectionManager:
    """Lazily creates and reuses MongoClient per URL."""

    _instance: MongoConnectionManager | None = None
    _instance_lock = threading.Lock()

    def __new__(cls) -> Self:
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._clients = {}
                    cls._instance._client_refcounts = {}
                    cls._instance._lock = threading.RLock()
                    cls._instance._logger = get_logger()
        return cls._instance

    def get_client(
        self,
        url: str,
        *,
        max_pool_size: int = 100,
        min_pool_size: int = 0,
        connect_timeout_ms: int = 3000,
        server_selection_timeout_ms: int = 3000,
    ):
        with self._lock:
            client = self._clients.get(url)
            if client is not None:
                self._client_refcounts[url] += 1
                return client
            try:
                from pymongo import MongoClient
            except Exception as exc:
                raise ConnectionError("pymongo is required for MongoDB support") from exc
            try:
                client = MongoClient(
                    url,
                    maxPoolSize=max_pool_size,
                    minPoolSize=min_pool_size,
                    connectTimeoutMS=connect_timeout_ms,
                    serverSelectionTimeoutMS=server_selection_timeout_ms,
                )
                self._clients[url] = client
                self._client_refcounts[url] = 1
                log_event(
                    self._logger,
                    20,
                    "Mongo client created",
                    event="connection.create",
                    db="mongodb",
                )
                return client
            except Exception as exc:
                raise ConnectionError(f"Failed to create Mongo client for URL {url!r}") from exc

    def close_client(self, url: str) -> None:
        """Release one adapter's reference to a cached Mongo client."""
        with self._lock:
            client = self._clients.get(url)
            if client is None:
                return
            references = self._client_refcounts.get(url, 0)
            if references > 1:
                self._client_refcounts[url] = references - 1
                return
            self._clients.pop(url, None)
            self._client_refcounts.pop(url, None)
            client.close()

    def close_all(self) -> None:
        """Close all cached Mongo clients."""
        with self._lock:
            for client in self._clients.values():
                client.close()
            self._clients.clear()
            self._client_refcounts.clear()
