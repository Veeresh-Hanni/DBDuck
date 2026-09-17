"""Core abstractions for DBDuck."""

from .adapter_router import AdapterRouter
from .exceptions import ConnectionError, DatabaseError, QueryError, TransactionError
from .mongo_connection_manager import MongoConnectionManager
from .schema import SchemaValidator
from .security import SecurityAuditor, SecurityRateLimiter, SensitiveFieldProtector
from .settings import RuntimeSettings, load_runtime_settings

__all__ = [
    "AdapterRouter",
    "ConnectionError",
    "DatabaseError",
    "MongoConnectionManager",
    "QueryError",
    "RuntimeSettings",
    "SchemaValidator",
    "SecurityAuditor",
    "SecurityRateLimiter",
    "SensitiveFieldProtector",
    "TransactionError",
    "load_runtime_settings",
]
