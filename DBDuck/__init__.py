from importlib.metadata import PackageNotFoundError, version

from .UDOM import UDOM
from .models import (
    CASCADE,
    DO_NOTHING,
    JSON,
    RESTRICT,
    SET_NULL,
    Boolean,
    BooleanField,
    CharField,
    Column,
    DateTime,
    DateTimeField,
    Float,
    FloatField,
    ForeignKey,
    Integer,
    IntegerField,
    JSONField,
    ManyToMany,
    ManyToOne,
    OneToMany,
    OneToOne,
    String,
    TextField,
    UModel,
)
from .udom.async_udom import AsyncUDOM
from .udom.query_builder import QueryBuilder

try:
    __version__ = version("DBDuck")
except PackageNotFoundError:
    __version__ = "0.5.0"

__all__ = [
    "CASCADE",
    "DO_NOTHING",
    "JSON",
    "RESTRICT",
    "SET_NULL",
    "UDOM",
    "AsyncUDOM",
    "Boolean",
    "BooleanField",
    "CharField",
    "Column",
    "DateTime",
    "DateTimeField",
    "Float",
    "FloatField",
    "ForeignKey",
    "Integer",
    "IntegerField",
    "JSONField",
    "ManyToMany",
    "ManyToOne",
    "OneToMany",
    "OneToOne",
    "QueryBuilder",
    "String",
    "TextField",
    "UModel",
    "__version__",
]
