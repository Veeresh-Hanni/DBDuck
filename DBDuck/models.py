"""Django-style declarative model compatibility on top of DBDuck UModel."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any, get_type_hints

from sqlalchemy import UniqueConstraint, inspect as sa_inspect

from DBDuck.core.exceptions import QueryError
from DBDuck.udom.models.umodel import UModel as _CoreUModel

_UNSET = object()
CASCADE = "CASCADE"
SET_NULL = "SET_NULL"
RESTRICT = "RESTRICT"
DO_NOTHING = "DO_NOTHING"


def _sql_on_delete(action: str | None) -> str | None:
    """Validate and translate a public delete action to SQL syntax."""
    if action is None:
        return None
    normalized = str(action).strip().upper().replace(" ", "_")
    actions = {
        CASCADE: "CASCADE",
        SET_NULL: "SET NULL",
        RESTRICT: "RESTRICT",
        DO_NOTHING: "NO ACTION",
        "NO_ACTION": "NO ACTION",
    }
    if normalized not in actions:
        raise ValueError(f"Unsupported ForeignKey on_delete action: {action!r}")
    return actions[normalized]


def _clear_related_cache(instance) -> None:
    instance.__dict__.pop("_udom_related_cache", None)


class _TypeSpec:
    python_type: Any = Any

    def __init__(self, *_args: Any, **_kwargs: Any) -> None:
        pass


class String(_TypeSpec):
    python_type = str

    def __init__(self, length: int | None = 255, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.length = length


class Integer(_TypeSpec):
    python_type = int


class Float(_TypeSpec):
    python_type = float


class Boolean(_TypeSpec):
    python_type = bool


class JSON(_TypeSpec):
    python_type = dict


class DateTime(_TypeSpec):
    """Native datetime model type.

    ISO-8601 strings are accepted at the model boundary and normalized to
    :class:`datetime.datetime` during validation.  ``auto_now_add`` supplies
    a value for new model instances, while ``auto_now`` refreshes the value
    whenever the instance is saved or updated.
    """

    python_type = datetime

    def __init__(self, *, auto_now: bool = False, auto_now_add: bool = False, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        if auto_now and auto_now_add:
            raise ValueError("DateTime cannot use both auto_now and auto_now_add")
        self.auto_now = bool(auto_now)
        self.auto_now_add = bool(auto_now_add)


class AutoField(_TypeSpec):
    python_type = int


class Column:
    """Declarative field descriptor for Django-style model definitions."""

    def __init__(
        self,
        type_: Any,
        *,
        primary_key: bool = False,
        auto: bool = False,
        nullable: bool = False,
        default: Any = _UNSET,
        server_default: Any = _UNSET,
        unique: bool = False,
    ) -> None:
        if auto and _resolve_python_type(type_) is not int:
            raise TypeError("auto=True is supported only for integer fields")
        self.type_ = type_
        # An auto-generated numeric key is necessarily the table primary key.
        self.auto = bool(auto)
        self.primary_key = bool(primary_key or self.auto)
        self.nullable = False if self.auto else bool(nullable)
        self.default = default
        self.server_default = server_default
        self.unique = bool(unique)
        self.name: str | None = None

    def __set_name__(self, owner, name: str) -> None:
        self.name = name

    def _default_value(self) -> Any:
        if self.default is _UNSET:
            type_spec = self.type_
            if isinstance(type_spec, DateTime) and type_spec.auto_now_add:
                return datetime.now()
            return _UNSET
        if callable(self.default):
            return self.default()
        return self.default

    def __get__(self, instance, owner):
        if instance is None:
            return self
        if self.name in instance.__dict__:
            return instance.__dict__[self.name]
        value = self._default_value()
        if value is _UNSET:
            raise AttributeError(self.name or "field")
        instance.__dict__[self.name] = value
        return value

    def __set__(self, instance, value: Any) -> None:
        _clear_related_cache(instance)
        instance.__dict__[self.name] = value

    def __str__(self) -> str:
        return str(self.name or "")

    def __repr__(self) -> str:
        return str(self)

    def __neg__(self) -> str:
        return f"-{self}"


class Index:
    """Declarative database index definition.

    Fields may be strings or ``Column`` descriptors. Prefix a field with ``-``
    for descending order.
    """

    def __init__(
        self,
        *fields: str | Column,
        name: str | None = None,
        unique: bool = False,
        **options: Any,
    ) -> None:
        if not fields:
            raise ValueError("Index requires at least one field")
        self.fields = tuple(str(field).strip() for field in fields)
        if any(not field or field == "-" for field in self.fields):
            raise ValueError("Index fields must be non-empty")
        self.name = name
        self.unique = bool(unique)
        self.options = options


def _resolve_python_type(type_spec: Any) -> Any:
    if isinstance(type_spec, _TypeSpec):
        return type_spec.python_type
    if isinstance(type_spec, type) and issubclass(type_spec, _TypeSpec):
        return type_spec.python_type
    if isinstance(type_spec, type):
        return type_spec
    if hasattr(type_spec, "python_type"):
        return type_spec.python_type
    return Any


def _annotation_for_column(column: Column) -> Any:
    base = _resolve_python_type(column.type_)
    if column.nullable or column.auto:
        return base | None
    return base


class _ModelMeta(type):
    def __new__(mcls, name: str, bases: tuple[type, ...], namespace: dict[str, Any]):
        annotations = dict(namespace.get("__annotations__", {}))
        inherited: dict[str, Column] = {}
        for base in bases:
            inherited.update(getattr(base, "__columns__", {}))

        current: dict[str, Column] = {}
        for field_name, value in namespace.items():
            if isinstance(value, Column):
                current[field_name] = value
                if field_name not in annotations:
                    annotations[field_name] = _annotation_for_column(value)

        all_columns = {**inherited, **current}
        namespace["__annotations__"] = annotations
        namespace["__columns__"] = all_columns
        namespace["__pk_field__"] = next((k for k, v in all_columns.items() if getattr(v, "primary_key", False)), None)

        meta = namespace.get("Meta")
        if meta is not None and hasattr(meta, "db_table") and "__table__" not in namespace and "__entity__" not in namespace:
            namespace["__table__"] = str(meta.db_table)

        cls = super().__new__(mcls, name, bases, namespace)
        cls.objects = Manager(cls)
        return cls


class Manager:
    """Small Django-style manager facade over the bound UModel class."""

    def __init__(self, model_cls: type[UModel]) -> None:
        self.model_cls = model_cls

    def all(self):
        return self.model_cls.find()

    def filter(self, **kwargs: Any):
        return self.model_cls.find(where=kwargs or None)

    def get(self, **kwargs: Any):
        obj = self.model_cls.find_one(where=kwargs or None)
        if obj is None:
            raise QueryError(f"{self.model_cls.__name__} matching query does not exist")
        return obj

    def create(self, **kwargs: Any):
        instance = self.model_cls(**kwargs)
        instance.save()
        return instance

    def count(self, **kwargs: Any) -> int:
        return self.model_cls.count(where=kwargs or None)

    def bulk_create(self, objs: list[UModel | dict[str, Any]]):
        return self.model_cls.bulk_create(objs)

    def get_or_create(self, defaults: dict[str, Any] | None = None, **lookup: Any):
        obj = self.model_cls.find_one(where=lookup or None)
        if obj is not None:
            return obj, False
        payload = {**lookup, **(defaults or {})}
        created = self.model_cls(**payload)
        created.save()
        return created, True

    def update_or_create(self, defaults: dict[str, Any] | None = None, **lookup: Any):
        obj = self.model_cls.find_one(where=lookup or None)
        if obj is not None:
            update_payload = dict(defaults or {})
            if update_payload:
                obj.update(data=update_payload, where=lookup)
                for key, value in update_payload.items():
                    setattr(obj, key, value)
            return obj, False
        payload = {**lookup, **(defaults or {})}
        created = self.model_cls(**payload)
        created.save()
        return created, True


class UModel(_CoreUModel, metaclass=_ModelMeta):
    """UModel compatibility class with declarative Column fields."""

    __columns__: dict[str, Column] = {}
    __indexes__: list[Index] = []

    def __init__(self, **kwargs: Any) -> None:
        for name, column in self.__columns__.items():
            if name in kwargs:
                setattr(self, name, kwargs.pop(name))
                continue
            default = column._default_value()
            if default is not _UNSET:
                setattr(self, name, default)
        super().__init__(**kwargs)

    def _apply_auto_now_fields(self) -> None:
        """Refresh declarative DateTime fields configured with ``auto_now``."""
        for name, column in self.__columns__.items():
            type_spec = column.type_
            if isinstance(type_spec, DateTime) and type_spec.auto_now:
                setattr(self, name, datetime.now())

    @classmethod
    def _ensure_declared_sql_schema(cls, resolved) -> None:
        """Create the declared SQL schema before a compatibility-model write.

        Payload-based table inference cannot represent primary keys, foreign
        keys, uniqueness, nullability, defaults, or custom auto-ID columns.
        """
        if not cls.__columns__:
            return
        if getattr(resolved, "db_type", None) != "sql":
            return
        engine = getattr(getattr(resolved, "adapter", None), "engine", None)
        if engine is None:
            return
        try:
            existing_tables = set(sa_inspect(engine).get_table_names())
        except Exception:
            return
        # A table constructed for one model has its own SQLAlchemy MetaData.
        # Build metadata for the model and its FK dependencies together so a
        # first write to a child model can create a real FK constraint.
        pending = [cls]
        model_classes: list[type[UModel]] = []
        while pending:
            model_cls = pending.pop()
            if model_cls in model_classes:
                continue
            model_classes.append(model_cls)
            for column in getattr(model_cls, "__columns__", {}).values():
                if isinstance(column, ForeignKey):
                    pending.append(column.to)

        from DBDuck.alembic_support import build_metadata_from_models

        metadata = build_metadata_from_models(model_classes)
        # Reconcile existing FK targets before creating their dependants.  A
        # payload-created parent table can otherwise make child FK creation
        # silently fail or create an incompatible schema.
        existing_models = [model_cls for model_cls in model_classes if model_cls.get_name() in existing_tables]
        if existing_models:
            cls._synchronize_declared_sql_schema(engine, metadata, existing_models)
        metadata.create_all(bind=engine, checkfirst=True)
        for model_cls in model_classes:
            table_name = model_cls.get_name()
            if table_name not in existing_tables:
                model_cls._ensure_schema_history_table(engine)
                model_cls._record_schema_migration(engine, operation="create_table", details={"table": table_name})

    @staticmethod
    def _synchronize_declared_sql_schema(engine, metadata, model_classes) -> None:
        """Rebuild existing tables when their declared constraints are missing."""
        from alembic.migration import MigrationContext
        from alembic.operations import Operations
        from sqlalchemy import PrimaryKeyConstraint

        inspector = sa_inspect(engine)
        with engine.begin() as connection:
            context = MigrationContext.configure(
                connection,
                opts={"compare_type": True, "render_as_batch": connection.dialect.name == "sqlite"},
            )
            operations = Operations(context)
            for model_cls in reversed(model_classes):
                table_name = model_cls.get_name()
                if table_name not in inspector.get_table_names():
                    continue
                target = metadata.tables[table_name]
                columns = {column["name"]: column for column in inspector.get_columns(table_name)}
                primary_key = tuple(inspector.get_pk_constraint(table_name).get("constrained_columns") or ())
                target_primary_key = tuple(column.name for column in target.primary_key.columns)
                unique_sets = {
                    tuple(constraint.get("column_names") or ())
                    for constraint in inspector.get_unique_constraints(table_name)
                }
                unique_sets.update(
                    tuple(index["column_names"] or ())
                    for index in inspector.get_indexes(table_name)
                    if index.get("unique")
                )
                target_unique_sets = {
                    tuple(column.name for column in constraint.columns)
                    for constraint in target.constraints
                    if isinstance(constraint, UniqueConstraint)
                }
                foreign_keys = {
                    (
                        tuple(foreign_key.get("constrained_columns") or ()),
                        foreign_key.get("referred_table"),
                        tuple(foreign_key.get("referred_columns") or ()),
                        (foreign_key.get("options") or {}).get("ondelete"),
                    )
                    for foreign_key in inspector.get_foreign_keys(table_name)
                }
                target_foreign_keys = {
                    (
                        tuple(constraint.column_keys),
                        constraint.referred_table,
                        tuple(constraint.elements[0].target_fullname.rsplit(".", 1)[-1:]),
                        constraint.ondelete,
                    )
                    for constraint in target.foreign_key_constraints
                }
                nullable_changes = [
                    column.name
                    for column in target.columns
                    if column.name in columns and columns[column.name]["nullable"] != column.nullable
                ]
                missing_unique = target_unique_sets - unique_sets
                missing_foreign_keys = target_foreign_keys - foreign_keys
                needs_primary_key = primary_key != target_primary_key
                existing_index_names = {index.get("name") for index in inspector.get_indexes(table_name)}
                missing_indexes = [
                    index
                    for index in target.indexes
                    if index.name not in existing_index_names
                ]
                if not (
                    nullable_changes
                    or missing_unique
                    or missing_foreign_keys
                    or needs_primary_key
                    or missing_indexes
                ):
                    continue

                table_args = ()
                if needs_primary_key and target_primary_key:
                    table_args = (PrimaryKeyConstraint(*target_primary_key),)
                with operations.batch_alter_table(
                    table_name,
                    recreate="always",
                    table_args=table_args,
                ) as batch:
                    for column_name in nullable_changes:
                        batch.alter_column(
                            column_name,
                            nullable=target.columns[column_name].nullable,
                            existing_nullable=columns[column_name]["nullable"],
                            existing_type=columns[column_name]["type"],
                        )
                    for index, column_names in enumerate(sorted(missing_unique)):
                        batch.create_unique_constraint(
                            f"uq_{table_name}_{'_'.join(column_names)}_{index}",
                            list(column_names),
                        )
                    for index, (local_columns, referred_table, referred_columns, ondelete) in enumerate(
                        sorted(missing_foreign_keys)
                    ):
                        batch.create_foreign_key(
                            f"fk_{table_name}_{'_'.join(local_columns)}_{index}",
                            referred_table,
                            list(local_columns),
                            list(referred_columns),
                            ondelete=ondelete,
                        )
                for index in missing_indexes:
                    operations.create_index(
                        index.name,
                        table_name,
                        [column.name for column in index.columns],
                        unique=index.unique,
                    )

    @classmethod
    def pk_field(cls) -> str | None:
        return getattr(cls, "__pk_field__", None)

    @property
    def pk(self) -> Any:
        field = self.__class__.pk_field()
        return getattr(self, field) if field and hasattr(self, field) else None

    def save(self, db=None):
        self._apply_auto_now_fields()
        pk_field = self.__class__.pk_field()
        resolved = self._resolve_instance_db(db)
        self.__class__._ensure_declared_sql_schema(resolved)
        if pk_field and hasattr(self, pk_field):
            pk_value = getattr(self, pk_field)
            if pk_value is not None:
                engine = getattr(getattr(resolved, "adapter", None), "engine", None)
                table_exists = False
                if engine is not None:
                    try:
                        table_exists = self.get_name() in set(sa_inspect(engine).get_table_names())
                    except Exception:
                        table_exists = False
                if table_exists:
                    existing = self.__class__.find_one(where={pk_field: pk_value}, db=resolved)
                    if existing is not None:
                        return self.update(data=self.to_dict(), where={pk_field: pk_value}, db=resolved)
        result = super().save(db=resolved)
        if pk_field and self.__columns__[pk_field].auto and not getattr(self, pk_field, None):
            generated_id = result.get("inserted_id") if isinstance(result, dict) else None
            if generated_id is not None:
                setattr(self, pk_field, generated_id)
        return result

    @classmethod
    def bulk_create(cls, rows, db=None):
        resolved = cls._resolve_db(db)
        cls._ensure_declared_sql_schema(resolved)
        return super().bulk_create(rows, db=resolved)

    def update(self, data: dict[str, Any] | None = None, where=None, db=None):
        payload = dict(data) if data is not None else None
        for name, column in self.__columns__.items():
            type_spec = column.type_
            if isinstance(type_spec, DateTime) and type_spec.auto_now:
                value = datetime.now()
                setattr(self, name, value)
                if payload is not None:
                    payload[name] = value
        return super().update(data=payload, where=where, db=db)

    def refresh_from_db(self, db=None) -> UModel:
        pk_field = self.__class__.pk_field()
        if not pk_field or not hasattr(self, pk_field):
            raise QueryError("refresh_from_db requires a primary key field")
        pk_value = getattr(self, pk_field)
        fresh = self.__class__.find_one(where={pk_field: pk_value}, db=db)
        if fresh is None:
            raise QueryError(f"{self.__class__.__name__} matching query does not exist")
        for key, value in fresh.to_dict(include_none=True).items():
            setattr(self, key, value)
        return self

    def related(self, relation: str | ForeignKey | ManyToOne | OneToOne, db=None) -> Any:
        """Fetch one related model through a ForeignKey, ManyToOne, or OneToOne relation."""
        resolved = self._resolve_instance_db(db)
        descriptor = self._resolve_relation_descriptor(relation)

        cached = self._cached_relation_result(descriptor)
        if cached is not _UNSET:
            return cached

        if isinstance(descriptor, ForeignKey):
            if not descriptor.name or not hasattr(self, descriptor.name):
                return None
            local_value = getattr(self, descriptor.name)
            if local_value is None:
                return None
            target_cls = descriptor.to
            value = target_cls.find_one(where={descriptor.to_field: local_value}, db=resolved)
            return self._cache_relation_result(descriptor, value)

        if isinstance(descriptor, ManyToOne):
            if not hasattr(self, descriptor.fk_field):
                return None
            local_value = getattr(self, descriptor.fk_field)
            if local_value is None:
                return None
            target_cls = _resolve_model_ref(descriptor.to_ref)
            value = target_cls.find_one(where={descriptor.to_field: local_value}, db=resolved)
            return self._cache_relation_result(descriptor, value)

        if isinstance(descriptor, OneToOne):
            if not hasattr(self, descriptor.local_key):
                return None
            local_value = getattr(self, descriptor.local_key)
            if local_value is None:
                return None
            target_cls = _resolve_model_ref(descriptor.to_ref)
            value = target_cls.find_one(where={descriptor.foreign_key: local_value}, db=resolved)
            return self._cache_relation_result(descriptor, value)

        raise QueryError("related supports ForeignKey, ManyToOne, and OneToOne relations")

    def many_related(self, relation: str | OneToMany | ManyToMany, db=None) -> list[Any]:
        """Fetch many related models through a OneToMany or ManyToMany relation."""
        resolved = self._resolve_instance_db(db)
        descriptor = self._resolve_relation_descriptor(relation)

        cached = self._cached_relation_result(descriptor)
        if cached is not _UNSET:
            return cached

        if isinstance(descriptor, OneToMany):
            if not hasattr(self, descriptor.local_key):
                return []
            local_value = getattr(self, descriptor.local_key)
            if local_value is None:
                return []
            target_cls = _resolve_model_ref(descriptor.to_ref)
            value = target_cls.find(where={descriptor.foreign_key: local_value}, order_by=descriptor.order_by, db=resolved)
            return self._cache_relation_result(descriptor, value)

        if isinstance(descriptor, ManyToMany):
            if not hasattr(self, descriptor.local_key):
                return []
            local_value = getattr(self, descriptor.local_key)
            if local_value is None:
                return []
            through_cls = _resolve_model_ref(descriptor.through_ref)
            links = through_cls.find(where={descriptor.from_key: local_value}, db=resolved)
            target_ids = [getattr(link, descriptor.to_key) for link in links if hasattr(link, descriptor.to_key)]
            target_cls = _resolve_model_ref(descriptor.to_ref)
            value = _fetch_many_by_ids(target_cls, descriptor.to_field, target_ids, db=resolved)
            return self._cache_relation_result(descriptor, value)

        raise QueryError("many_related supports OneToMany and ManyToMany relations")

    def _cached_relation_result(self, descriptor) -> Any:
        cache = getattr(self, "_udom_related_cache", {})
        if isinstance(descriptor, _Relation):
            name = descriptor._cache_key(self.__class__)
            return cache.get(name, _UNSET) if name else _UNSET
        if isinstance(descriptor, ForeignKey) and descriptor.name:
            return cache.get(descriptor.name, _UNSET)
        return _UNSET

    def _cache_relation_result(self, descriptor, value: Any) -> Any:
        cache = self.__dict__.setdefault("_udom_related_cache", {})
        if isinstance(descriptor, _Relation):
            name = descriptor._cache_key(self.__class__)
            if name:
                cache[name] = value
        elif isinstance(descriptor, ForeignKey) and descriptor.name:
            cache[descriptor.name] = value
            for name, candidate in vars(self.__class__).items():
                if isinstance(candidate, ManyToOne) and candidate.fk_field == descriptor.name:
                    cache[name] = value
        return value

    @classmethod
    def _resolve_relation_descriptor(cls, relation: str | _Relation | ForeignKey):
        if isinstance(relation, (ForeignKey, _Relation)):
            return relation
        relation_name = str(relation).strip()
        if not relation_name:
            raise QueryError("relation must be a non-empty relation name")
        if relation_name in cls.__columns__ and isinstance(cls.__columns__[relation_name], ForeignKey):
            return cls.__columns__[relation_name]
        descriptor = getattr(cls, relation_name, None)
        if isinstance(descriptor, (ForeignKey, _Relation)):
            return descriptor
        raise QueryError(f"{relation_name!r} is not a relation on {cls.__name__}")


class ForeignKey(Column):
    """Foreign key field storing referenced object key value."""

    def __init__(
        self,
        to: type[UModel],
        *,
        on_delete: str = RESTRICT,
        to_field: str = "id",
        nullable: bool = False,
        default: Any = _UNSET,
    ) -> None:
        sql_on_delete = _sql_on_delete(on_delete)
        if sql_on_delete == "SET NULL" and not nullable:
            raise ValueError("ForeignKey(on_delete=SET_NULL) requires nullable=True")
        super().__init__(_foreign_key_type(to, to_field), nullable=nullable, default=default)
        self.to = to
        self.to_field = to_field
        self.on_delete = sql_on_delete

    def __set__(self, instance, value: Any) -> None:
        _clear_related_cache(instance)
        if value is None:
            if not self.nullable:
                raise ValueError(f"ForeignKey '{self.name}' cannot be None")
            instance.__dict__[self.name] = None
            return
        if isinstance(value, self.to):
            if not hasattr(value, self.to_field):
                raise ValueError(f"Related model has no field '{self.to_field}'")
            instance.__dict__[self.name] = getattr(value, self.to_field)
            return
        instance.__dict__[self.name] = value


def _foreign_key_type(model: type[UModel], field_name: str) -> Any:
    """Resolve the local field type from the referenced model field."""
    descriptor = getattr(model, "__columns__", {}).get(field_name)
    if isinstance(descriptor, Column):
        return descriptor.type_
    try:
        return get_type_hints(model).get(field_name, Integer)
    except (NameError, TypeError):
        return getattr(model, "__annotations__", {}).get(field_name, Integer)


# Django-style aliases
class CharField(String):
    pass


class TextField(String):
    pass


class IntegerField(Integer):
    pass


class FloatField(Float):
    pass


class BooleanField(Boolean):
    pass


class JSONField(JSON):
    pass


class DateTimeField(DateTime):
    pass


def _resolve_model_ref(model_ref: Any) -> type[UModel]:
    if isinstance(model_ref, type) and issubclass(model_ref, UModel):
        return model_ref
    if callable(model_ref):
        resolved = model_ref()
        if isinstance(resolved, type) and issubclass(resolved, UModel):
            return resolved
    raise TypeError("Relation target must be a UModel class or callable returning one")


def _fetch_many_by_ids(target_cls: type[UModel], to_field: str, ids: list[Any], *, db=None) -> list[Any]:
    """Fetch many target rows for a list of key values in a single IN query.

    Dedupes ``ids`` preserving first-seen order and returns the matched objects
    in that same order. This keeps to-many relation resolution at O(1) queries
    instead of issuing one ``find_one()`` per id (avoids the N+1 problem).
    """
    ordered_ids = list(dict.fromkeys(ids))
    if not ordered_ids:
        return []
    rows = target_cls.find(where={f"{to_field}__in": ordered_ids}, db=db)
    by_key: dict[Any, Any] = {}
    for row in rows:
        key = getattr(row, to_field, None)
        if key not in by_key:
            by_key[key] = row
    return [by_key[key] for key in ordered_ids if key in by_key]


class _Relation:
    def __init__(self) -> None:
        self.name: str | None = None

    def __set_name__(self, owner, name: str) -> None:
        self.name = name

    def _cache_key(self, owner) -> str | None:
        if self.name is None:
            for name, value in vars(owner).items():
                if value is self:
                    self.name = name
                    break
        return self.name

    def _cached_value(self, instance, owner) -> Any:
        name = self._cache_key(owner)
        if name is None:
            return _UNSET
        return getattr(instance, "_udom_related_cache", {}).get(name, _UNSET)

    def _cache_value(self, instance, owner, value: Any) -> Any:
        name = self._cache_key(owner)
        if name is not None:
            instance.__dict__.setdefault("_udom_related_cache", {})[name] = value
        return value


class ManyToOne(_Relation):
    """Resolve a single parent record via local foreign key field."""

    def __init__(self, to: type[UModel] | Callable[[], type[UModel]], *, fk_field: str, to_field: str = "id") -> None:
        super().__init__()
        self.to_ref = to
        self.fk_field = fk_field
        self.to_field = to_field

    def __get__(self, instance, owner):
        if instance is None:
            return self
        cached = self._cached_value(instance, owner)
        if cached is not _UNSET:
            return cached
        if not hasattr(instance, self.fk_field):
            return None
        fk_value = getattr(instance, self.fk_field)
        if fk_value is None:
            return None
        model_cls = _resolve_model_ref(self.to_ref)
        return self._cache_value(instance, owner, model_cls.find_one(where={self.to_field: fk_value}))


class OneToOne(_Relation):
    """Resolve one related record by matching foreign key on target model."""

    def __init__(
        self,
        to: type[UModel] | Callable[[], type[UModel]],
        *,
        foreign_key: str,
        local_key: str = "id",
    ) -> None:
        super().__init__()
        self.to_ref = to
        self.foreign_key = foreign_key
        self.local_key = local_key

    def __get__(self, instance, owner):
        if instance is None:
            return self
        cached = self._cached_value(instance, owner)
        if cached is not _UNSET:
            return cached
        if not hasattr(instance, self.local_key):
            return None
        local_value = getattr(instance, self.local_key)
        if local_value is None:
            return None
        model_cls = _resolve_model_ref(self.to_ref)
        return self._cache_value(instance, owner, model_cls.find_one(where={self.foreign_key: local_value}))


class OneToMany(_Relation):
    """Resolve many child records by matching foreign key on target model."""

    def __init__(
        self,
        to: type[UModel] | Callable[[], type[UModel]],
        *,
        foreign_key: str,
        local_key: str = "id",
        order_by: str | None = None,
    ) -> None:
        super().__init__()
        self.to_ref = to
        self.foreign_key = foreign_key
        self.local_key = local_key
        self.order_by = order_by

    def __get__(self, instance, owner):
        if instance is None:
            return self
        cached = self._cached_value(instance, owner)
        if cached is not _UNSET:
            return cached
        if not hasattr(instance, self.local_key):
            return []
        local_value = getattr(instance, self.local_key)
        if local_value is None:
            return []
        model_cls = _resolve_model_ref(self.to_ref)
        return self._cache_value(
            instance,
            owner,
            model_cls.find(where={self.foreign_key: local_value}, order_by=self.order_by),
        )


class ManyToMany(_Relation):
    """Resolve many records through a join/through model."""

    def __init__(
        self,
        to: type[UModel] | Callable[[], type[UModel]],
        *,
        through: type[UModel] | Callable[[], type[UModel]],
        from_key: str,
        to_key: str,
        local_key: str = "id",
        to_field: str = "id",
    ) -> None:
        super().__init__()
        self.to_ref = to
        self.through_ref = through
        self.from_key = from_key
        self.to_key = to_key
        self.local_key = local_key
        self.to_field = to_field

    def __get__(self, instance, owner):
        if instance is None:
            return self
        cached = self._cached_value(instance, owner)
        if cached is not _UNSET:
            return cached
        if not hasattr(instance, self.local_key):
            return []
        local_value = getattr(instance, self.local_key)
        if local_value is None:
            return []

        through_cls = _resolve_model_ref(self.through_ref)
        links = through_cls.find(where={self.from_key: local_value})
        target_ids = [getattr(link, self.to_key) for link in links if hasattr(link, self.to_key)]
        to_cls = _resolve_model_ref(self.to_ref)
        return self._cache_value(instance, owner, _fetch_many_by_ids(to_cls, self.to_field, target_ids))


__all__ = [
    "CASCADE",
    "DO_NOTHING",
    "JSON",
    "RESTRICT",
    "SET_NULL",
    "AutoField",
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
    "Index",
    "JSONField",
    "ManyToMany",
    "ManyToOne",
    "OneToMany",
    "OneToOne",
    "String",
    "TextField",
    "UModel",
]
