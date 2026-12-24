"""Async UDOM facade that preserves the sync UDOM API shape with awaitable methods."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any

from typing_extensions import Self

from ..core.base_adapter import BaseAdapter
from ..utils.logger import get_logger
from .models.umodel import UModel
from .query_builder import QueryBuilder
from .udom import UDOM


class _AsyncTransactionContext:
    """Async context manager that delegates transaction control to AsyncUDOM."""

    def __init__(self, db: AsyncUDOM) -> None:
        self._db = db

    async def __aenter__(self) -> AsyncUDOM:
        await self._db.begin()
        return self._db

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if exc_type is None:
            await self._db.commit()
        else:
            await self._db.rollback()


class AsyncUDOM:
    """Async wrapper around the hardened UDOM core.

    The public API mirrors :class:`DBDuck.udom.udom.UDOM`, but every method is awaitable.
    A dedicated single-thread executor preserves SQLite in-memory consistency while reusing the
    same security and validation controls as the synchronous implementation.
    """

    def __init__(
        self,
        db_type: str = "sql",
        db_instance: str | None = None,
        server: str | None = None,
        url: str | None = None,
        **options: Any,
    ) -> None:
        self._logger = get_logger(options.get("log_level"))
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="dbduck-async")
        self._sync = UDOM(db_type=db_type, db_instance=db_instance, server=server, url=url, **options)

    async def _call(self, func, /, *args: Any, **kwargs: Any) -> Any:
        loop = asyncio.get_running_loop()
        callback = partial(func, *args, **kwargs)
        return await loop.run_in_executor(self._executor, callback)

    @property
    def db_type(self) -> str:
        return self._sync.db_type

    @property
    def db_instance(self) -> str:
        return self._sync.db_instance

    @property
    def url(self) -> str | None:
        return self._sync.url

    @property
    def settings(self):
        return self._sync.settings

    @property
    def adapter(self):
        return self._sync.adapter

    async def query(self, query: str, params: Mapping[str, Any] | None = None) -> Any:
        return await self._call(self._sync.query, query, params)

    async def execute(self, query: str, params: Mapping[str, Any] | None = None) -> Any:
        return await self._call(self._sync.execute, query, params)

    async def uquery(self, uql: str) -> str:
        return await self._call(self._sync.uquery, uql)

    async def uexecute(self, uql: str) -> Any:
        return await self._call(self._sync.uexecute, uql)

    async def create(self, entity: str, data: Mapping[str, Any]) -> Any:
        return await self._call(self._sync.create, entity, data)

    async def create_many(self, entity: str, rows: list[Mapping[str, Any]]) -> Any:
        return await self._call(self._sync.create_many, entity, rows)

    async def find(
        self,
        entity: str,
        where: Mapping[str, Any] | str | None = None,
        order_by: str | None = None,
        limit: int | None = None,
        projection: list[str] | tuple[str, ...] | None = None,
    ) -> Any:
        return await self._call(self._sync.find, entity, where, order_by, limit, projection)

    async def find_page(
        self,
        entity: str,
        *,
        page: int = 1,
        page_size: int = 20,
        where: Mapping[str, Any] | str | None = None,
        order_by: str | None = None,
    ) -> dict[str, Any]:
        return await self._call(self._sync.find_page, entity, page=page, page_size=page_size, where=where, order_by=order_by)

    async def update(self, entity: str, data: Mapping[str, Any], where: Mapping[str, Any] | str) -> Any:
        return await self._call(self._sync.update, entity, data, where)

    async def delete(self, entity: str, where: Mapping[str, Any] | str) -> Any:
        return await self._call(self._sync.delete, entity, where)

    async def count(self, entity: str, where: Mapping[str, Any] | str | None = None) -> int:
        return int(await self._call(self._sync.count, entity, where))

    async def aggregate(
        self,
        entity: str,
        *,
        group_by: str | list[str] | tuple[str, ...] | None = None,
        metrics: Mapping[str, Any] | None = None,
        where: Mapping[str, Any] | str | None = None,
        having: Mapping[str, Any] | str | None = None,
        order_by: str | None = None,
        limit: int | None = None,
        pipeline: list[Mapping[str, Any]] | None = None,
    ) -> Any:
        return await self._call(
            self._sync.aggregate,
            entity,
            group_by=group_by,
            metrics=metrics,
            where=where,
            having=having,
            order_by=order_by,
            limit=limit,
            pipeline=pipeline,
        )

    async def begin(self) -> Any:
        return await self._call(self._sync.begin)

    async def commit(self) -> None:
        await self._call(self._sync.commit)

    async def rollback(self) -> None:
        await self._call(self._sync.rollback)

    def transaction(self) -> _AsyncTransactionContext:
        return _AsyncTransactionContext(self)

    async def ping(self) -> Any:
        return await self._call(self._sync.ping)

    async def close(self) -> None:
        try:
            await self._call(self._sync.close)
        finally:
            self._executor.shutdown(wait=True, cancel_futures=False)

    async def ensure_indexes(self, entity: str, indexes: list[Mapping[str, Any]]) -> Any:
        return await self._call(self._sync.ensure_indexes, entity, indexes)

    async def create_view(self, name: str, select_query: str, *, replace: bool = False) -> Any:
        return await self._call(self._sync.create_view, name, select_query, replace=replace)

    async def drop_view(self, name: str, *, if_exists: bool = True) -> Any:
        return await self._call(self._sync.drop_view, name, if_exists=if_exists)

    async def create_procedure(self, name: str, definition: str, *, replace: bool = False) -> Any:
        return await self._call(self._sync.create_procedure, name, definition, replace=replace)

    async def drop_procedure(self, name: str, *, if_exists: bool = True) -> Any:
        return await self._call(self._sync.drop_procedure, name, if_exists=if_exists)

    async def call_procedure(self, name: str, params: list[Any] | tuple[Any, ...] | None = None) -> Any:
        return await self._call(self._sync.call_procedure, name, params=params)

    async def create_function(self, name: str, definition: str, *, replace: bool = False) -> Any:
        return await self._call(self._sync.create_function, name, definition, replace=replace)

    async def drop_function(self, name: str, *, if_exists: bool = True) -> Any:
        return await self._call(self._sync.drop_function, name, if_exists=if_exists)

    async def call_function(self, name: str, params: list[Any] | tuple[Any, ...] | None = None) -> Any:
        return await self._call(self._sync.call_function, name, params=params)

    async def create_event(
        self,
        name: str,
        schedule: str,
        body: str,
        *,
        replace: bool = False,
        preserve: bool = True,
        enable: bool = True,
    ) -> Any:
        return await self._call(
            self._sync.create_event,
            name,
            schedule,
            body,
            replace=replace,
            preserve=preserve,
            enable=enable,
        )

    async def drop_event(self, name: str, *, if_exists: bool = True) -> Any:
        return await self._call(self._sync.drop_event, name, if_exists=if_exists)

    async def verify_secret(self, plain_value: Any, stored_hash: Any) -> bool:
        return bool(await self._call(self._sync.verify_secret, plain_value, stored_hash))

    async def create_relationship(
        self,
        from_label: str,
        from_id: Any,
        rel_type: str,
        to_label: str,
        to_id: Any,
        props: Mapping[str, Any] | None = None,
    ) -> Any:
        return await self._call(self._sync.create_relationship, from_label, from_id, rel_type, to_label, to_id, props)

    async def find_related(
        self,
        entity: str,
        id: Any,
        rel_type: str,
        direction: str = "out",
        target_label: str | None = None,
    ) -> Any:
        return await self._call(self._sync.find_related, entity, id, rel_type, direction, target_label)

    async def shortest_path(self, from_label: str, from_id: Any, to_label: str, to_id: Any) -> Any:
        return await self._call(self._sync.shortest_path, from_label, from_id, to_label, to_id)

    async def create_collection(self, entity: str, vector_size: int, distance: str = "cosine") -> Any:
        return await self._call(self._sync.create_collection, entity, vector_size, distance)

    async def collection_info(self, entity: str) -> Any:
        return await self._call(self._sync.collection_info, entity)

    async def upsert_vector(self, entity: str, id: Any, vector: Any, metadata: Mapping[str, Any] | None = None) -> Any:
        return await self._call(self._sync.upsert_vector, entity, id, vector, metadata)

    async def search_similar(
        self,
        entity: str,
        vector: Any,
        top_k: int = 10,
        filter: Mapping[str, Any] | None = None,
    ) -> Any:
        return await self._call(self._sync.search_similar, entity, vector, top_k, filter)

    async def delete_vector(self, entity: str, id: Any) -> Any:
        return await self._call(self._sync.delete_vector, entity, id)

    def table(self, entity: str) -> AsyncQueryBuilder:
        return AsyncQueryBuilder(self, self._sync.table(entity))

    async def get_adapter(self) -> BaseAdapter:
        return await self._call(self._sync.get_adapter)

    async def usave(self, model: UModel) -> Any:
        return await self._call(self._sync.usave, model)

    async def ufind(self, model: UModel, where: Mapping[str, Any] | str | None = None) -> Any:
        return await self._call(self._sync.ufind, model, where)

    async def related(self, model: UModel, relation: Any) -> Any:
        return await self._call(self._sync.related, model, relation)

    async def many_related(self, model: UModel, relation: Any) -> list[Any]:
        return await self._call(self._sync.many_related, model, relation)

    async def udelete(self, model: UModel, where: Mapping[str, Any] | str) -> Any:
        return await self._call(self._sync.udelete, model, where)

    async def uupdate(self, model: UModel, data: Mapping[str, Any], where: Mapping[str, Any] | str) -> Any:
        return await self._call(self._sync.uupdate, model, data, where)

    async def uaggregate(
        self,
        model: UModel | type[UModel],
        *,
        group_by: str | list[str] | tuple[str, ...] | None = None,
        metrics: Mapping[str, Any] | None = None,
        where: Mapping[str, Any] | str | None = None,
        having: Mapping[str, Any] | str | None = None,
        order_by: str | None = None,
        limit: int | None = None,
        pipeline: list[Mapping[str, Any]] | None = None,
    ) -> Any:
        return await self._call(self._sync.uaggregate, model, group_by=group_by, metrics=metrics, where=where, having=having, order_by=order_by, limit=limit, pipeline=pipeline)

    async def uensure_indexes(self, model_cls: type[UModel]) -> Any:
        return await self._call(self._sync.uensure_indexes, model_cls)

    async def migrate_models(self, *model_classes: type[UModel]) -> list[dict[str, Any]]:
        return await self._call(self._sync.migrate_models, *model_classes)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    


class AsyncQueryBuilder:
    """Build queries synchronously and execute them on the database worker."""

    def __init__(self, db: AsyncUDOM, builder: QueryBuilder) -> None:
        self._db = db
        self._builder = builder

    def where(self, conditions: Mapping[str, Any] | str | None = None, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.where(conditions, **kwargs)
        return self

    def where_or(self, *condition_groups: Mapping[str, Any]) -> AsyncQueryBuilder:
        self._builder.where_or(*condition_groups)
        return self

    def where_in(self, field: str, values: list[Any]) -> AsyncQueryBuilder:
        self._builder.where_in(field, values)
        return self

    def where_not(self, field: Any = None, value: Any = None, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.where_not(field, value, **kwargs)
        return self

    def where_gt(self, field: Any = None, value: Any = None, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.where_gt(field, value, **kwargs)
        return self

    def where_gte(self, field: Any = None, value: Any = None, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.where_gte(field, value, **kwargs)
        return self

    def where_lt(self, field: Any = None, value: Any = None, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.where_lt(field, value, **kwargs)
        return self

    def where_lte(self, field: Any = None, value: Any = None, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.where_lte(field, value, **kwargs)
        return self

    def where_like(self, field: Any = None, value: Any = None, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.where_like(field, value, **kwargs)
        return self

    def where_null(self, *fields: str) -> AsyncQueryBuilder:
        self._builder.where_null(*fields)
        return self

    def where_not_null(self, *fields: str) -> AsyncQueryBuilder:
        self._builder.where_not_null(*fields)
        return self

    def select(self, *fields: str) -> AsyncQueryBuilder:
        self._builder.select(*fields)
        return self

    def order(self, field: str, direction: str = "ASC") -> AsyncQueryBuilder:
        self._builder.order(field, direction)
        return self

    def order_by(self, order_expr: str) -> AsyncQueryBuilder:
        self._builder.order_by(order_expr)
        return self

    def limit(self, count: int) -> AsyncQueryBuilder:
        self._builder.limit(count)
        return self

    def offset(self, count: int) -> AsyncQueryBuilder:
        self._builder.offset(count)
        return self

    def page(self, page_num: int, page_size: int = 20) -> AsyncQueryBuilder:
        self._builder.page(page_num, page_size)
        return self

    def group_by(self, *fields: str) -> AsyncQueryBuilder:
        self._builder.group_by(*fields)
        return self

    def join(
        self,
        entity: str,
        *,
        on: Mapping[str, str] | tuple[str, str] | list[str],
        join_type: str = "inner",
    ) -> AsyncQueryBuilder:
        self._builder.join(entity, on=on, join_type=join_type)
        return self

    def left_join(
        self,
        entity: str,
        *,
        on: Mapping[str, str] | tuple[str, str] | list[str],
    ) -> AsyncQueryBuilder:
        self._builder.left_join(entity, on=on)
        return self

    def having(self, conditions: Mapping[str, Any] | str) -> AsyncQueryBuilder:
        self._builder.having(conditions)
        return self

    def metrics(self, **kwargs: Any) -> AsyncQueryBuilder:
        self._builder.metrics(**kwargs)
        return self

    async def find(self) -> list[dict[str, Any]]:
        return await self._db._call(self._builder.find)

    async def first(self) -> dict[str, Any] | None:
        return await self._db._call(self._builder.first)

    async def count(self) -> int:
        return await self._db._call(self._builder.count)

    async def exists(self) -> bool:
        return await self._db._call(self._builder.exists)

    async def update(self, data: Mapping[str, Any]) -> Any:
        return await self._db._call(self._builder.update, data)

    async def delete(self) -> Any:
        return await self._db._call(self._builder.delete)

    async def create(self, data: Mapping[str, Any]) -> Any:
        return await self._db._call(self._builder.create, data)

    async def create_many(self, rows: list[Mapping[str, Any]]) -> Any:
        return await self._db._call(self._builder.create_many, rows)

    async def aggregate(
        self,
        *,
        metrics: Mapping[str, Any] | None = None,
        pipeline: list[Mapping[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        return await self._db._call(self._builder.aggregate, metrics=metrics, pipeline=pipeline)

    async def find_page(self, page: int = 1, page_size: int = 20) -> dict[str, Any]:
        return await self._db._call(self._builder.find_page, page, page_size)

    async def search_similar(self, vector: list[float], top_k: int = 10) -> list[dict[str, Any]]:
        return await self._db._call(self._builder.search_similar, vector, top_k)

    async def upsert_vector(self, id: Any, vector: list[float], metadata: Mapping[str, Any] | None = None) -> Any:
        return await self._db._call(self._builder.upsert_vector, id, vector, metadata)

    async def find_related(
        self,
        id: Any,
        rel_type: str,
        direction: str = "out",
        target_label: str | None = None,
    ) -> list[dict[str, Any]]:
        return await self._db._call(self._builder.find_related, id, rel_type, direction, target_label)

    async def create_relationship(
        self,
        from_id: Any,
        rel_type: str,
        to_label: str,
        to_id: Any,
        props: Mapping[str, Any] | None = None,
    ) -> Any:
        return await self._db._call(self._builder.create_relationship, from_id, rel_type, to_label, to_id, props)

    def clone(self) -> AsyncQueryBuilder:
        return AsyncQueryBuilder(self._db, self._builder.clone())

    def to_dict(self) -> dict[str, Any]:
        return self._builder.to_dict()
