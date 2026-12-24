"""AsyncUDOM regression tests."""

from __future__ import annotations

from uuid import uuid4

import pytest

from DBDuck.udom.async_udom import AsyncUDOM

pytest.importorskip("pytest_asyncio")


def _async_sqlite_url() -> str:
    memory_name = f"dbduck_async_{uuid4().hex}"
    return f"sqlite:///file:{memory_name}?mode=memory&cache=shared&uri=true"


@pytest.mark.asyncio
async def test_async_create_find_update_delete_roundtrip() -> None:
    db = AsyncUDOM(db_type="sql", db_instance="sqlite", url=_async_sqlite_url())
    try:
        created = await db.create("users", {"id": 1, "name": "alice", "active": True})
        assert created["rows_affected"] == 1

        found = await db.find("users", where={"id": 1})
        assert len(found) == 1
        assert found[0]["name"] == "alice"

        updated = await db.update("users", {"name": "bob"}, where={"id": 1})
        assert updated["rows_affected"] == 1
        assert (await db.find("users", where={"id": 1}))[0]["name"] == "bob"

        deleted = await db.delete("users", where={"id": 1})
        assert deleted["rows_affected"] == 1
        assert await db.count("users") == 0
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_async_transaction_commit() -> None:
    db = AsyncUDOM(db_type="sql", db_instance="sqlite", url=_async_sqlite_url())
    try:
        async with db.transaction():
            await db.create("orders", {"id": 1, "paid": True})
        assert await db.count("orders") == 1
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_async_transaction_rollback() -> None:
    db = AsyncUDOM(db_type="sql", db_instance="sqlite", url=_async_sqlite_url())
    try:
        with pytest.raises(RuntimeError):
            async with db.transaction():
                await db.create("orders", {"id": 1, "paid": True})
                raise RuntimeError("boom")
        assert await db.count("orders") == 0
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_async_find_page() -> None:
    db = AsyncUDOM(db_type="sql", db_instance="sqlite", url=_async_sqlite_url())
    try:
        await db.create_many("users", [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}])
        page = await db.find_page("users", page=1, page_size=2, order_by="id ASC")
        assert page["total"] == 3
        assert len(page["items"]) == 2
    finally:
        await db.close()

def test_async_udom_matches_public_udom_parameters() -> None:
    import inspect

    from DBDuck.udom.udom import UDOM

    for name, method in inspect.getmembers(UDOM, inspect.isfunction):
        if name.startswith("_"):
            continue
        async_method = getattr(AsyncUDOM, name)
        assert inspect.signature(async_method).parameters == inspect.signature(method).parameters, name
        if name not in {"table", "transaction"}:
            assert inspect.iscoroutinefunction(async_method), name


@pytest.mark.asyncio
async def test_async_query_builder_and_projection() -> None:
    async with AsyncUDOM(db_instance="sqlite", url=_async_sqlite_url()) as db:
        users = db.table("users")
        await users.create_many([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}])
        selected = users.clone().where(id=2).select("name")
        assert await selected.first() == {"name": "Bob"}
        assert await users.count() == 2
        assert await db.find("users", where={"id": 1}, projection=["name"]) == [{"name": "Alice"}]


@pytest.mark.asyncio
async def test_async_model_crud() -> None:
    from DBDuck.models import UModel

    class Note(UModel):
        id: int
        title: str

    async with AsyncUDOM(db_instance="sqlite", url=_async_sqlite_url()) as db:
        note = Note(id=1, title="draft")
        await db.usave(note)
        await db.uupdate(note, {"title": "published"}, where={"id": 1})
        assert (await db.ufind(note, where={"id": 1}))[0]["title"] == "published"
        await db.udelete(note, where={"id": 1})
        assert await db.ufind(note) == []
