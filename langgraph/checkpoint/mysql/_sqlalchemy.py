from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any

from langgraph.checkpoint.mysql import _ainternal, _internal

try:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
    from sqlalchemy.orm import Session, sessionmaker
except ImportError:  # pragma: no cover - SQLAlchemy is optional at runtime.
    AsyncSession = async_sessionmaker = Session = sessionmaker = None  # type: ignore


class SyncSQLAlchemyConnection:
    def __init__(self, session: Any) -> None:
        self.session = session
        self.raw: Any = None

    def __enter__(self) -> SyncSQLAlchemyConnection:
        self.raw = self.session.connection().connection
        return self

    def __exit__(self, *exc: object) -> None:
        self.raw = None

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        return self.raw.cursor(*args, **kwargs)

    def begin(self) -> None:
        pass

    def commit(self) -> None:
        self.session.commit()

    def rollback(self) -> None:
        self.session.rollback()


class AsyncSQLAlchemyConnection:
    def __init__(self, session: Any) -> None:
        self.session = session
        self.raw: Any = None
        self.driver: Any = None

    async def __aenter__(self) -> AsyncSQLAlchemyConnection:
        async_connection = await self.session.connection()
        self.raw = await async_connection.get_raw_connection()
        self.driver = self.raw.driver_connection
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.raw = None
        self.driver = None

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        return self.driver.cursor(*args, **kwargs)

    async def begin(self) -> None:
        pass

    async def commit(self) -> None:
        await self.session.commit()

    async def rollback(self) -> None:
        await self.session.rollback()

    async def set_charset(self, charset: str) -> None:
        if hasattr(self.driver, "set_charset"):
            await self.driver.set_charset(charset)


def _is_sync_session(obj: Any) -> bool:
    return Session is not None and isinstance(obj, Session)


def _is_sync_sessionmaker(obj: Any) -> bool:
    session_class = getattr(obj, "class_", None)
    return (
        sessionmaker is not None
        and isinstance(obj, sessionmaker)
        and isinstance(session_class, type)
        and issubclass(session_class, Session)
    )


def _is_async_session(obj: Any) -> bool:
    return AsyncSession is not None and isinstance(obj, AsyncSession)


def _is_async_sessionmaker(obj: Any) -> bool:
    return (
        async_sessionmaker is not None
        and isinstance(obj, async_sessionmaker)
        and getattr(obj, "class_", None) is AsyncSession
    )


@contextmanager
def get_sync_connection(conn: Any) -> Iterator[Any]:
    if _is_sync_sessionmaker(conn):
        with conn() as session:
            with SyncSQLAlchemyConnection(session) as adapted:
                yield adapted
    elif _is_sync_session(conn):
        with SyncSQLAlchemyConnection(conn) as adapted:
            yield adapted
    else:
        with _internal.get_connection(conn) as adapted:
            yield adapted


@asynccontextmanager
async def get_async_connection(conn: Any) -> AsyncIterator[Any]:
    if _is_async_sessionmaker(conn):
        async with conn() as session:
            async with AsyncSQLAlchemyConnection(session) as adapted:
                yield adapted
    elif _is_async_session(conn):
        async with AsyncSQLAlchemyConnection(conn) as adapted:
            yield adapted
    else:
        async with _ainternal.get_connection(conn) as adapted:
            yield adapted
