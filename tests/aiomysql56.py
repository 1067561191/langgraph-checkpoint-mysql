from __future__ import annotations

import os
import urllib.parse
from pathlib import Path
from uuid import uuid4

import pytest
from dotenv import load_dotenv
from langchain.agents import create_agent
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.sql import text

from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.mysql.aio56 import AIOMySQL56Saver, ShallowAIOMySQL56Saver
from langgraph.checkpoint.serde.types import TASKS
from langgraph.store.mysql.aio56 import AIOMySQL56Store

ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / ".env", override=False)


@pytest.fixture(autouse=True)
def clear_test_db() -> None:
    pass


def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        pytest.skip(f"Missing required environment variable: {name}")
    return value


def _async_sqlalchemy_url() -> str:
    return _async_sqlalchemy_url_for_db(_required_env("MYSQL__DEFAULT__DBNAME"))


def _async_sqlalchemy_url_for_db(dbname: str) -> str:
    user = urllib.parse.quote(_required_env("MYSQL__DEFAULT__USER"), safe="")
    password = urllib.parse.quote(_required_env("MYSQL__DEFAULT__PASSWORD"), safe="")
    host = _required_env("MYSQL__DEFAULT__HOST")
    port = _required_env("MYSQL__DEFAULT__PORT")
    return f"mysql+aiomysql://{user}:{password}@{host}:{port}/{dbname}?charset=utf8mb4"


def _make_checkpoint(checkpoint_id: str, value: dict[str, str]) -> dict:
    checkpoint = empty_checkpoint()
    checkpoint["id"] = checkpoint_id
    checkpoint["channel_values"] = {"channel1": value}
    checkpoint["channel_versions"] = {"channel1": checkpoint_id}
    return checkpoint


@pytest.mark.anyio
async def test_agent_with_sqlalchemy_async_session_mysql56_saver() -> None:
    thread_id = uuid4().hex.lower()
    async_engine = create_async_engine(
        _async_sqlalchemy_url(),
        pool_size=2,
        max_overflow=2,
        pool_timeout=30,
        pool_recycle=1800,
        pool_pre_ping=True,
    )
    async_session_factory = async_sessionmaker(
        bind=async_engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    try:
        async with async_session_factory() as session:
            saver = AIOMySQL56Saver(session)
            await saver.setup()

            agent = create_agent(
                model=ChatOpenAI(
                    model=_required_env("OPENAI_MODEL"),
                    temperature=0.7,
                    api_key=_required_env("OPENAI_API_KEY"),
                    base_url=_required_env("OPENAI_BASE_URL"),
                    use_responses_api=False,
                ),
                system_prompt=SystemMessage(content="你是一个友好的人工智能助手。"),
                checkpointer=saver,
            )

            result = await agent.ainvoke(
                {"messages": [HumanMessage(content="你好")]},
                config={"configurable": {"thread_id": thread_id}},
            )

            assert result["messages"][-1].content
            checkpoint = await saver.aget_tuple(
                {"configurable": {"thread_id": thread_id}}
            )
            assert checkpoint is not None
    finally:
        async with async_session_factory() as session:
            saver = AIOMySQL56Saver(session)
            await saver.adelete_thread(thread_id)
        await async_engine.dispose()


@pytest.mark.anyio
async def test_sqlalchemy_async_session_mysql56_shallow_saver_keeps_latest() -> None:
    thread_id = uuid4().hex.lower()
    database = f"test_{uuid4().hex[:16]}"
    admin_engine = create_async_engine(_async_sqlalchemy_url())
    async with admin_engine.begin() as conn:
        await conn.execute(text(f"CREATE DATABASE `{database}`"))
    await admin_engine.dispose()

    async_engine = create_async_engine(_async_sqlalchemy_url_for_db(database))
    async_session_factory = async_sessionmaker(
        bind=async_engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    try:
        async with async_session_factory() as session:
            saver = ShallowAIOMySQL56Saver(session)
            await saver.setup()
            config = {"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}

            first = _make_checkpoint("0001", {"value": "old"})
            first_config = await saver.aput(config, first, {"source": "input", "step": 1}, first["channel_versions"])
            await saver.aput_writes(first_config, [("old", "write")], "old-task")

            second = _make_checkpoint("0002", {"value": "new"})
            second_config = await saver.aput(first_config, second, {"source": "loop", "step": 2}, second["channel_versions"])
            await saver.aput_writes(second_config, [("new", "write"), (TASKS, "send")], "new-task")

            latest = await saver.aget_tuple({"configurable": {"thread_id": thread_id}})
            assert latest is not None
            assert latest.checkpoint["id"] == "0002"
            assert latest.checkpoint["channel_values"] == {"channel1": {"value": "new"}}
            assert latest.checkpoint["pending_sends"] == ["send"]
            assert latest.metadata["source"] == "loop"
            assert len([item async for item in saver.alist({"configurable": {"thread_id": thread_id}})]) == 1
            old_lookup = await saver.aget_tuple(first_config)
            assert old_lookup is not None
            assert old_lookup.checkpoint["id"] == "0002"
    finally:
        await async_engine.dispose()
        admin_engine = create_async_engine(_async_sqlalchemy_url())
        async with admin_engine.begin() as conn:
            await conn.execute(text(f"DROP DATABASE IF EXISTS `{database}`"))
        await admin_engine.dispose()


@pytest.mark.anyio
async def test_sqlalchemy_async_session_mysql56_store() -> None:
    store_id = uuid4().hex.lower()
    namespace = ("mysql56", "aiomysql", store_id)
    key = "profile"
    value = {"user": store_id, "language": "zh-CN"}
    async_engine = create_async_engine(
        _async_sqlalchemy_url(),
        pool_size=2,
        max_overflow=2,
        pool_timeout=30,
        pool_recycle=1800,
        pool_pre_ping=True,
    )
    async_session_factory = async_sessionmaker(
        bind=async_engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    try:
        async with async_session_factory() as session:
            store = AIOMySQL56Store(session)
            await store.setup()
            await store.aput(namespace, key, value)

            item = await store.aget(namespace, key)
            assert item is not None
            assert item.namespace == namespace
            assert item.key == key
            assert item.value == value

            results = await store.asearch(
                ("mysql56", "aiomysql"), filter={"user": store_id}
            )
            assert len(results) == 1
            assert results[0].key == key
            assert results[0].value == value

            await store.adelete(namespace, key)
            assert await store.aget(namespace, key) is None
    finally:
        async with async_session_factory() as session:
            store = AIOMySQL56Store(session)
            await store.adelete(namespace, key)
        await async_engine.dispose()
