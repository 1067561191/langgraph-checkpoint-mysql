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
from sqlalchemy.engine import create_engine
from sqlalchemy.orm import Session, sessionmaker

from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.mysql.pymysql56 import PyMySQL56Saver, ShallowPyMySQL56Saver
from langgraph.checkpoint.serde.types import TASKS
from langgraph.store.mysql.pymysql56 import PyMySQL56Store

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


def _sync_sqlalchemy_url() -> str:
    return _sync_sqlalchemy_url_for_db(_required_env("MYSQL__DEFAULT__DBNAME"))


def _sync_sqlalchemy_url_for_db(dbname: str) -> str:
    user = urllib.parse.quote(_required_env("MYSQL__DEFAULT__USER"), safe="")
    password = urllib.parse.quote(_required_env("MYSQL__DEFAULT__PASSWORD"), safe="")
    host = _required_env("MYSQL__DEFAULT__HOST")
    port = _required_env("MYSQL__DEFAULT__PORT")
    return f"mysql+pymysql://{user}:{password}@{host}:{port}/{dbname}?charset=utf8mb4"


def _make_checkpoint(checkpoint_id: str, value: dict[str, str]) -> dict:
    checkpoint = empty_checkpoint()
    checkpoint["id"] = checkpoint_id
    checkpoint["channel_values"] = {"channel1": value}
    checkpoint["channel_versions"] = {"channel1": checkpoint_id}
    return checkpoint


def test_agent_with_sqlalchemy_sessionmaker_mysql56_saver() -> None:
    thread_id = uuid4().hex.lower()
    sync_engine = create_engine(
        _sync_sqlalchemy_url(),
        pool_size=2,
        max_overflow=2,
        pool_timeout=30,
        pool_recycle=1800,
        pool_pre_ping=True,
    )
    session_factory = sessionmaker(
        bind=sync_engine,
        class_=Session,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    try:
        saver = PyMySQL56Saver(session_factory)
        saver.setup()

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

        result = agent.invoke(
            {"messages": [HumanMessage(content="你好")]},
            config={"configurable": {"thread_id": thread_id}},
        )

        assert result["messages"][-1].content
        checkpoint = saver.get_tuple({"configurable": {"thread_id": thread_id}})
        assert checkpoint is not None
    finally:
        saver = PyMySQL56Saver(session_factory)
        saver.delete_thread(thread_id)
        sync_engine.dispose()


def test_sqlalchemy_sessionmaker_mysql56_shallow_saver_keeps_latest() -> None:
    thread_id = uuid4().hex.lower()
    database = f"test_{uuid4().hex[:16]}"
    admin_engine = create_engine(_sync_sqlalchemy_url())
    with admin_engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE DATABASE `{database}`")
    admin_engine.dispose()

    sync_engine = create_engine(_sync_sqlalchemy_url_for_db(database))
    session_factory = sessionmaker(
        bind=sync_engine,
        class_=Session,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )

    try:
        saver = ShallowPyMySQL56Saver(session_factory)
        saver.setup()
        config = {"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}

        first = _make_checkpoint("0001", {"value": "old"})
        first_config = saver.put(config, first, {"source": "input", "step": 1}, first["channel_versions"])
        saver.put_writes(first_config, [("old", "write")], "old-task")

        second = _make_checkpoint("0002", {"value": "new"})
        second_config = saver.put(first_config, second, {"source": "loop", "step": 2}, second["channel_versions"])
        saver.put_writes(second_config, [("new", "write"), (TASKS, "send")], "new-task")

        latest = saver.get_tuple({"configurable": {"thread_id": thread_id}})
        assert latest is not None
        assert latest.checkpoint["id"] == "0002"
        assert latest.checkpoint["channel_values"] == {"channel1": {"value": "new"}}
        assert latest.checkpoint["pending_sends"] == ["send"]
        assert latest.metadata["source"] == "loop"
        assert len(list(saver.list({"configurable": {"thread_id": thread_id}}))) == 1
        assert saver.get_tuple(first_config).checkpoint["id"] == "0002"  # type: ignore[union-attr]
    finally:
        sync_engine.dispose()
        admin_engine = create_engine(_sync_sqlalchemy_url())
        with admin_engine.begin() as conn:
            conn.exec_driver_sql(f"DROP DATABASE IF EXISTS `{database}`")
        admin_engine.dispose()


def test_sqlalchemy_sessionmaker_mysql56_store() -> None:
    store_id = uuid4().hex.lower()
    namespace = ("mysql56", "pymysql", store_id)
    key = "profile"
    value = {"user": store_id, "language": "zh-CN"}
    sync_engine = create_engine(
        _sync_sqlalchemy_url(),
        pool_size=2,
        max_overflow=2,
        pool_timeout=30,
        pool_recycle=1800,
        pool_pre_ping=True,
    )
    session_factory = sessionmaker(
        bind=sync_engine,
        class_=Session,
        expire_on_commit=False,
        autoflush=False,
        autocommit=False,
    )
    store = PyMySQL56Store(session_factory)

    try:
        store.setup()
        store.put(namespace, key, value)

        item = store.get(namespace, key)
        assert item is not None
        assert item.namespace == namespace
        assert item.key == key
        assert item.value == value

        results = store.search(("mysql56", "pymysql"), filter={"user": store_id})
        assert len(results) == 1
        assert results[0].key == key
        assert results[0].value == value

        store.delete(namespace, key)
        assert store.get(namespace, key) is None
    finally:
        store.delete(namespace, key)
        sync_engine.dispose()
