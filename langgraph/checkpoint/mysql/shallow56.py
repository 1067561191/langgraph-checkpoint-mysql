from __future__ import annotations

import asyncio
import builtins
import json
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import Any, Generic, cast

from langchain_core.runnables import RunnableConfig

from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
    get_serializable_checkpoint_metadata,
)
from langgraph.checkpoint.mysql import BaseSyncMySQLSaver, _ainternal, _internal
from langgraph.checkpoint.mysql._sqlalchemy import (
    get_async_connection,
    get_sync_connection,
)
from langgraph.checkpoint.mysql.aio_base import BaseAsyncMySQLSaver
from langgraph.checkpoint.serde.types import TASKS

MetadataInput = dict[str, Any] | None

MIGRATIONS = [
    """CREATE TABLE IF NOT EXISTS checkpoint_migrations (
    v INTEGER PRIMARY KEY
);""",
    """CREATE TABLE IF NOT EXISTS checkpoints (
    thread_id VARCHAR(150) NOT NULL,
    thread_id_hash BINARY(16) NOT NULL,
    checkpoint_ns VARCHAR(2000) NOT NULL DEFAULT '',
    checkpoint_ns_hash BINARY(16) NOT NULL,
    checkpoint_id VARCHAR(150) NOT NULL,
    checkpoint LONGTEXT NOT NULL,
    metadata LONGTEXT NOT NULL,
    PRIMARY KEY (thread_id_hash, checkpoint_ns_hash)
);""",
    """CREATE TABLE IF NOT EXISTS checkpoint_blobs (
    thread_id VARCHAR(150) NOT NULL,
    thread_id_hash BINARY(16) NOT NULL,
    checkpoint_ns VARCHAR(2000) NOT NULL DEFAULT '',
    checkpoint_ns_hash BINARY(16) NOT NULL,
    channel VARCHAR(150) NOT NULL,
    channel_hash BINARY(16) NOT NULL,
    type VARCHAR(150) NOT NULL,
    `blob` LONGBLOB,
    PRIMARY KEY (thread_id_hash, checkpoint_ns_hash, channel_hash)
);""",
    """CREATE TABLE IF NOT EXISTS checkpoint_writes (
    thread_id VARCHAR(150) NOT NULL,
    thread_id_hash BINARY(16) NOT NULL,
    checkpoint_ns VARCHAR(2000) NOT NULL DEFAULT '',
    checkpoint_ns_hash BINARY(16) NOT NULL,
    checkpoint_id VARCHAR(150) NOT NULL,
    checkpoint_id_hash BINARY(16) NOT NULL,
    task_id VARCHAR(150) NOT NULL,
    task_id_hash BINARY(16) NOT NULL,
    task_path VARCHAR(2000) NOT NULL DEFAULT '',
    idx INTEGER NOT NULL,
    channel VARCHAR(150) NOT NULL,
    channel_hash BINARY(16) NOT NULL,
    type VARCHAR(150),
    `blob` LONGBLOB NOT NULL,
    PRIMARY KEY (
        thread_id_hash,
        checkpoint_ns_hash,
        checkpoint_id_hash,
        task_id_hash,
        idx
    )
);""",
    "CREATE INDEX checkpoints_thread_id_hash_idx ON checkpoints (thread_id_hash);",
    "CREATE INDEX checkpoint_blobs_thread_id_hash_idx ON checkpoint_blobs (thread_id_hash);",
    "CREATE INDEX checkpoint_writes_thread_id_hash_idx ON checkpoint_writes (thread_id_hash);",
]

UPSERT_CHECKPOINT_BLOBS_SQL = """
    INSERT INTO checkpoint_blobs (
        thread_id,
        thread_id_hash,
        checkpoint_ns,
        checkpoint_ns_hash,
        channel,
        channel_hash,
        type,
        `blob`
    )
    VALUES (%s, UNHEX(MD5(%s)), %s, UNHEX(MD5(%s)), %s, UNHEX(MD5(%s)), %s, %s)
    ON DUPLICATE KEY UPDATE
        type = VALUES(type),
        `blob` = VALUES(`blob`)
"""

UPSERT_CHECKPOINTS_SQL = """
    INSERT INTO checkpoints (
        thread_id,
        thread_id_hash,
        checkpoint_ns,
        checkpoint_ns_hash,
        checkpoint_id,
        checkpoint,
        metadata
    )
    VALUES (%s, UNHEX(MD5(%s)), %s, UNHEX(MD5(%s)), %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        checkpoint_id = VALUES(checkpoint_id),
        checkpoint = VALUES(checkpoint),
        metadata = VALUES(metadata)
"""

UPSERT_CHECKPOINT_WRITES_SQL = """
    INSERT INTO checkpoint_writes (
        thread_id,
        thread_id_hash,
        checkpoint_ns,
        checkpoint_ns_hash,
        checkpoint_id,
        checkpoint_id_hash,
        task_id,
        task_id_hash,
        task_path,
        idx,
        channel,
        channel_hash,
        type,
        `blob`
    )
    VALUES (
        %s,
        UNHEX(MD5(%s)),
        %s,
        UNHEX(MD5(%s)),
        %s,
        UNHEX(MD5(%s)),
        %s,
        UNHEX(MD5(%s)),
        %s,
        %s,
        %s,
        UNHEX(MD5(%s)),
        %s,
        %s
    )
    ON DUPLICATE KEY UPDATE
        channel = VALUES(channel),
        channel_hash = VALUES(channel_hash),
        type = VALUES(type),
        `blob` = VALUES(`blob`)
"""

INSERT_CHECKPOINT_WRITES_SQL = """
    INSERT IGNORE INTO checkpoint_writes (
        thread_id,
        thread_id_hash,
        checkpoint_ns,
        checkpoint_ns_hash,
        checkpoint_id,
        checkpoint_id_hash,
        task_id,
        task_id_hash,
        task_path,
        idx,
        channel,
        channel_hash,
        type,
        `blob`
    )
    VALUES (
        %s,
        UNHEX(MD5(%s)),
        %s,
        UNHEX(MD5(%s)),
        %s,
        UNHEX(MD5(%s)),
        %s,
        UNHEX(MD5(%s)),
        %s,
        %s,
        %s,
        UNHEX(MD5(%s)),
        %s,
        %s
    )
"""


class MySQL56ShallowSaverMixin:
    MIGRATIONS = MIGRATIONS
    UPSERT_CHECKPOINT_BLOBS_SQL = UPSERT_CHECKPOINT_BLOBS_SQL
    UPSERT_CHECKPOINTS_SQL = UPSERT_CHECKPOINTS_SQL
    UPSERT_CHECKPOINT_WRITES_SQL = UPSERT_CHECKPOINT_WRITES_SQL
    INSERT_CHECKPOINT_WRITES_SQL = INSERT_CHECKPOINT_WRITES_SQL

    def _dump_shallow_blobs(
        self,
        thread_id: str,
        checkpoint_ns: str,
        values: dict[str, Any],
        versions: ChannelVersions,
    ) -> list[tuple[str, str, str, str, str, str, str, bytes | None]]:
        if not versions:
            return []

        return [
            (
                thread_id,
                thread_id,
                checkpoint_ns,
                checkpoint_ns,
                channel,
                channel,
                *(
                    self.serde.dumps_typed(values[channel])  # type: ignore[attr-defined]
                    if channel in values
                    else ("empty", None)
                ),
            )
            for channel in versions
        ]

    def _dump_shallow_writes(
        self,
        thread_id: str,
        checkpoint_ns: str,
        checkpoint_id: str,
        task_id: str,
        task_path: str,
        writes: Sequence[tuple[str, Any]],
    ) -> list[tuple[str, str, str, str, str, str, str, str, str, int, str, str, str, bytes]]:
        return [
            (
                thread_id,
                thread_id,
                checkpoint_ns,
                checkpoint_ns,
                checkpoint_id,
                checkpoint_id,
                task_id,
                task_id,
                task_path,
                WRITES_IDX_MAP.get(channel, idx),
                channel,
                channel,
                *self.serde.dumps_typed(value),  # type: ignore[attr-defined]
            )
            for idx, (channel, value) in enumerate(writes)
        ]

    def _search_where(
        self,
        config: RunnableConfig | None,
        filter: MetadataInput,
        before: RunnableConfig | None = None,
    ) -> tuple[str, dict[str, Any]]:
        wheres = []
        param_values = {}

        if config:
            wheres.append(
                "thread_id_hash = UNHEX(MD5(%(thread_id)s)) "
                "AND thread_id = %(thread_id)s"
            )
            param_values["thread_id"] = config["configurable"]["thread_id"]
            checkpoint_ns = config["configurable"].get("checkpoint_ns")
            if checkpoint_ns is not None:
                wheres.append(
                    "checkpoint_ns_hash = UNHEX(MD5(%(checkpoint_ns)s)) "
                    "AND checkpoint_ns = %(checkpoint_ns)s"
                )
                param_values["checkpoint_ns"] = checkpoint_ns

            if checkpoint_id := get_checkpoint_id(config):
                wheres.append("checkpoint_id = %(checkpoint_id)s")
                param_values["checkpoint_id"] = checkpoint_id

        if before is not None:
            wheres.append("checkpoint_id < %(before)s")
            param_values["before"] = get_checkpoint_id(before)

        return "WHERE " + " AND ".join(wheres) if wheres else "", param_values

    def _metadata_matches(self, metadata: dict[str, Any], filter: MetadataInput) -> bool:
        if not filter:
            return True
        return all(metadata.get(key) == value for key, value in filter.items())

    @staticmethod
    def _select_sql(where: str) -> str:
        return f"""
            SELECT
                thread_id,
                checkpoint,
                checkpoint_ns,
                checkpoint_id,
                metadata
            FROM checkpoints {where}
        """

    @staticmethod
    def _select_blobs_sql() -> str:
        return """
            SELECT channel, type, `blob`
            FROM checkpoint_blobs
            WHERE thread_id_hash = UNHEX(MD5(%s))
                AND thread_id = %s
                AND checkpoint_ns_hash = UNHEX(MD5(%s))
                AND checkpoint_ns = %s
        """

    @staticmethod
    def _select_writes_sql() -> str:
        return """
            SELECT task_id, channel, type, `blob`
            FROM checkpoint_writes
            WHERE thread_id_hash = UNHEX(MD5(%s))
                AND thread_id = %s
                AND checkpoint_ns_hash = UNHEX(MD5(%s))
                AND checkpoint_ns = %s
                AND checkpoint_id_hash = UNHEX(MD5(%s))
                AND checkpoint_id = %s
            ORDER BY task_id, idx
        """

    @staticmethod
    def _select_shallow_pending_sends_sql() -> str:
        return f"""
            SELECT task_path, task_id, type, `blob`, idx
            FROM checkpoint_writes
            WHERE thread_id_hash = UNHEX(MD5(%s))
                AND thread_id = %s
                AND checkpoint_ns_hash = UNHEX(MD5(%s))
                AND checkpoint_ns = %s
                AND channel = '{TASKS}'
            ORDER BY task_path, task_id, idx
        """

    def _load_shallow_checkpoint_tuple_from_row(
        self,
        value: dict[str, Any],
        channel_values: list[tuple[str, str, bytes | None]],
        pending_writes: list[tuple[str, str, str, bytes]],
        pending_sends: list[tuple[str, bytes]],
    ) -> CheckpointTuple:
        checkpoint = value["checkpoint"]
        saver = cast(Any, self)
        return CheckpointTuple(
            {
                "configurable": {
                    "thread_id": value["thread_id"],
                    "checkpoint_ns": value["checkpoint_ns"],
                    "checkpoint_id": value["checkpoint_id"],
                }
            },
            {
                **checkpoint,
                "channel_values": saver._load_blobs(channel_values),
                "pending_sends": [
                    saver.serde.loads_typed((kind, blob))
                    for kind, blob in pending_sends
                ],
            },
            value["metadata"],
            None,
            saver._load_writes(pending_writes),
        )

    @staticmethod
    def _blob_values_for_checkpoint(
        checkpoint: dict[str, Any],
        rows: Sequence[dict[str, Any]],
    ) -> list[tuple[str, str, bytes | None]]:
        by_channel = {row["channel"]: row for row in rows}
        return [
            (channel, row["type"], row["blob"])
            for channel in checkpoint["channel_versions"]
            if (row := by_channel.get(channel)) is not None
        ]


class BaseShallowSyncMySQL56Saver(
    MySQL56ShallowSaverMixin,
    BaseSyncMySQLSaver[_internal.C, _internal.R],
    Generic[_internal.C, _internal.R],
):
    @contextmanager
    def _cursor(self, *, pipeline: bool = False) -> Iterator[_internal.R]:
        with get_sync_connection(self.conn) as conn:
            if pipeline:
                with self.lock:
                    conn.begin()
                    try:
                        with self._get_cursor_from_connection(conn) as cur:
                            yield cur
                        conn.commit()
                    except:
                        conn.rollback()
                        raise
            else:
                with self.lock, self._get_cursor_from_connection(conn) as cur:
                    yield cur

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: MetadataInput = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        where, args = self._search_where(config, filter, before)
        query = self._select_sql(where) + " ORDER BY checkpoint_id DESC"
        if limit is not None and not filter:
            query += " LIMIT %(limit)s"
            args = {**args, "limit": int(limit)}

        with self._cursor() as cur:
            cur.execute(query, args)
            values = list(cur.fetchall())
            for value in values:
                value["checkpoint"] = json.loads(value["checkpoint"])
                value["metadata"] = json.loads(value["metadata"])
            values = [
                value
                for value in values
                if self._metadata_matches(value["metadata"], filter)
            ]
            if limit is not None and filter:
                values = values[:limit]

            for value in values:
                yield self._load_shallow_checkpoint_tuple_from_row(
                    value,
                    self._load_channel_values(cur, value),
                    self._load_pending_writes(cur, value),
                    self._load_pending_sends(cur, value),
                )

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        thread_id = config["configurable"]["thread_id"]
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        args = {
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
        }
        where = (
            "WHERE thread_id_hash = UNHEX(MD5(%(thread_id)s)) "
            "AND thread_id = %(thread_id)s "
            "AND checkpoint_ns_hash = UNHEX(MD5(%(checkpoint_ns)s)) "
            "AND checkpoint_ns = %(checkpoint_ns)s"
        )

        with self._cursor() as cur:
            cur.execute(self._select_sql(where), args)
            value = cur.fetchone()
            if value is None:
                return None

            value["checkpoint"] = json.loads(value["checkpoint"])
            value["metadata"] = json.loads(value["metadata"])
            return self._load_shallow_checkpoint_tuple_from_row(
                value,
                self._load_channel_values(cur, value),
                self._load_pending_writes(cur, value),
                self._load_pending_sends(cur, value),
            )

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        configurable = config["configurable"].copy()
        thread_id = configurable.pop("thread_id")
        checkpoint_ns = configurable.pop("checkpoint_ns")
        checkpoint_copy = checkpoint.copy()
        next_config = {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

        with self._cursor(pipeline=True) as cur:
            cur.execute(
                """DELETE FROM checkpoint_writes
                WHERE thread_id_hash = UNHEX(MD5(%s))
                    AND thread_id = %s
                    AND checkpoint_ns_hash = UNHEX(MD5(%s))
                    AND checkpoint_ns = %s
                    AND checkpoint_id NOT IN (%s, %s)""",
                (
                    thread_id,
                    thread_id,
                    checkpoint_ns,
                    checkpoint_ns,
                    checkpoint["id"],
                    configurable.get("checkpoint_id", ""),
                ),
            )
            cur.executemany(
                self.UPSERT_CHECKPOINT_BLOBS_SQL,
                self._dump_shallow_blobs(
                    thread_id,
                    checkpoint_ns,
                    checkpoint_copy.pop("channel_values"),  # type: ignore[misc]
                    new_versions,
                ),
            )
            cur.execute(
                self.UPSERT_CHECKPOINTS_SQL,
                (
                    thread_id,
                    thread_id,
                    checkpoint_ns,
                    checkpoint_ns,
                    checkpoint["id"],
                    json.dumps(checkpoint_copy),
                    json.dumps(get_serializable_checkpoint_metadata(config, metadata)),
                ),
            )
        return next_config

    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        query = (
            self.UPSERT_CHECKPOINT_WRITES_SQL
            if all(write[0] in WRITES_IDX_MAP for write in writes)
            else self.INSERT_CHECKPOINT_WRITES_SQL
        )
        with self._cursor(pipeline=True) as cur:
            cur.executemany(
                query,
                self._dump_shallow_writes(
                    config["configurable"]["thread_id"],
                    config["configurable"]["checkpoint_ns"],
                    config["configurable"]["checkpoint_id"],
                    task_id,
                    task_path,
                    writes,
                ),
            )

    def _load_channel_values(
        self,
        cur: _internal.R,
        value: dict[str, Any],
    ) -> builtins.list[tuple[str, str, bytes | None]]:
        cur.execute(
            self._select_blobs_sql(),
            (
                value["thread_id"],
                value["thread_id"],
                value["checkpoint_ns"],
                value["checkpoint_ns"],
            ),
        )
        return self._blob_values_for_checkpoint(value["checkpoint"], cur.fetchall())

    def _load_pending_writes(
        self,
        cur: _internal.R,
        value: dict[str, Any],
    ) -> builtins.list[tuple[str, str, str, bytes]]:
        cur.execute(
            self._select_writes_sql(),
            (
                value["thread_id"],
                value["thread_id"],
                value["checkpoint_ns"],
                value["checkpoint_ns"],
                value["checkpoint_id"],
                value["checkpoint_id"],
            ),
        )
        return [
            (row["task_id"], row["channel"], row["type"], row["blob"])
            for row in cur.fetchall()
        ]

    def _load_pending_sends(
        self,
        cur: _internal.R,
        value: dict[str, Any],
    ) -> builtins.list[tuple[str, bytes]]:
        cur.execute(
            self._select_shallow_pending_sends_sql(),
            (
                value["thread_id"],
                value["thread_id"],
                value["checkpoint_ns"],
                value["checkpoint_ns"],
            ),
        )
        return [(row["type"], row["blob"]) for row in cur.fetchall()]


class BaseShallowAsyncMySQL56Saver(
    MySQL56ShallowSaverMixin,
    BaseAsyncMySQLSaver[_ainternal.C, _ainternal.R],
    Generic[_ainternal.C, _ainternal.R],
):
    @asynccontextmanager
    async def _cursor(self, *, pipeline: bool = False) -> AsyncIterator[_ainternal.R]:
        async with self.lock:
            async with get_async_connection(self.conn) as conn:
                if pipeline:
                    await conn.begin()
                    try:
                        async with self._get_cursor_from_connection(conn) as cur:
                            yield cur
                        await conn.commit()
                    except:
                        await conn.rollback()
                        raise
                else:
                    async with self._get_cursor_from_connection(conn) as cur:
                        yield cur

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: MetadataInput = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        where, args = self._search_where(config, filter, before)
        query = self._select_sql(where) + " ORDER BY checkpoint_id DESC"
        if limit is not None and not filter:
            query += " LIMIT %(limit)s"
            args = {**args, "limit": int(limit)}

        async with self._cursor() as cur:
            await cur.execute(query, args)
            values = list(await cur.fetchall())
            for value in values:
                value["checkpoint"] = json.loads(value["checkpoint"])
                value["metadata"] = json.loads(value["metadata"])
            values = [
                value
                for value in values
                if self._metadata_matches(value["metadata"], filter)
            ]
            if limit is not None and filter:
                values = values[:limit]

            for value in values:
                yield self._load_shallow_checkpoint_tuple_from_row(
                    value,
                    await self._load_channel_values(cur, value),
                    await self._load_pending_writes(cur, value),
                    await self._load_pending_sends(cur, value),
                )

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        thread_id = config["configurable"]["thread_id"]
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        args = {
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
        }
        where = (
            "WHERE thread_id_hash = UNHEX(MD5(%(thread_id)s)) "
            "AND thread_id = %(thread_id)s "
            "AND checkpoint_ns_hash = UNHEX(MD5(%(checkpoint_ns)s)) "
            "AND checkpoint_ns = %(checkpoint_ns)s"
        )

        async with self._cursor() as cur:
            await cur.execute(self._select_sql(where), args)
            value = await cur.fetchone()
            if value is None:
                return None

            value["checkpoint"] = json.loads(value["checkpoint"])
            value["metadata"] = json.loads(value["metadata"])
            return self._load_shallow_checkpoint_tuple_from_row(
                value,
                await self._load_channel_values(cur, value),
                await self._load_pending_writes(cur, value),
                await self._load_pending_sends(cur, value),
            )

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        configurable = config["configurable"].copy()
        thread_id = configurable.pop("thread_id")
        checkpoint_ns = configurable.pop("checkpoint_ns")
        checkpoint_copy = checkpoint.copy()
        next_config = {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

        async with self._cursor(pipeline=True) as cur:
            await cur.execute(
                """DELETE FROM checkpoint_writes
                WHERE thread_id_hash = UNHEX(MD5(%s))
                    AND thread_id = %s
                    AND checkpoint_ns_hash = UNHEX(MD5(%s))
                    AND checkpoint_ns = %s
                    AND checkpoint_id NOT IN (%s, %s)""",
                (
                    thread_id,
                    thread_id,
                    checkpoint_ns,
                    checkpoint_ns,
                    checkpoint["id"],
                    configurable.get("checkpoint_id", ""),
                ),
            )
            await cur.executemany(
                self.UPSERT_CHECKPOINT_BLOBS_SQL,
                await asyncio.to_thread(
                    self._dump_shallow_blobs,
                    thread_id,
                    checkpoint_ns,
                    checkpoint_copy.pop("channel_values"),  # type: ignore[misc]
                    new_versions,
                ),
            )
            await cur.execute(
                self.UPSERT_CHECKPOINTS_SQL,
                (
                    thread_id,
                    thread_id,
                    checkpoint_ns,
                    checkpoint_ns,
                    checkpoint["id"],
                    json.dumps(checkpoint_copy),
                    json.dumps(get_serializable_checkpoint_metadata(config, metadata)),
                ),
            )
        return next_config

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        query = (
            self.UPSERT_CHECKPOINT_WRITES_SQL
            if all(write[0] in WRITES_IDX_MAP for write in writes)
            else self.INSERT_CHECKPOINT_WRITES_SQL
        )
        params = await asyncio.to_thread(
            self._dump_shallow_writes,
            config["configurable"]["thread_id"],
            config["configurable"]["checkpoint_ns"],
            config["configurable"]["checkpoint_id"],
            task_id,
            task_path,
            writes,
        )
        async with self._cursor(pipeline=True) as cur:
            await cur.executemany(query, params)

    async def _load_channel_values(
        self,
        cur: _ainternal.R,
        value: dict[str, Any],
    ) -> list[tuple[str, str, bytes | None]]:
        await cur.execute(
            self._select_blobs_sql(),
            (
                value["thread_id"],
                value["thread_id"],
                value["checkpoint_ns"],
                value["checkpoint_ns"],
            ),
        )
        return self._blob_values_for_checkpoint(value["checkpoint"], await cur.fetchall())

    async def _load_pending_writes(
        self,
        cur: _ainternal.R,
        value: dict[str, Any],
    ) -> list[tuple[str, str, str, bytes]]:
        await cur.execute(
            self._select_writes_sql(),
            (
                value["thread_id"],
                value["thread_id"],
                value["checkpoint_ns"],
                value["checkpoint_ns"],
                value["checkpoint_id"],
                value["checkpoint_id"],
            ),
        )
        return [
            (row["task_id"], row["channel"], row["type"], row["blob"])
            for row in await cur.fetchall()
        ]

    async def _load_pending_sends(
        self,
        cur: _ainternal.R,
        value: dict[str, Any],
    ) -> list[tuple[str, bytes]]:
        await cur.execute(
            self._select_shallow_pending_sends_sql(),
            (
                value["thread_id"],
                value["thread_id"],
                value["checkpoint_ns"],
                value["checkpoint_ns"],
            ),
        )
        return [(row["type"], row["blob"]) for row in await cur.fetchall()]
