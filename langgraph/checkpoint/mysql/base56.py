from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import Any, Generic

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
    checkpoint_id_hash BINARY(16) NOT NULL,
    parent_checkpoint_id VARCHAR(150),
    type VARCHAR(150),
    checkpoint LONGTEXT NOT NULL,
    metadata LONGTEXT NOT NULL,
    PRIMARY KEY (thread_id_hash, checkpoint_ns_hash, checkpoint_id_hash)
);""",
    """CREATE TABLE IF NOT EXISTS checkpoint_blobs (
    thread_id VARCHAR(150) NOT NULL,
    thread_id_hash BINARY(16) NOT NULL,
    checkpoint_ns VARCHAR(2000) NOT NULL DEFAULT '',
    checkpoint_ns_hash BINARY(16) NOT NULL,
    channel VARCHAR(150) NOT NULL,
    channel_hash BINARY(16) NOT NULL,
    version VARCHAR(150) NOT NULL,
    version_hash BINARY(16) NOT NULL,
    type VARCHAR(150) NOT NULL,
    `blob` LONGBLOB,
    PRIMARY KEY (thread_id_hash, checkpoint_ns_hash, channel_hash, version_hash)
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
    "CREATE INDEX checkpoints_checkpoint_id_hash_idx ON checkpoints (checkpoint_id_hash);",
]

UPSERT_CHECKPOINT_BLOBS_SQL = """
    INSERT IGNORE INTO checkpoint_blobs (
        thread_id,
        thread_id_hash,
        checkpoint_ns,
        checkpoint_ns_hash,
        channel,
        channel_hash,
        version,
        version_hash,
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
        %s
    )
"""

UPSERT_CHECKPOINTS_SQL = """
    INSERT INTO checkpoints (
        thread_id,
        thread_id_hash,
        checkpoint_ns,
        checkpoint_ns_hash,
        checkpoint_id,
        checkpoint_id_hash,
        parent_checkpoint_id,
        checkpoint,
        metadata
    )
    VALUES (%s, UNHEX(MD5(%s)), %s, UNHEX(MD5(%s)), %s, UNHEX(MD5(%s)), %s, %s, %s)
    ON DUPLICATE KEY UPDATE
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


class MySQL56SaverMixin:
    MIGRATIONS = MIGRATIONS
    UPSERT_CHECKPOINT_BLOBS_SQL = UPSERT_CHECKPOINT_BLOBS_SQL
    UPSERT_CHECKPOINTS_SQL = UPSERT_CHECKPOINTS_SQL
    UPSERT_CHECKPOINT_WRITES_SQL = UPSERT_CHECKPOINT_WRITES_SQL
    INSERT_CHECKPOINT_WRITES_SQL = INSERT_CHECKPOINT_WRITES_SQL

    def _dump_blobs(
        self,
        thread_id: str,
        checkpoint_ns: str,
        values: dict[str, Any],
        versions: ChannelVersions,
    ) -> list[tuple[str, str, str, str, str, str, str, str, str, bytes | None]]:
        if not versions:
            return []

        return [
            (
                thread_id,
                thread_id,
                checkpoint_ns,
                checkpoint_ns,
                k,
                k,
                str(ver),
                str(ver),
                *(
                    self.serde.dumps_typed(values[k])  # type: ignore[attr-defined]
                    if k in values
                    else ("empty", None)
                ),
            )
            for k, ver in versions.items()
        ]

    def _dump_writes(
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
                wheres.append(
                    "checkpoint_id_hash = UNHEX(MD5(%(checkpoint_id)s)) "
                    "AND checkpoint_id = %(checkpoint_id)s"
                )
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
                parent_checkpoint_id,
                metadata
            FROM checkpoints {where}
        """

    @staticmethod
    def _select_blobs_sql() -> str:
        return """
            SELECT channel, version, type, `blob`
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
    def _select_pending_sends_sql(num_ids: int) -> str:
        placeholders = ",".join(["%s"] * num_ids)
        return f"""
            SELECT checkpoint_id, task_path, task_id, type, `blob`, idx
            FROM checkpoint_writes
            WHERE thread_id_hash = UNHEX(MD5(%s))
                AND thread_id = %s
                AND checkpoint_id IN ({placeholders})
                AND channel = %s
            ORDER BY checkpoint_id, task_path, task_id, idx
        """

    def _load_checkpoint_tuple_from_row(
        self,
        value: dict[str, Any],
        channel_values: list[tuple[str, str, bytes | None]],
        pending_writes: list[tuple[str, str, str, bytes]],
    ) -> CheckpointTuple:
        checkpoint = value["checkpoint"]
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
                "channel_values": {
                    **checkpoint.get("channel_values", {}),
                    **self._load_blobs(channel_values),  # type: ignore[attr-defined]
                },
            },
            value["metadata"],
            (
                {
                    "configurable": {
                        "thread_id": value["thread_id"],
                        "checkpoint_ns": value["checkpoint_ns"],
                        "checkpoint_id": value["parent_checkpoint_id"],
                    }
                }
                if value["parent_checkpoint_id"]
                else None
            ),
            self._load_writes(pending_writes),  # type: ignore[attr-defined]
        )

    @staticmethod
    def _blob_values_for_checkpoint(
        checkpoint: dict[str, Any],
        rows: Sequence[dict[str, Any]],
    ) -> list[tuple[str, str, bytes | None]]:
        by_key = {(row["channel"], row["version"]): row for row in rows}
        return [
            (channel, row["type"], row["blob"])
            for channel, version in checkpoint["channel_versions"].items()
            if (row := by_key.get((channel, str(version)))) is not None
        ]


class BaseSyncMySQL56Saver(
    MySQL56SaverMixin,
    BaseSyncMySQLSaver[_internal.C, _internal.R],
    Generic[_internal.C, _internal.R],
):
    def setup(self) -> None:
        with self._cursor(pipeline=True) as cur:
            cur.execute(self.MIGRATIONS[0])
            cur.execute("SELECT v FROM checkpoint_migrations ORDER BY v DESC LIMIT 1")
            row = cur.fetchone()
            if row is None:
                version = -1
            else:
                version = row["v"]
            for v, migration in zip(
                range(version + 1, len(self.MIGRATIONS)),
                self.MIGRATIONS[version + 1 :],
            ):
                cur.execute(migration)
                cur.execute("INSERT INTO checkpoint_migrations (v) VALUES (%s)", (v,))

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

            self._migrate_pending_sends_for_values(cur, values)

            for value in values:
                yield self._load_checkpoint_tuple_from_row(
                    value,
                    self._load_channel_values(cur, value),
                    self._load_pending_writes(cur, value),
                )

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        thread_id = config["configurable"]["thread_id"]
        checkpoint_id = get_checkpoint_id(config)
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        if checkpoint_id:
            args = {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
            }
            where = (
                "WHERE thread_id_hash = UNHEX(MD5(%(thread_id)s)) "
                "AND thread_id = %(thread_id)s "
                "AND checkpoint_ns_hash = UNHEX(MD5(%(checkpoint_ns)s)) "
                "AND checkpoint_ns = %(checkpoint_ns)s "
                "AND checkpoint_id_hash = UNHEX(MD5(%(checkpoint_id)s)) "
                "AND checkpoint_id = %(checkpoint_id)s"
            )
        else:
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

        query = self._select_sql(where)
        if not checkpoint_id:
            query += " ORDER BY checkpoint_id DESC LIMIT 1"
        with self._cursor() as cur:
            cur.execute(query, args)
            value = cur.fetchone()
            if value is None:
                return None

            value["checkpoint"] = json.loads(value["checkpoint"])
            value["metadata"] = json.loads(value["metadata"])
            self._migrate_pending_sends_for_values(cur, [value])
            return self._load_checkpoint_tuple_from_row(
                value,
                self._load_channel_values(cur, value),
                self._load_pending_writes(cur, value),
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
        checkpoint_id = configurable.pop("checkpoint_id", None)
        checkpoint_copy = checkpoint.copy()
        checkpoint_copy["channel_values"] = checkpoint_copy["channel_values"].copy()
        next_config = {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

        blob_values = {}
        for key, value in checkpoint["channel_values"].items():
            if value is None or isinstance(value, (str, int, float, bool)):
                pass
            else:
                blob_values[key] = checkpoint_copy["channel_values"].pop(key)

        with self._cursor(pipeline=True) as cur:
            if blob_versions := {
                key: version
                for key, version in new_versions.items()
                if key in blob_values
            }:
                cur.executemany(
                    self.UPSERT_CHECKPOINT_BLOBS_SQL,
                    self._dump_blobs(
                        thread_id,
                        checkpoint_ns,
                        blob_values,
                        blob_versions,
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
                    checkpoint["id"],
                    checkpoint_id,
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
                self._dump_writes(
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
    ) -> list[tuple[str, str, bytes | None]]:
        cur.execute(
            self._select_blobs_sql(),
            (
                value["thread_id"],
                value["thread_id"],
                value["checkpoint_ns"],
                value["checkpoint_ns"],
            ),
        )
        channel_values = self._blob_values_for_checkpoint(
            value["checkpoint"], cur.fetchall()
        )
        channel_values.extend(value.get("_migrated_channel_values", []))
        return channel_values

    def _load_pending_writes(
        self,
        cur: _internal.R,
        value: dict[str, Any],
    ) -> list[tuple[str, str, str, bytes]]:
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

    def _migrate_pending_sends_for_values(
        self,
        cur: _internal.R,
        values: Sequence[dict[str, Any]],
    ) -> None:
        to_migrate = [
            value
            for value in values
            if value["checkpoint"]["v"] < 4 and value["parent_checkpoint_id"]
        ]
        if not to_migrate:
            return

        cur.execute(
            self._select_pending_sends_sql(len(to_migrate)),
            (
                to_migrate[0]["thread_id"],
                to_migrate[0]["thread_id"],
                *[value["parent_checkpoint_id"] for value in to_migrate],
                TASKS,
            ),
        )
        grouped_by_parent = defaultdict(list)
        for value in to_migrate:
            grouped_by_parent[value["parent_checkpoint_id"]].append(value)
        sends_by_parent = defaultdict(list)
        for row in cur.fetchall():
            sends_by_parent[row["checkpoint_id"]].append((row["type"], row["blob"]))
        for parent_id, sends in sends_by_parent.items():
            for value in grouped_by_parent[parent_id]:
                self._migrate_pending_sends(
                    sends,
                    value["checkpoint"],
                    value.setdefault("_migrated_channel_values", []),
                )


class BaseAsyncMySQL56Saver(
    MySQL56SaverMixin,
    BaseAsyncMySQLSaver[_ainternal.C, _ainternal.R],
    Generic[_ainternal.C, _ainternal.R],
):
    async def setup(self) -> None:
        async with self._cursor(pipeline=True) as cur:
            await cur.execute(self.MIGRATIONS[0])
            await cur.execute(
                "SELECT v FROM checkpoint_migrations ORDER BY v DESC LIMIT 1"
            )
            row = await cur.fetchone()
            if row is None:
                version = -1
            else:
                version = row["v"]
            for v, migration in zip(
                range(version + 1, len(self.MIGRATIONS)),
                self.MIGRATIONS[version + 1 :],
            ):
                await cur.execute(migration)
                await cur.execute(
                    "INSERT INTO checkpoint_migrations (v) VALUES (%s)", (v,)
                )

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

            await self._migrate_pending_sends_for_values(cur, values)

            for value in values:
                yield self._load_checkpoint_tuple_from_row(
                    value,
                    await self._load_channel_values(cur, value),
                    await self._load_pending_writes(cur, value),
                )

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        thread_id = config["configurable"]["thread_id"]
        checkpoint_id = get_checkpoint_id(config)
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        if checkpoint_id:
            args = {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
            }
            where = (
                "WHERE thread_id_hash = UNHEX(MD5(%(thread_id)s)) "
                "AND thread_id = %(thread_id)s "
                "AND checkpoint_ns_hash = UNHEX(MD5(%(checkpoint_ns)s)) "
                "AND checkpoint_ns = %(checkpoint_ns)s "
                "AND checkpoint_id_hash = UNHEX(MD5(%(checkpoint_id)s)) "
                "AND checkpoint_id = %(checkpoint_id)s"
            )
        else:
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

        query = self._select_sql(where)
        if not checkpoint_id:
            query += " ORDER BY checkpoint_id DESC LIMIT 1"
        async with self._cursor() as cur:
            await cur.execute(query, args)
            value = await cur.fetchone()
            if value is None:
                return None

            value["checkpoint"] = json.loads(value["checkpoint"])
            value["metadata"] = json.loads(value["metadata"])
            await self._migrate_pending_sends_for_values(cur, [value])
            return self._load_checkpoint_tuple_from_row(
                value,
                await self._load_channel_values(cur, value),
                await self._load_pending_writes(cur, value),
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
        checkpoint_id = configurable.pop("checkpoint_id", None)
        checkpoint_copy = checkpoint.copy()
        checkpoint_copy["channel_values"] = checkpoint_copy["channel_values"].copy()
        next_config = {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

        blob_values = {}
        for key, value in checkpoint["channel_values"].items():
            if value is None or isinstance(value, (str, int, float, bool)):
                pass
            else:
                blob_values[key] = checkpoint_copy["channel_values"].pop(key)

        async with self._cursor(pipeline=True) as cur:
            if blob_versions := {
                key: version
                for key, version in new_versions.items()
                if key in blob_values
            }:
                await cur.executemany(
                    self.UPSERT_CHECKPOINT_BLOBS_SQL,
                    await asyncio.to_thread(
                        self._dump_blobs,
                        thread_id,
                        checkpoint_ns,
                        blob_values,
                        blob_versions,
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
                    checkpoint["id"],
                    checkpoint_id,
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
            self._dump_writes,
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
        channel_values = self._blob_values_for_checkpoint(
            value["checkpoint"], await cur.fetchall()
        )
        channel_values.extend(value.get("_migrated_channel_values", []))
        return channel_values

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

    async def _migrate_pending_sends_for_values(
        self,
        cur: _ainternal.R,
        values: Sequence[dict[str, Any]],
    ) -> None:
        to_migrate = [
            value
            for value in values
            if value["checkpoint"]["v"] < 4 and value["parent_checkpoint_id"]
        ]
        if not to_migrate:
            return

        await cur.execute(
            self._select_pending_sends_sql(len(to_migrate)),
            (
                to_migrate[0]["thread_id"],
                to_migrate[0]["thread_id"],
                *[value["parent_checkpoint_id"] for value in to_migrate],
                TASKS,
            ),
        )
        grouped_by_parent = defaultdict(list)
        for value in to_migrate:
            grouped_by_parent[value["parent_checkpoint_id"]].append(value)
        sends_by_parent = defaultdict(list)
        for row in await cur.fetchall():
            sends_by_parent[row["checkpoint_id"]].append((row["type"], row["blob"]))
        for parent_id, sends in sends_by_parent.items():
            for value in grouped_by_parent[parent_id]:
                self._migrate_pending_sends(
                    sends,
                    value["checkpoint"],
                    value.setdefault("_migrated_channel_values", []),
                )
