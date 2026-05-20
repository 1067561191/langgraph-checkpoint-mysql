from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import Any, Generic, cast

from langgraph.checkpoint.mysql import _ainternal, _internal
from langgraph.checkpoint.mysql._sqlalchemy import (
    get_async_connection,
    get_sync_connection,
)
from langgraph.store.base import PutOp, Result, SearchOp
from langgraph.store.mysql.aio_base import BaseAsyncMySQLStore
from langgraph.store.mysql.base import (
    BaseSyncMySQLStore,
    Row,
    _decode_ns_bytes,
    _group_ops,
    _namespace_to_text,
    _row_to_search_item,
)

MIGRATIONS: Sequence[str] = [
    """
CREATE TABLE IF NOT EXISTS store (
    prefix VARCHAR(500) NOT NULL,
    prefix_hash BINARY(16) NOT NULL,
    `key` VARCHAR(150) NOT NULL,
    key_hash BINARY(16) NOT NULL,
    value LONGTEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (prefix_hash, key_hash)
);
""",
    """
CREATE INDEX store_prefix_hash_idx ON store (prefix_hash);
""",
]


class MySQL56StoreMixin:
    MIGRATIONS = MIGRATIONS

    def _prepare_batch_PUT_queries(
        self,
        put_ops: Sequence[tuple[int, PutOp]],
    ) -> list[tuple[str, Sequence]]:
        dedupped_ops: dict[tuple[tuple[str, ...], str], PutOp] = {}
        for _, op in put_ops:
            dedupped_ops[(op.namespace, op.key)] = op

        inserts: list[PutOp] = []
        deletes: list[PutOp] = []
        for op in dedupped_ops.values():
            if op.value is None:
                deletes.append(op)
            else:
                inserts.append(op)

        queries: list[tuple[str, Sequence]] = []

        if deletes:
            namespace_groups: dict[tuple[str, ...], list[str]] = {}
            for op in deletes:
                namespace_groups.setdefault(op.namespace, []).append(op.key)
            for namespace, keys in namespace_groups.items():
                placeholders = ",".join(["%s"] * len(keys))
                query = (
                    f"DELETE FROM store WHERE prefix = %s AND `key` IN ({placeholders})"
                )
                params = (_namespace_to_text(namespace), *keys)
                queries.append((query, params))

        if inserts:
            values = []
            insertion_params = []
            for op in inserts:
                values.append(
                    "("
                    "%s, UNHEX(MD5(%s)), "
                    "%s, UNHEX(MD5(%s)), "
                    "%s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP"
                    ")"
                )
                prefix = _namespace_to_text(op.namespace)
                insertion_params.extend(
                    [
                        prefix,
                        prefix,
                        op.key,
                        op.key,
                        json.dumps(op.value),
                    ]
                )
            values_str = ",".join(values)
            query = f"""
                INSERT INTO store (
                    prefix,
                    prefix_hash,
                    `key`,
                    key_hash,
                    value,
                    created_at,
                    updated_at
                )
                VALUES {values_str}
                ON DUPLICATE KEY UPDATE
                    value = VALUES(value),
                    updated_at = CURRENT_TIMESTAMP
            """
            queries.append((query, insertion_params))

        return queries

    def _prepare_56_search_query(
        self,
        op: SearchOp,
    ) -> tuple[str, list[Any], bool]:
        query = """
            SELECT prefix, `key`, value, created_at, updated_at
            FROM store
            WHERE prefix LIKE %s
            ORDER BY updated_at DESC
        """
        params: list[Any] = [f"{_namespace_to_text(op.namespace_prefix)}%"]
        has_filter = bool(op.filter)
        if not has_filter:
            query += " LIMIT %s OFFSET %s"
            params.extend([op.limit, op.offset])
        return query, params, has_filter

    def _matches_filter(self, value: dict[str, Any], filter: dict[str, Any] | None) -> bool:
        if not filter:
            return True

        for key, expected in filter.items():
            actual = value.get(key)
            if isinstance(expected, dict):
                if not all(
                    self._matches_operator(actual, op, op_expected)
                    for op, op_expected in expected.items()
                ):
                    return False
            elif actual != expected:
                return False
        return True

    @staticmethod
    def _matches_operator(actual: Any, op: str, expected: Any) -> bool:
        if op == "$eq":
            return actual == expected
        if op == "$gt":
            return actual > expected
        if op == "$gte":
            return actual >= expected
        if op == "$lt":
            return actual < expected
        if op == "$lte":
            return actual <= expected
        if op == "$ne":
            return actual != expected
        raise ValueError(f"Unsupported operator: {op}")

    def _filter_search_rows(
        self,
        rows: Sequence[Row],
        op: SearchOp,
    ) -> list[Row]:
        if not op.filter:
            return list(rows)

        filtered = []
        for row in rows:
            value = row["value"]
            if not isinstance(value, dict):
                value = json.loads(value)
            if self._matches_filter(value, op.filter):
                filtered.append(row)
        return filtered[op.offset : op.offset + op.limit]


class BaseSyncMySQL56Store(
    MySQL56StoreMixin,
    BaseSyncMySQLStore[_internal.C, _internal.R],
    Generic[_internal.C, _internal.R],
):
    @contextmanager
    def _cursor(self, *, pipeline: bool = False) -> Any:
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

    def setup(self) -> None:
        def _get_version(cur: _internal.R, table: str) -> int:
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    v INTEGER PRIMARY KEY
                )
            """
            )
            cur.execute(f"SELECT v FROM {table} ORDER BY v DESC LIMIT 1")
            row = cur.fetchone()
            if row is None:
                version = -1
            else:
                version = row["v"]
            return version

        with self._cursor(pipeline=True) as cur:
            version = _get_version(cur, table="store_migrations")
            for v, sql in enumerate(self.MIGRATIONS[version + 1 :], start=version + 1):
                cur.execute(sql)
                cur.execute("INSERT INTO store_migrations (v) VALUES (%s)", (v,))

    def _batch_search_ops(
        self,
        search_ops: Sequence[tuple[int, SearchOp]],
        results: list[Result],
        cur: _internal.R,
    ) -> None:
        for idx, op in search_ops:
            query, params, _ = self._prepare_56_search_query(op)
            cur.execute(query, params)
            rows = self._filter_search_rows(cast(list[Row], cur.fetchall()), op)
            results[idx] = [
                _row_to_search_item(
                    _decode_ns_bytes(row["prefix"]), row, loader=self._deserializer
                )
                for row in rows
            ]


class BaseAsyncMySQL56Store(
    MySQL56StoreMixin,
    BaseAsyncMySQLStore[_ainternal.C, _ainternal.R],
    Generic[_ainternal.C, _ainternal.R],
):
    async def abatch(self, ops: Iterable[Any]) -> list[Result]:
        grouped_ops, num_ops = _group_ops(ops)
        results: list[Result] = [None] * num_ops

        async with get_async_connection(self.conn) as conn:
            await self._execute_batch(grouped_ops, results, conn)

        return results

    @asynccontextmanager
    async def _cursor(
        self, conn: _ainternal.C | None = None, *, pipeline: bool = False
    ) -> Any:
        if conn is None:
            async with get_async_connection(self.conn) as owned_conn:
                async with self._cursor(owned_conn, pipeline=pipeline) as cur:
                    yield cur
            return

        if pipeline:
            async with self.lock:
                await conn.begin()
                try:
                    async with self._get_cursor_from_connection(conn) as cur:
                        yield cur
                    await conn.commit()
                except:
                    await conn.rollback()
                    raise
        else:
            async with self.lock, self._get_cursor_from_connection(conn) as cur:
                yield cur

    async def setup(self) -> None:
        async def _get_version(cur: _ainternal.R, table: str) -> int:
            await cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    v INTEGER PRIMARY KEY
                )
            """
            )
            await cur.execute(f"SELECT v FROM {table} ORDER BY v DESC LIMIT 1")
            row = await cur.fetchone()
            if row is None:
                version = -1
            else:
                version = row["v"]
            return version

        async with self._cursor(pipeline=True) as cur:
            version = await _get_version(cur, table="store_migrations")
            for v, sql in enumerate(self.MIGRATIONS[version + 1 :], start=version + 1):
                await cur.execute(sql)
                await cur.execute("INSERT INTO store_migrations (v) VALUES (%s)", (v,))

    async def _batch_search_ops(
        self,
        search_ops: Sequence[tuple[int, SearchOp]],
        results: list[Result],
        cur: _ainternal.R,
    ) -> None:
        for idx, op in search_ops:
            query, params, _ = self._prepare_56_search_query(op)
            await cur.execute(query, params)
            rows = self._filter_search_rows(cast(list[Row], await cur.fetchall()), op)
            results[idx] = [
                _row_to_search_item(
                    _decode_ns_bytes(row["prefix"]), row, loader=self._deserializer
                )
                for row in rows
            ]
