from __future__ import annotations

import urllib.parse
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import pymysql
from pymysql.cursors import DictCursor
from typing_extensions import Self, override

from langgraph.checkpoint.mysql import Conn as BaseConn
from langgraph.checkpoint.mysql.base56 import BaseSyncMySQL56Saver
from langgraph.checkpoint.mysql.shallow56 import BaseShallowSyncMySQL56Saver

Conn = BaseConn[pymysql.Connection]  # type: ignore


class PyMySQL56Saver(BaseSyncMySQL56Saver[pymysql.Connection, DictCursor]):
    """Checkpointer for MySQL 5.6-compatible databases."""

    @staticmethod
    def parse_conn_string(conn_string: str) -> dict[str, Any]:
        parsed = urllib.parse.urlparse(conn_string)
        params_as_dict = dict(urllib.parse.parse_qsl(parsed.query))

        return {
            "host": parsed.hostname,
            "user": parsed.username,
            "password": parsed.password or "",
            "database": parsed.path[1:] or None,
            "port": parsed.port or 3306,
            "unix_socket": params_as_dict.get("unix_socket"),
        }

    @classmethod
    @contextmanager
    def from_conn_string(
        cls,
        conn_string: str,
    ) -> Iterator[Self]:
        with pymysql.connect(
            **cls.parse_conn_string(conn_string),
            autocommit=True,
        ) as conn:
            yield cls(conn)

    @override
    @staticmethod
    def _get_cursor_from_connection(conn: pymysql.Connection) -> DictCursor:
        return conn.cursor(DictCursor)


class ShallowPyMySQL56Saver(BaseShallowSyncMySQL56Saver[pymysql.Connection, DictCursor]):
    """Shallow checkpointer for MySQL 5.6-compatible databases."""

    @classmethod
    @contextmanager
    def from_conn_string(
        cls,
        conn_string: str,
    ) -> Iterator[Self]:
        with pymysql.connect(
            **PyMySQL56Saver.parse_conn_string(conn_string),
            autocommit=True,
        ) as conn:
            yield cls(conn)

    @override
    @staticmethod
    def _get_cursor_from_connection(conn: pymysql.Connection) -> DictCursor:
        return conn.cursor(DictCursor)


__all__ = ["PyMySQL56Saver", "ShallowPyMySQL56Saver", "Conn"]
