from typing import Any

_EXPORTS = {
    "AIOMySQL56Store": "langgraph.store.mysql.aio56",
    "AIOMySQLStore": "langgraph.store.mysql.aio",
    "AsyncMy56Store": "langgraph.store.mysql.asyncmy56",
    "AsyncMyStore": "langgraph.store.mysql.asyncmy",
    "PyMySQL56Store": "langgraph.store.mysql.pymysql56",
    "PyMySQLStore": "langgraph.store.mysql.pymysql",
}

__all__ = [
    "AIOMySQL56Store",
    "AIOMySQLStore",
    "AsyncMy56Store",
    "AsyncMyStore",
    "PyMySQL56Store",
    "PyMySQLStore",
]


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    from importlib import import_module

    value = getattr(import_module(_EXPORTS[name]), name)
    globals()[name] = value
    return value
