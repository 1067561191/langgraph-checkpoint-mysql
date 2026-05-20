# LangGraph Checkpoint MySQL

Implementation of LangGraph CheckpointSaver that uses MySQL.

> [!TIP]
> The code in this repository tries to mimic the code in [langgraph-checkpoint-postgres](https://github.com/langchain-ai/langgraph/tree/main/libs/checkpoint-postgres) as much as possible to enable keeping in sync with the official checkpointer implementation.

> [!NOTE]
> In order to keep the queries close to the Postgres queries, we use features that require MySQL >= 8.0.19 or MariaDB >= 10.7.1.

> [!NOTE]
> MySQL >= 9.6.0 discontinued using the MD5 function in generated columns, but we have not created a migration path for this yet.

## Dependencies

- To use synchronous `PyMySQLSaver`, install `langgraph-checkpoint-mysql[pymysql]`.
- To use asynchronous `AIOMySQLSaver`, install `langgraph-checkpoint-mysql[aiomysql]`.
- To use asynchronous `AsyncMySaver`, install `langgraph-checkpoint-mysql[asyncmy]`.
- To use MySQL 5.6-compatible checkpoint savers, import `PyMySQL56Saver`,
  `AIOMySQL56Saver`, or `AsyncMy56Saver` from the matching `*56` module.
- To use MySQL 5.6-compatible stores, import `PyMySQL56Store`,
  `AIOMySQL56Store`, or `AsyncMy56Store`.

There is currently no support for other drivers.

## Packaging

Build wheel and source distributions:

```bash
uv build
```

Install the built wheel in another project:

```bash
pip install path/to/langgraph_checkpoint_mysql-3.0.0-py3-none-any.whl
```

For local development against this repository from another project:

```bash
pip install -e path/to/langgraph-checkpoint-mysql[pymysql]
```

## Usage

> [!IMPORTANT]
> When using MySQL checkpointers for the first time, make sure to call `.setup()` method on them to create required tables. See example below.

> [!IMPORTANT]
> When manually creating MySQL connections and passing them to `PyMySQLSaver` or `AIOMySQLSaver`, make sure to include `autocommit=True`.
>
> **Why this parameter is required:**
> - `autocommit=True`: Required for the `.setup()` method to properly commit the checkpoint tables to the database. Without this, table creation may not be persisted.

```python
from langgraph.checkpoint.mysql.pymysql import PyMySQLSaver

write_config = {"configurable": {"thread_id": "1", "checkpoint_ns": ""}}
read_config = {"configurable": {"thread_id": "1"}}

DB_URI = "mysql://mysql:mysql@localhost:3306/mysql"
with PyMySQLSaver.from_conn_string(DB_URI) as checkpointer:
    # call .setup() the first time you're using the checkpointer
    checkpointer.setup()
    checkpoint = {
        "v": 4,
        "ts": "2024-07-31T20:14:19.804150+00:00",
        "id": "1ef4f797-8335-6428-8001-8a1503f9b875",
        "channel_values": {
            "my_key": "meow",
            "node": "node"
        },
        "channel_versions": {
            "__start__": 2,
            "my_key": 3,
            "start:node": 3,
            "node": 3
        },
        "versions_seen": {
            "__input__": {},
            "__start__": {
            "__start__": 1
            },
            "node": {
            "start:node": 2
            }
        },
    }

    # store checkpoint
    checkpointer.put(write_config, checkpoint, {}, {})

    # load checkpoint
    checkpointer.get(read_config)

    # list checkpoints
    list(checkpointer.list(read_config))
```

### Async

```python
from langgraph.checkpoint.mysql.aio import AIOMySQLSaver

async with AIOMySQLSaver.from_conn_string(DB_URI) as checkpointer:
    checkpoint = {
        "v": 4,
        "ts": "2024-07-31T20:14:19.804150+00:00",
        "id": "1ef4f797-8335-6428-8001-8a1503f9b875",
        "channel_values": {
            "my_key": "meow",
            "node": "node"
        },
        "channel_versions": {
            "__start__": 2,
            "my_key": 3,
            "start:node": 3,
            "node": 3
        },
        "versions_seen": {
            "__input__": {},
            "__start__": {
            "__start__": 1
            },
            "node": {
            "start:node": 2
            }
        },
    }

    # store checkpoint
    await checkpointer.aput(write_config, checkpoint, {}, {})

    # load checkpoint
    await checkpointer.aget(read_config)

    # list checkpoints
    [c async for c in checkpointer.alist(read_config)]
```

### MySQL 5.6

MySQL 5.6 does not support the JSON column type or the JSON query functions used by
the default implementations. Use the dedicated 5.6 classes instead:

```python
from langgraph.checkpoint.mysql.pymysql56 import PyMySQL56Saver
from langgraph.store.mysql import PyMySQL56Store

with PyMySQL56Saver.from_conn_string(DB_URI) as checkpointer:
    checkpointer.setup()

with PyMySQL56Store.from_conn_string(DB_URI) as store:
    store.setup()
```

The 5.6 classes can also be constructed with SQLAlchemy sessions created from
`sessionmaker` or `async_sessionmaker`, so applications can reuse their existing
SQLAlchemy engine pools:

```python
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from langgraph.checkpoint.mysql.pymysql56 import PyMySQL56Saver

engine = create_engine("mysql+pymysql://user:password@localhost/db")
SessionLocal = sessionmaker(bind=engine)

with SessionLocal() as session:
    checkpointer = PyMySQL56Saver(session)
    checkpointer.setup()
```
