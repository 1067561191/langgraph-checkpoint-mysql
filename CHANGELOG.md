## Unreleased

- Added package build guidance and restricted source distributions to release files.
- Trimmed runtime dependencies so installed projects only receive library dependencies.
- Made store package exports lazy so each driver extra can be installed independently.
- Added MySQL 5.6-compatible checkpoint saver classes:
  `PyMySQL56Saver`, `AIOMySQL56Saver`, and `AsyncMy56Saver`.
- Added MySQL 5.6-compatible shallow checkpoint saver classes:
  `ShallowPyMySQL56Saver`, `ShallowAIOMySQL56Saver`, and
  `ShallowAsyncMy56Saver`.
- Added MySQL 5.6-compatible store classes:
  `PyMySQL56Store`, `AIOMySQL56Store`, and `AsyncMy56Store`.
- The 5.6 implementations avoid JSON columns, JSON SQL functions, CTEs, generated
  columns, and newer MySQL upsert aliases by storing JSON as `LONGTEXT`, using hash
  primary keys, and doing JSON expansion/filtering in Python.
- Added SQLAlchemy `Session`/`sessionmaker` and `AsyncSession`/`async_sessionmaker`
  support for the MySQL 5.6 saver and store classes, allowing applications to reuse
  existing SQLAlchemy engine pools.
- Fixed the PyMySQL 5.6 SQLAlchemy session test to pass a synchronous
  `sessionmaker` instead of reusing one session across LangGraph executor threads.
- Fixed synchronous SQLAlchemy `sessionmaker` detection for the MySQL 5.6
  adapters when SQLAlchemy provides a `Session` subclass.
- Verified the PyMySQL, asyncmy, and aiomysql SQLAlchemy MySQL 5.6 saver tests
  against real LangChain agent usage in threaded execution contexts.
- Added MySQL 5.6 Store integration tests for PyMySQL, asyncmy, and aiomysql
  SQLAlchemy connections covering setup, put, get, filtered search, and delete.
