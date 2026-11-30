"""Psycopg3 adapter for an already connected, trusted, exclusively owned session.

No connection factory/DSN/environment lookup. Does not close the caller's
connection. Does not nest in an existing transaction or use pipeline mode.
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Sequence

from .migrations import MigrationError


class PsycopgMigrationAdapter:
    def __init__(self, connection):
        # Lazy dependency: offline plan/manifest loading needs no PostgreSQL driver.
        import psycopg
        if not isinstance(connection, psycopg.Connection):
            raise MigrationError("MIGRATION_CONNECTION_INVALID")
        self._connection = connection

    @contextmanager
    def transaction(self):
        import psycopg
        from psycopg import pq
        conn = self._connection
        if conn.closed or conn.broken:
            raise MigrationError("MIGRATION_CONNECTION_INVALID")
        if conn.info.transaction_status != pq.TransactionStatus.IDLE:
            raise MigrationError("MIGRATION_CONNECTION_NOT_IDLE")
        if conn.info.pipeline_status != pq.PipelineStatus.OFF:
            raise MigrationError("MIGRATION_PIPELINE_UNSUPPORTED")
        if conn.cursor_factory is not psycopg.Cursor:
            raise MigrationError("MIGRATION_CURSOR_UNSUPPORTED")
        # psycopg.transaction(), NOT `with conn`, so the caller retains its
        # open connection. Top-level context exit handles commit and rollback.
        with conn.transaction():
            yield _PsycopgTransaction(conn)


class _PsycopgTransaction:
    def __init__(self, connection):
        self._connection = connection

    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        from psycopg.rows import dict_row
        # Override caller factories; no interpolation or raw SQL/params logging.
        with self._connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql, params, prepare=False)
            return cursor.fetchall() if cursor.description is not None else []

    def exec(self, sql: str) -> None:
        with self._connection.cursor() as cursor:
            # No parameters: preserve full multi-statement SQL and PL/pgSQL
            # dollar quoting, not naive ';' splitting or placeholder rewriting.
            cursor.execute(sql, prepare=False)
            while cursor.nextset():
                pass  # Drain all results/errors before returning to the runner.
