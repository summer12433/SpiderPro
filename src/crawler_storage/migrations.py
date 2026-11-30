"""Forward-only Python runner for the existing SQL manifest and version ledger.

No DSN, connect(), environment credentials, automatic down or database discovery.
Adapters and migration directories are trusted application/operator code, not an
API for uploaded SQL. A successful result is returned only after transaction exit.
"""
from __future__ import annotations

from contextlib import AbstractContextManager
from dataclasses import dataclass, field
import hashlib
import os
from pathlib import Path
import re
import stat
from typing import Any, Protocol, Sequence

from crawler_contracts.schema import ContractError, loads_json

DEFAULT_DIRECTORY = Path(__file__).resolve().parents[2] / "migrations"
MARKER = "crawler-platform-migrations-v1"
MAX_MANIFEST_BYTES = 256 * 1024
MAX_SQL_BYTES = 2 * 1024 * 1024
MAX_REVISIONS = 256
MAX_TOTAL_SQL_BYTES = 16 * 1024 * 1024
HASH = re.compile(r"[0-9a-f]{64}")


class MigrationError(ValueError):
    """Do not copy PG messages/DETAIL/query/connection info into diagnostics."""

    def __init__(self, code: str, sqlstate: str = ""):
        self.code = code
        self.sqlstate = sqlstate if isinstance(sqlstate, str) and re.fullmatch(r"[A-Z0-9]{5}", sqlstate) else ""
        super().__init__(code)


@dataclass(frozen=True)
class Revision:
    version: int
    name: str
    file: str
    sha256: str
    sql: str = field(repr=False)


class Transaction(Protocol):
    def query(self, sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]: ...
    def exec(self, sql: str) -> None: ...


class Adapter(Protocol):
    def transaction(self) -> AbstractContextManager[Transaction]: ...


def _read(path: Path, limit: int, code: str) -> bytes:
    try:
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
                getattr(info, "st_file_attributes", 0) & 0x400):
            raise MigrationError("MIGRATION_PATH_UNSAFE")
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(descriptor, "rb") as handle:
            before = os.fstat(handle.fileno())
            if (before.st_dev, before.st_ino) != (info.st_dev, info.st_ino):
                raise MigrationError("MIGRATION_SOURCE_CHANGED")
            data = handle.read(limit + 1)
            after = os.fstat(handle.fileno())
            if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                raise MigrationError("MIGRATION_SOURCE_CHANGED")
        if len(data) > limit:
            raise MigrationError("MIGRATION_RESOURCE_LIMIT")
        return data
    except OSError:
        raise MigrationError(code) from None


def load_migrations(directory: Path = DEFAULT_DIRECTORY) -> tuple[Revision, ...]:
    """Load a bounded, immutable byte-checked snapshot; never normalize SQL LF."""
    directory = Path(directory)
    try:
        if not directory.is_dir() or directory.is_symlink() or getattr(directory, "is_junction", lambda: False)():
            raise MigrationError("MIGRATION_PATH_UNSAFE")
        manifest = loads_json(_read(directory / "manifest.json", MAX_MANIFEST_BYTES, "MIGRATION_MANIFEST_INVALID"))
    except (ContractError, UnicodeError):
        raise MigrationError("MIGRATION_MANIFEST_INVALID") from None
    if (not isinstance(manifest, dict) or set(manifest) != {"schema", "schema_name", "target_major", "revisions"} or
            manifest["schema"] != "crawler.pg-migrations.v1" or manifest["schema_name"] != "crawler" or
            type(manifest["target_major"]) is not int or manifest["target_major"] != 17 or
            not isinstance(manifest["revisions"], list) or not 1 <= len(manifest["revisions"]) <= MAX_REVISIONS):
        raise MigrationError("MIGRATION_MANIFEST_INVALID")
    revisions = []
    remaining = MAX_TOTAL_SQL_BYTES
    for index, value in enumerate(manifest["revisions"], 1):
        if (not isinstance(value, dict) or set(value) != {"version", "name", "file", "sha256"} or
                type(value["version"]) is not int or value["version"] != index or
                not isinstance(value["name"], str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", value["name"]) or
                not isinstance(value["file"], str) or not re.fullmatch(r"\d{4}_[a-z][a-z0-9_]*\.sql", value["file"]) or
                len(value["file"]) > 128 or int(value["file"][:4]) != index or
                not isinstance(value["sha256"], str) or not HASH.fullmatch(value["sha256"])):
            raise MigrationError("MIGRATION_MANIFEST_INVALID")
        raw = _read(directory / value["file"], min(MAX_SQL_BYTES, remaining), "MIGRATION_SOURCE_UNREADABLE")
        remaining -= len(raw)
        if hashlib.sha256(raw).hexdigest() != value["sha256"]:
            raise MigrationError("MIGRATION_CHECKSUM_MISMATCH")
        try:
            sql = raw.decode("utf-8")
        except UnicodeError:
            raise MigrationError("MIGRATION_SOURCE_INVALID") from None
        if not sql.strip() or "\x00" in sql or sql.startswith("\ufeff"):
            raise MigrationError("MIGRATION_SOURCE_INVALID")
        revisions.append(Revision(**value, sql=sql))
    try:
        files = {p.name for p in directory.iterdir() if p.name.lower().endswith(".sql")}
    except OSError:
        raise MigrationError("MIGRATION_SOURCE_UNREADABLE") from None
    if files != {r.file for r in revisions}:
        raise MigrationError("MIGRATION_UNREGISTERED_SQL")
    return tuple(revisions)


def migration_plan(revisions: tuple[Revision, ...]) -> dict[str, Any]:
    return {"schema": "crawler.pg-migration-plan.v1", "target_major": 17, "database_contacted": False,
            "revisions": [{"version": r.version, "name": r.name, "sha256": r.sha256} for r in revisions]}


def _snapshot_valid(revisions: tuple[Revision, ...]) -> None:
    # Trusted callers may supply synthetic revisions in regression tests, but
    # empty, mutable/tampered or mismatching snapshots must fail before any IO.
    if not isinstance(revisions, tuple) or not revisions or len(revisions) > MAX_REVISIONS:
        raise MigrationError("MIGRATION_SNAPSHOT_INVALID")
    for index, r in enumerate(revisions, 1):
        if (not isinstance(r, Revision) or type(r.version) is not int or r.version != index or
                not isinstance(r.name, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", r.name) or
                not isinstance(r.file, str) or not re.fullmatch(r"\d{4}_[a-z][a-z0-9_]*\.sql", r.file) or
                len(r.file) > 128 or int(r.file[:4]) != index or
                not isinstance(r.sql, str) or not r.sql.strip() or "\x00" in r.sql or r.sql.startswith("\ufeff")):
            raise MigrationError("MIGRATION_SNAPSHOT_INVALID")
        try:
            valid_hash = hashlib.sha256(r.sql.encode("utf-8")).hexdigest() == r.sha256
        except UnicodeError:
            valid_hash = False
        if not valid_hash:
            raise MigrationError("MIGRATION_SNAPSHOT_INVALID")


def _one(tx: Transaction, sql: str) -> dict[str, Any]:
    rows = tx.query(sql)
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise MigrationError("MIGRATION_ADAPTER_INVALID")
    return rows[0]


def apply_migrations(db: Adapter, revisions: tuple[Revision, ...]) -> dict[str, Any]:
    """Same PG17/advisory-lock/ledger algorithm as the existing JS test runner.

    Caller supplies a trusted adapter over ONE exclusively owned connection.
    Transaction callback exit must commit or raise, including COMMIT failures.
    """
    _snapshot_valid(revisions)
    try:
        with db.transaction() as tx:
            # Set isolation before the first SELECT so post-lock history sees
            # committed state even if the connection default was repeatable-read.
            tx.exec("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE;")
            n = _one(tx, "SELECT current_setting('server_version_num') AS n").get("n")
            if (isinstance(n, bool) or not isinstance(n, (str, int)) or not re.fullmatch(r"[0-9]{6}", str(n)) or
                    not 170000 <= int(n) < 180000):
                raise MigrationError("PG_MAJOR_UNSUPPORTED")
            tx.exec("SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '60s';")
            tx.query("SELECT pg_advisory_xact_lock(163403, 1)")
            schemas = _one(tx, "SELECT to_regnamespace('crawler') IS NOT NULL AS app, "
                          "to_regnamespace('crawler_meta') IS NOT NULL AS meta")
            if type(schemas.get("app")) is not bool or type(schemas.get("meta")) is not bool:
                raise MigrationError("MIGRATION_ADAPTER_INVALID")
            if not schemas["meta"]:
                if schemas["app"]:
                    raise MigrationError("UNMANAGED_SCHEMA")
                tx.exec("""CREATE SCHEMA crawler_meta;
REVOKE ALL ON SCHEMA crawler_meta FROM PUBLIC;
COMMENT ON SCHEMA crawler_meta IS 'crawler-platform-migrations-v1';
CREATE TABLE crawler_meta.schema_migrations (
  version integer PRIMARY KEY CHECK (version > 0), name text NOT NULL,
  sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
  applied_at timestamptz NOT NULL DEFAULT clock_timestamp());
REVOKE ALL ON crawler_meta.schema_migrations FROM PUBLIC;""")
            else:
                owner = _one(tx, "SELECT obj_description('crawler_meta'::regnamespace,'pg_namespace') AS marker, "
                             "to_regclass('crawler_meta.schema_migrations') IS NOT NULL AS ledger")
                if owner.get("marker") != MARKER or owner.get("ledger") is not True:
                    raise MigrationError("UNMANAGED_SCHEMA")
            history = tx.query("SELECT version,name,sha256 FROM crawler_meta.schema_migrations ORDER BY version")
            if not isinstance(history, list):
                raise MigrationError("MIGRATION_ADAPTER_INVALID")
            if len(history) > len(revisions):
                raise MigrationError("MIGRATION_DATABASE_NEWER")
            for row, expected in zip(history, revisions):
                if (not isinstance(row, dict) or type(row.get("version")) is not int or row["version"] != expected.version or
                        row.get("name") != expected.name or row.get("sha256") != expected.sha256):
                    raise MigrationError("MIGRATION_HISTORY_MISMATCH")
            if schemas["meta"] and (not history or not schemas["app"]):
                raise MigrationError("MIGRATION_STATE_INVALID")
            applied = []
            for revision in revisions[len(history):]:
                tx.exec(revision.sql)
                tx.query("INSERT INTO crawler_meta.schema_migrations(version,name,sha256) VALUES (%s,%s,%s)",
                         (revision.version, revision.name, revision.sha256))
                applied.append(revision.version)
            if _one(tx, "SELECT to_regnamespace('crawler') IS NOT NULL AS managed").get("managed") is not True:
                raise MigrationError("MIGRATION_STATE_INVALID")
            result = {"schema": "crawler.pg-migration-result.v1", "applied": applied, "current_version": len(revisions)}
        return result  # OUTSIDE the transaction context: COMMIT must have succeeded.
    except MigrationError:
        raise
    except Exception as error:
        raise MigrationError("MIGRATION_SQL_FAILED", getattr(error, "sqlstate", "")) from None
