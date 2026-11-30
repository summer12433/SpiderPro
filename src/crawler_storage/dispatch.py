"""PostgreSQL S2 identity, dispatch admission, TaskAccepted and relay operations.

The caller supplies one exclusively owned, already connected Psycopg session.
Redis publication remains outside these transactions and is at-least-once.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
import json
import re
from typing import Any, Iterator, Mapping
from uuid import UUID, uuid4

from crawler_contracts.identity_dispatch import (
    AdmissionResult, PersistedDispatchAuthorization, WorkerPrincipal,
    WORKER_ID, audit_event, normalize_trust_domain,
)
from crawler_contracts.schema import ContractError
from .migrations import MigrationError, Transaction
from .psycopg_migrations import PsycopgMigrationAdapter

SHA256 = re.compile(r"^[0-9a-f]{64}$")
ACTOR_ID = re.compile(r"^[A-Za-z0-9._:@/-]{1,128}$")


class DispatchStoreError(ValueError):
    """Value-free storage errors; SQL text, parameters and payloads are omitted."""

    def __init__(self, code: str, sqlstate: str = ""):
        self.code = code
        self.sqlstate = sqlstate if isinstance(sqlstate, str) and re.fullmatch(r"[A-Z0-9]{5}", sqlstate) else ""
        super().__init__(code)


@dataclass(frozen=True)
class WorkerRegistration:
    worker_id: str
    trust_domain: str
    certificate_sha256: str
    status: str


@dataclass(frozen=True)
class RelayMessage:
    claim_id: str
    admission_id: str
    dispatch_id: str
    message_id: str
    run_id: str
    attempt_id: str
    worker_id: str
    fencing_generation: int
    payload_sha256: str
    publication_attempts: int
    payload: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class AdmissionReceipt:
    """Credential-free replay receipt. The raw lease token is never returned."""

    admission_id: str
    dispatch_id: str
    run_id: str
    attempt_id: str
    worker_id: str
    fencing_generation: int
    replayed: bool


def _uuid(value: str, code: str) -> str:
    try:
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError
    except (ValueError, AttributeError, TypeError):
        raise DispatchStoreError(code) from None
    return value


def _certificate(certificate_sha256: str) -> str:
    if not isinstance(certificate_sha256, str) or not SHA256.fullmatch(certificate_sha256):
        raise DispatchStoreError("IDENTITY_CERTIFICATE_INVALID")
    return certificate_sha256


def _worker_id(worker_id: str) -> str:
    if (not isinstance(worker_id, str) or not WORKER_ID.fullmatch(worker_id) or
            worker_id in (".", "..") or "%" in worker_id):
        raise DispatchStoreError("IDENTITY_WORKER_ID_INVALID")
    return worker_id


def _registration_times(not_before: datetime, not_after: datetime) -> None:
    for value in (not_before, not_after):
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise DispatchStoreError("IDENTITY_TIME_INVALID")
    if not_before >= not_after:
        raise DispatchStoreError("IDENTITY_CERTIFICATE_INVALID")


class PsycopgDispatchStore:
    """Durable S2 operations over an existing trusted connection; never connects itself."""

    def __init__(self, connection):
        try:
            self._adapter = PsycopgMigrationAdapter(connection)
        except MigrationError:
            raise DispatchStoreError("DISPATCH_CONNECTION_INVALID") from None

    @contextmanager
    def _transaction(self) -> Iterator[Transaction]:
        try:
            with self._adapter.transaction() as tx:
                tx.exec("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE;")
                yield tx
        except DispatchStoreError:
            raise
        except ContractError as error:
            raise DispatchStoreError(error.code) from None
        except Exception as error:
            raise DispatchStoreError("DISPATCH_DATABASE_FAILURE", getattr(error, "sqlstate", "")) from None

    @staticmethod
    def _one(rows: list[dict[str, Any]], code: str = "DISPATCH_DATABASE_STATE_INVALID") -> dict[str, Any]:
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
            raise DispatchStoreError(code)
        return rows[0]

    @staticmethod
    def _audit(tx: Transaction, *, actor_kind: str, actor_id: str, action: str, outcome: str,
               reason_code: str | None = None, worker_id: str | None = None,
               run_id: str | None = None, attempt_id: str | None = None,
               dispatch_id: str | None = None, fencing_generation: int | None = None,
               payload_sha256: str | None = None, certificate_sha256: str | None = None) -> None:
        event_time = PsycopgDispatchStore._one(tx.query("SELECT clock_timestamp() AS now"))["now"]
        event = audit_event(
            event_id=str(uuid4()), occurred_at=event_time, actor_kind=actor_kind, actor_id=actor_id,
            action=action, outcome=outcome, reason_code=reason_code, worker_id=worker_id,
            run_id=run_id, attempt_id=attempt_id, dispatch_id=dispatch_id,
            fencing_generation=fencing_generation, payload_sha256=payload_sha256,
            certificate_sha256=certificate_sha256,
        )
        tx.query(
            """INSERT INTO crawler.audit_events
            (event_id,occurred_at,actor_kind,actor_id,action,outcome,reason_code,worker_id,
             run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256,certificate_sha256)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING event_id""",
            (event["event_id"], event["occurred_at"], event["actor_kind"], event["actor_id"],
             event["action"], event["outcome"], event.get("reason_code"), event.get("worker_id"),
             event.get("run_id"), event.get("attempt_id"), event.get("dispatch_id"),
             event.get("fencing_generation"), event.get("payload_sha256"), event.get("certificate_sha256")),
        )

    def register_worker(self, *, worker_id: str, trust_domain: str, certificate_sha256: str,
                        not_before: datetime, not_after: datetime, actor_id: str) -> WorkerRegistration:
        _worker_id(worker_id)
        domain = normalize_trust_domain(trust_domain)
        fingerprint = _certificate(certificate_sha256)
        _registration_times(not_before, not_after)
        if not isinstance(actor_id, str) or not ACTOR_ID.fullmatch(actor_id):
            raise DispatchStoreError("IDENTITY_ACTOR_INVALID")
        with self._transaction() as tx:
            exists = tx.query("SELECT worker_id FROM crawler.workers WHERE worker_id=%s FOR UPDATE", (worker_id,))
            if exists:
                raise DispatchStoreError("WORKER_ALREADY_REGISTERED")
            current = self._one(tx.query("SELECT clock_timestamp() AS now"))["now"]
            if not not_before <= current < not_after:
                raise DispatchStoreError("IDENTITY_CERTIFICATE_NOT_CURRENT")
            tx.query(
                """INSERT INTO crawler.workers(worker_id,trust_domain,status,created_by)
                VALUES (%s,%s,'ACTIVE',%s) RETURNING worker_id""",
                (worker_id, domain, actor_id),
            )
            tx.query(
                """INSERT INTO crawler.worker_certificates
                (certificate_sha256,worker_id,not_before,not_after,registered_by)
                VALUES (%s,%s,%s,%s,%s) RETURNING certificate_sha256""",
                (fingerprint, worker_id, not_before, not_after, actor_id),
            )
            self._audit(tx, actor_kind="operator", actor_id=actor_id, action="worker.registry.created",
                        outcome="accepted", worker_id=worker_id, certificate_sha256=fingerprint)
        return WorkerRegistration(worker_id, domain, fingerprint, "ACTIVE")

    def add_worker_certificate(self, *, worker_id: str, certificate_sha256: str,
                               not_before: datetime, not_after: datetime, actor_id: str) -> None:
        _worker_id(worker_id)
        fingerprint = _certificate(certificate_sha256)
        _registration_times(not_before, not_after)
        if not isinstance(actor_id, str) or not ACTOR_ID.fullmatch(actor_id):
            raise DispatchStoreError("IDENTITY_ACTOR_INVALID")
        with self._transaction() as tx:
            worker = tx.query("SELECT status FROM crawler.workers WHERE worker_id=%s FOR UPDATE", (worker_id,))
            if not worker:
                raise DispatchStoreError("IDENTITY_WORKER_UNREGISTERED")
            if worker[0].get("status") == "DISABLED":
                raise DispatchStoreError("IDENTITY_WORKER_DISABLED")
            try:
                tx.query(
                    """INSERT INTO crawler.worker_certificates
                    (certificate_sha256,worker_id,not_before,not_after,registered_by)
                    VALUES (%s,%s,%s,%s,%s) RETURNING certificate_sha256""",
                    (fingerprint, worker_id, not_before, not_after, actor_id),
                )
            except Exception as error:
                if getattr(error, "sqlstate", "") == "23505":
                    raise DispatchStoreError("IDENTITY_CERTIFICATE_CONFLICT") from None
                raise
            self._audit(tx, actor_kind="operator", actor_id=actor_id,
                        action="worker.registry.certificate_added", outcome="accepted",
                        worker_id=worker_id, certificate_sha256=fingerprint)

    def revoke_worker_certificate(self, *, worker_id: str, certificate_sha256: str,
                                  actor_id: str) -> bool:
        _worker_id(worker_id)
        fingerprint = _certificate(certificate_sha256)
        if not isinstance(actor_id, str) or not ACTOR_ID.fullmatch(actor_id):
            raise DispatchStoreError("IDENTITY_ACTOR_INVALID")
        with self._transaction() as tx:
            rows = tx.query(
                """UPDATE crawler.worker_certificates SET revoked_at=clock_timestamp()
                WHERE worker_id=%s AND certificate_sha256=%s AND revoked_at IS NULL
                RETURNING worker_id""", (worker_id, fingerprint),
            )
            if not rows:
                exists = tx.query(
                    "SELECT revoked_at FROM crawler.worker_certificates WHERE worker_id=%s AND certificate_sha256=%s",
                    (worker_id, fingerprint),
                )
                if exists and exists[0].get("revoked_at") is not None:
                    return False
                raise DispatchStoreError("IDENTITY_CERTIFICATE_UNREGISTERED")
            self._audit(tx, actor_kind="operator", actor_id=actor_id,
                        action="worker.registry.certificate_revoked", outcome="accepted",
                        worker_id=worker_id, certificate_sha256=fingerprint)
            return True

    def set_worker_enabled(self, *, worker_id: str, enabled: bool, actor_id: str) -> None:
        _worker_id(worker_id)
        if type(enabled) is not bool or not isinstance(actor_id, str) or not ACTOR_ID.fullmatch(actor_id):
            raise DispatchStoreError("IDENTITY_REGISTRATION_INVALID")
        status = "ACTIVE" if enabled else "DISABLED"
        action = "worker.registry.enabled" if enabled else "worker.registry.disabled"
        with self._transaction() as tx:
            worker = tx.query("SELECT status FROM crawler.workers WHERE worker_id=%s FOR UPDATE", (worker_id,))
            if not worker:
                raise DispatchStoreError("IDENTITY_WORKER_UNREGISTERED")
            if enabled:
                active_cert = tx.query(
                    """SELECT 1 FROM crawler.worker_certificates WHERE worker_id=%s AND revoked_at IS NULL
                    AND not_before <= clock_timestamp() AND not_after > clock_timestamp() LIMIT 1""", (worker_id,),
                )
                if not active_cert:
                    raise DispatchStoreError("IDENTITY_CERTIFICATE_UNREGISTERED")
            tx.query("UPDATE crawler.workers SET status=%s,updated_at=clock_timestamp() WHERE worker_id=%s RETURNING worker_id",
                     (status, worker_id))
            self._audit(tx, actor_kind="operator", actor_id=actor_id, action=action,
                        outcome="accepted", worker_id=worker_id)

    def load_active_fingerprints(self, *, trust_domain: str) -> dict[str, tuple[str, ...]]:
        domain = normalize_trust_domain(trust_domain)
        with self._transaction() as tx:
            rows = tx.query(
                """SELECT w.worker_id,c.certificate_sha256 FROM crawler.workers w
                JOIN crawler.worker_certificates c USING (worker_id)
                WHERE w.trust_domain=%s AND w.status='ACTIVE' AND c.revoked_at IS NULL
                  AND c.not_before <= clock_timestamp() AND c.not_after > clock_timestamp()
                ORDER BY w.worker_id,c.certificate_sha256""", (domain,),
            )
        result: dict[str, list[str]] = {}
        for row in rows:
            worker, fingerprint = row.get("worker_id"), row.get("certificate_sha256")
            try:
                _worker_id(worker)
            except DispatchStoreError:
                raise DispatchStoreError("IDENTITY_REGISTRY_STATE_INVALID") from None
            if not isinstance(fingerprint, str) or not SHA256.fullmatch(fingerprint):
                raise DispatchStoreError("IDENTITY_REGISTRY_STATE_INVALID")
            result.setdefault(worker, []).append(fingerprint)
        return {worker: tuple(fingerprints) for worker, fingerprints in result.items()}

    def commit_dispatch_admission(
        self, *,
        admission_id: str,
        run_id: str,
        project_version_id: str,
        attempt_id: str,
        dispatch_id: str,
        message_id: str,
        worker_id: str,
        idempotency_key: str,
        lease_token: str,
        lease_seconds: int,
        task_payload: Mapping[str, Any],
    ) -> AdmissionReceipt:
        """Create or replay one fully bound dispatch admission.

        The database reserves ``run.generation + 1``, then commits
        Run/Attempt/Outbox/Admission in the caller transaction. The receipt
        exposes only the lease-token digest; task JSON remains in Outbox.
        """
        admission = _uuid(admission_id, "DISPATCH_ADMISSION_ID_INVALID")
        run = _uuid(run_id, "DISPATCH_RUN_ID_INVALID")
        attempt = _uuid(attempt_id, "DISPATCH_ATTEMPT_ID_INVALID")
        dispatch = _uuid(dispatch_id, "DISPATCH_ID_INVALID")
        message = _uuid(message_id, "DISPATCH_MESSAGE_ID_INVALID")
        try:
            worker = _worker_id(worker_id)
        except DispatchStoreError:
            raise DispatchStoreError("DISPATCH_ADMISSION_INVALID") from None
        if (not isinstance(project_version_id, str) or
                not 1 <= len(project_version_id) <= 256 or
                not isinstance(idempotency_key, str) or not ACTOR_ID.fullmatch(idempotency_key)):
            raise DispatchStoreError("DISPATCH_ADMISSION_INVALID")
        if not isinstance(lease_token, str) or not 16 <= len(lease_token) <= 256:
            raise DispatchStoreError("DISPATCH_ADMISSION_INVALID")
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise DispatchStoreError("DISPATCH_ADMISSION_INVALID")
        if not isinstance(task_payload, Mapping):
            raise DispatchStoreError("DISPATCH_ADMISSION_INVALID")
        try:
            encoded = json.dumps(dict(task_payload), ensure_ascii=False, separators=(",", ":"))
        except (TypeError, ValueError):
            raise DispatchStoreError("DISPATCH_ADMISSION_INVALID") from None
        with self._transaction() as tx:
            row = self._one(tx.query(
                """SELECT out_admission_id::text,out_dispatch_id::text,out_run_id::text,
                    out_attempt_id::text,out_worker_id,out_fencing_generation,
                    out_replayed
                FROM crawler.commit_dispatch_admission(
                    %s::uuid,%s::uuid,%s,%s::uuid,%s::uuid,%s::uuid,%s,%s,%s,%s,%s::jsonb)""",
                (admission, run, project_version_id, attempt, dispatch, message, worker,
                 idempotency_key, lease_token, lease_seconds, encoded),
            ), "DISPATCH_ADMISSION_RESULT_INVALID")
        try:
            values = (
                _uuid(row.get("out_admission_id"), "DISPATCH_ADMISSION_RESULT_INVALID"),
                _uuid(row.get("out_dispatch_id"), "DISPATCH_ADMISSION_RESULT_INVALID"),
                _uuid(row.get("out_run_id"), "DISPATCH_ADMISSION_RESULT_INVALID"),
                _uuid(row.get("out_attempt_id"), "DISPATCH_ADMISSION_RESULT_INVALID"),
                _worker_id(row.get("out_worker_id")),
            )
        except DispatchStoreError:
            raise DispatchStoreError("DISPATCH_ADMISSION_RESULT_INVALID") from None
        generation = row.get("out_fencing_generation")
        replayed = row.get("out_replayed")
        if type(generation) is not int or generation < 1 or type(replayed) is not bool:
            raise DispatchStoreError("DISPATCH_ADMISSION_RESULT_INVALID")
        if values[0] != admission or values[1] != dispatch or values[2] != run or values[3] != attempt or values[4] != worker:
            raise DispatchStoreError("DISPATCH_ADMISSION_RESULT_INVALID")
        return AdmissionReceipt(*values, generation, replayed)

    def accept_task(self, principal: WorkerPrincipal, *, dispatch_id: str,
                    message_id: str) -> AdmissionResult:
        dispatch = _uuid(dispatch_id, "DISPATCH_ID_INVALID")
        ack_message = _uuid(message_id, "DISPATCH_MESSAGE_ID_INVALID")
        if not isinstance(principal, WorkerPrincipal):
            raise DispatchStoreError("IDENTITY_PRINCIPAL_INVALID")
        fingerprint = _certificate(principal.certificate_sha256)
        try:
            _worker_id(principal.worker_id)
        except DispatchStoreError:
            raise DispatchStoreError("IDENTITY_PRINCIPAL_INVALID") from None
        if normalize_trust_domain(principal.trust_domain) != principal.trust_domain:
            raise DispatchStoreError("IDENTITY_PRINCIPAL_INVALID")
        with self._transaction() as tx:
            certificate = tx.query(
                """SELECT 1 FROM crawler.workers w JOIN crawler.worker_certificates c USING (worker_id)
                WHERE w.worker_id=%s AND w.trust_domain=%s AND w.status='ACTIVE'
                  AND c.certificate_sha256=%s AND c.revoked_at IS NULL
                  AND c.not_before <= clock_timestamp() AND c.not_after > clock_timestamp()
                FOR SHARE OF w,c""",
                (principal.worker_id, principal.trust_domain, fingerprint),
            )
            if not certificate:
                raise DispatchStoreError("IDENTITY_CERTIFICATE_UNREGISTERED")
            existing = tx.query(
                """SELECT worker_id,message_id::text FROM crawler.dispatch_inbox
                WHERE dispatch_id=%s FOR UPDATE""", (dispatch,),
            )
            if existing:
                self._check_duplicate(existing[0], principal.worker_id, ack_message)
                self._audit(tx, actor_kind="worker", actor_id=principal.worker_id,
                            action="dispatch.outbox.replayed", outcome="duplicate",
                            worker_id=principal.worker_id, dispatch_id=dispatch)
                return AdmissionResult("duplicate", dispatch)

            authorization = self._one(tx.query(
                """SELECT o.dispatch_id::text,o.message_id::text,o.run_id::text,o.attempt_id::text,
                    o.worker_id,o.fencing_generation,
                    encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex') AS payload_sha256,
                    a2.payload_sha256 AS admission_payload_sha256,
                    r.active_attempt_id::text,r.fencing_generation AS run_generation,r.state AS run_state,
                    a.state AS attempt_state,a.accepted_at,a.lease_expires_at > clock_timestamp() AS lease_live
                FROM crawler.outbox_messages o
                JOIN crawler.dispatch_admissions a2 ON a2.dispatch_id=o.dispatch_id
                    AND a2.run_id=o.run_id AND a2.attempt_id=o.attempt_id
                    AND a2.worker_id=o.worker_id AND a2.fencing_generation=o.fencing_generation
                    AND a2.lease_token_sha256=o.lease_token_sha256
                    AND a2.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
                    AND a2.admission_source='controlled'
                JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
                JOIN crawler.runs r ON r.run_id=o.run_id
                WHERE o.dispatch_id=%s
                FOR UPDATE OF r,a""", (dispatch,),
            ), "DISPATCH_OUTBOX_NOT_FOUND")
            if authorization.get("worker_id") != principal.worker_id:
                raise DispatchStoreError("DISPATCH_WORKER_IDENTITY_MISMATCH")
            if (authorization.get("active_attempt_id") != authorization.get("attempt_id") or
                    authorization.get("run_generation") != authorization.get("fencing_generation") or
                    authorization.get("run_state") != "LEASED" or authorization.get("attempt_state") != "LEASED" or
                    authorization.get("accepted_at") is not None or authorization.get("lease_live") is not True):
                raise DispatchStoreError("DISPATCH_ASSIGNMENT_STALE")
            payload_hash = authorization.get("payload_sha256")
            if not isinstance(payload_hash, str) or not SHA256.fullmatch(payload_hash):
                raise DispatchStoreError("DISPATCH_OUTBOX_INVALID")
            if authorization.get("admission_payload_sha256") != payload_hash:
                raise DispatchStoreError("DISPATCH_ADMISSION_MISMATCH")
            existing = tx.query(
                "SELECT worker_id,message_id::text FROM crawler.dispatch_inbox WHERE dispatch_id=%s FOR UPDATE",
                (dispatch,),
            )
            if existing:
                self._check_duplicate(existing[0], principal.worker_id, ack_message)
                self._audit(tx, actor_kind="worker", actor_id=principal.worker_id,
                            action="dispatch.outbox.replayed", outcome="duplicate",
                            worker_id=principal.worker_id, dispatch_id=dispatch)
                return AdmissionResult("duplicate", dispatch)
            inbox = tx.query(
                """INSERT INTO crawler.dispatch_inbox
                (dispatch_id,message_id,run_id,attempt_id,worker_id,fencing_generation,payload_sha256,certificate_sha256)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING dispatch_id""",
                (dispatch, ack_message, authorization["run_id"], authorization["attempt_id"],
                 principal.worker_id, authorization["fencing_generation"], payload_hash, fingerprint),
            )
            if len(inbox) != 1:
                raise DispatchStoreError("DISPATCH_DATABASE_STATE_INVALID")
            updated = tx.query(
                """UPDATE crawler.run_attempts SET accepted_at=clock_timestamp()
                WHERE attempt_id=%s AND run_id=%s AND worker_id=%s AND fencing_generation=%s
                  AND state='LEASED' AND accepted_at IS NULL AND lease_expires_at > clock_timestamp()
                RETURNING attempt_id""",
                (authorization["attempt_id"], authorization["run_id"], principal.worker_id,
                 authorization["fencing_generation"]),
            )
            if len(updated) != 1:
                raise DispatchStoreError("DISPATCH_ASSIGNMENT_STALE")
            self._audit(tx, actor_kind="worker", actor_id=principal.worker_id,
                        action="dispatch.outbox.admitted", outcome="accepted",
                        worker_id=principal.worker_id, run_id=authorization["run_id"],
                        attempt_id=authorization["attempt_id"], dispatch_id=dispatch,
                        fencing_generation=authorization["fencing_generation"], payload_sha256=payload_hash)
        return AdmissionResult("accepted", dispatch)

    @staticmethod
    def _check_duplicate(row: dict[str, Any], worker_id: str, message_id: str) -> None:
        if row.get("worker_id") != worker_id:
            raise DispatchStoreError("DISPATCH_WORKER_IDENTITY_MISMATCH")
        if row.get("message_id") != message_id:
            raise DispatchStoreError("DISPATCH_IDEMPOTENCY_CONFLICT")

    def claim_outbox(self, *, batch_size: int = 32, lease_seconds: int = 30,
                     claim_id: str | None = None) -> tuple[RelayMessage, ...]:
        if type(batch_size) is not int or not 1 <= batch_size <= 256:
            raise DispatchStoreError("OUTBOX_BATCH_INVALID")
        if type(lease_seconds) is not int or not 5 <= lease_seconds <= 600:
            raise DispatchStoreError("OUTBOX_LEASE_INVALID")
        claim = _uuid(claim_id, "OUTBOX_CLAIM_ID_INVALID") if claim_id is not None else str(uuid4())
        result = []
        with self._transaction() as tx:
            rows = tx.query(
                """WITH candidates AS MATERIALIZED (
                    SELECT o.dispatch_id FROM crawler.outbox_messages o
                    JOIN crawler.dispatch_admissions ad ON ad.dispatch_id=o.dispatch_id
                        AND ad.run_id=o.run_id AND ad.attempt_id=o.attempt_id
                        AND ad.worker_id=o.worker_id AND ad.fencing_generation=o.fencing_generation
                        AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
                        AND ad.admission_source='controlled'
                    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
                    JOIN crawler.runs r ON r.run_id=o.run_id
                    LEFT JOIN crawler.outbox_relay_claims c ON c.dispatch_id=o.dispatch_id
                    WHERE o.published_at IS NULL AND (c.dispatch_id IS NULL OR c.lease_expires_at <= clock_timestamp())
                      AND r.active_attempt_id=a.attempt_id AND r.fencing_generation=a.fencing_generation
                      AND r.state IN ('LEASED','RUNNING') AND r.cancel_requested_at IS NULL
                      AND a.state IN ('LEASED','RUNNING') AND a.lease_expires_at>clock_timestamp()
                      AND NOT EXISTS (SELECT 1 FROM crawler.dispatch_resolutions d WHERE d.dispatch_id=o.dispatch_id)
                    ORDER BY o.created_at,o.dispatch_id
                    LIMIT %s FOR UPDATE OF o SKIP LOCKED
                ), renewed AS (
                    INSERT INTO crawler.outbox_relay_claims(dispatch_id,claim_id,claimed_at,lease_expires_at)
                    SELECT dispatch_id,%s::uuid,clock_timestamp(),
                           clock_timestamp()+make_interval(secs => %s) FROM candidates
                    ON CONFLICT (dispatch_id) DO UPDATE SET claim_id=EXCLUDED.claim_id,
                        claimed_at=EXCLUDED.claimed_at,lease_expires_at=EXCLUDED.lease_expires_at
                    WHERE crawler.outbox_relay_claims.lease_expires_at <= clock_timestamp()
                    RETURNING dispatch_id
                ), attempted AS (
                    UPDATE crawler.outbox_messages o SET publication_attempts=o.publication_attempts+1
                    FROM renewed r WHERE r.dispatch_id=o.dispatch_id
                    RETURNING o.dispatch_id::text,o.message_id::text,o.run_id::text,o.attempt_id::text,
                        o.worker_id,o.fencing_generation,o.publication_attempts,o.task_payload,
                        encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex') AS payload_sha256,
                        (SELECT ad.admission_id::text FROM crawler.dispatch_admissions ad
                         WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
                           AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
                           AND ad.fencing_generation=o.fencing_generation
                           AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
                           AND ad.admission_source='controlled') AS admission_id
                )
                SELECT * FROM attempted ORDER BY dispatch_id""",
                (batch_size, claim, lease_seconds),
            )
            for row in rows:
                payload = row.get("task_payload")
                try:
                    dispatch = _uuid(row.get("dispatch_id"), "DISPATCH_OUTBOX_INVALID")
                    admission = _uuid(row.get("admission_id"), "DISPATCH_ADMISSION_INVALID")
                    message = _uuid(row.get("message_id"), "DISPATCH_OUTBOX_INVALID")
                    run = _uuid(row.get("run_id"), "DISPATCH_OUTBOX_INVALID")
                    attempt = _uuid(row.get("attempt_id"), "DISPATCH_OUTBOX_INVALID")
                    worker = _worker_id(row.get("worker_id"))
                except DispatchStoreError:
                    raise DispatchStoreError("DISPATCH_OUTBOX_INVALID") from None
                generation, attempts, digest = (row.get("fencing_generation"), row.get("publication_attempts"),
                                                row.get("payload_sha256"))
                if (type(generation) is not int or generation < 1 or type(attempts) is not int or attempts < 1 or
                        not isinstance(digest, str) or not SHA256.fullmatch(digest) or not isinstance(payload, Mapping)):
                    raise DispatchStoreError("DISPATCH_OUTBOX_INVALID")
                result.append(RelayMessage(
                    claim_id=claim, admission_id=admission, dispatch_id=dispatch,
                    message_id=message, run_id=run, attempt_id=attempt,
                    worker_id=worker, fencing_generation=generation, payload_sha256=digest,
                    publication_attempts=attempts, payload=payload,
                ))
        return tuple(result)

    def mark_outbox_published(self, *, dispatch_id: str, claim_id: str) -> bool:
        dispatch = _uuid(dispatch_id, "DISPATCH_ID_INVALID")
        claim = _uuid(claim_id, "OUTBOX_CLAIM_ID_INVALID")
        with self._transaction() as tx:
            updated = tx.query(
                """UPDATE crawler.outbox_messages o SET published_at=clock_timestamp()
                WHERE o.dispatch_id=%s AND o.published_at IS NULL AND EXISTS (
                    SELECT 1 FROM crawler.outbox_relay_claims c
                    WHERE c.dispatch_id=o.dispatch_id AND c.claim_id=%s)
                  AND EXISTS (
                    SELECT 1 FROM crawler.dispatch_admissions ad
                    WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
                      AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
                      AND ad.fencing_generation=o.fencing_generation
                      AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
                      AND ad.admission_source='controlled')
                RETURNING o.dispatch_id""", (dispatch, claim),
            )
            if updated:
                tx.query("DELETE FROM crawler.outbox_relay_claims WHERE dispatch_id=%s AND claim_id=%s RETURNING dispatch_id",
                         (dispatch, claim))
                return True
            published = tx.query(
                """SELECT o.published_at IS NOT NULL AND EXISTS(
                    SELECT 1 FROM crawler.dispatch_admissions ad
                    WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
                      AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
                      AND ad.fencing_generation=o.fencing_generation
                      AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
                      AND ad.admission_source='controlled') AS yes
                FROM crawler.outbox_messages o WHERE o.dispatch_id=%s""", (dispatch,))
            return bool(published and published[0].get("yes") is True)

    def release_outbox_claim(self, *, dispatch_id: str, claim_id: str) -> bool:
        dispatch = _uuid(dispatch_id, "DISPATCH_ID_INVALID")
        claim = _uuid(claim_id, "OUTBOX_CLAIM_ID_INVALID")
        with self._transaction() as tx:
            rows = tx.query(
                """DELETE FROM crawler.outbox_relay_claims c USING crawler.outbox_messages o
                WHERE c.dispatch_id=o.dispatch_id AND c.dispatch_id=%s AND c.claim_id=%s
                  AND o.published_at IS NULL
                  AND EXISTS (SELECT 1 FROM crawler.dispatch_admissions ad
                              WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
                                AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
                                AND ad.fencing_generation=o.fencing_generation
                                AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
                                AND ad.admission_source='controlled')
                RETURNING c.dispatch_id""", (dispatch, claim),
            )
            return bool(rows)

