"""Append-only, time-bounded deployment grants and Worker-reported receipts.

The receipt proves only that the authenticated Worker reported the expected
archive and manifest digests. It is not proof that code was executed.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from uuid import uuid4

from .projects import PROJECT_ID, SHA256
from .service import IDENTIFIER, WORKER, ManagementError, canonical_uuid, digest


VERSION_ID = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]{0,63})@([0-9a-f]{64})$")


@dataclass(frozen=True)
class WorkerPrincipal:
    """Worker identity established by a trusted TLS/mTLS authenticator."""

    worker_id: str
    certificate_sha256: str

    def __post_init__(self):
        if not isinstance(self.worker_id, str) or not WORKER.fullmatch(self.worker_id):
            raise ManagementError("MANAGEMENT_WORKER_ID_INVALID")
        if not isinstance(self.certificate_sha256, str) or not SHA256.fullmatch(self.certificate_sha256):
            raise ManagementError("MANAGEMENT_WORKER_CERTIFICATE_INVALID")


class DeploymentLedger:
    def __init__(self, management_service):
        if not hasattr(management_service, "transaction"):
            raise ManagementError("MANAGEMENT_DEPLOYMENT_SERVICE_REQUIRED", 503)
        self.service = management_service

    @staticmethod
    def _resource(worker_id, project_id, archive_sha256):
        if not isinstance(worker_id, str) or not WORKER.fullmatch(worker_id):
            raise ManagementError("MANAGEMENT_WORKER_ID_INVALID")
        if not isinstance(project_id, str) or not PROJECT_ID.fullmatch(project_id):
            raise ManagementError("MANAGEMENT_PROJECT_REQUEST_INVALID")
        if not isinstance(archive_sha256, str) or not SHA256.fullmatch(archive_sha256):
            raise ManagementError("MANAGEMENT_PROJECT_DIGEST_INVALID")

    @staticmethod
    def _live_worker(cur, worker_id):
        cur.execute("""SELECT 1 FROM crawler.workers w
            WHERE w.worker_id=%s AND w.status='ACTIVE'
              AND EXISTS(SELECT 1 FROM crawler.worker_certificates c
                WHERE c.worker_id=w.worker_id AND c.revoked_at IS NULL
                  AND c.not_before<=clock_timestamp() AND c.not_after>clock_timestamp())""",
            (worker_id,))
        return cur.fetchone() is not None

    @staticmethod
    def _certificate_current(cur, worker_id, certificate_sha256):
        if not isinstance(certificate_sha256, str) or not SHA256.fullmatch(certificate_sha256):
            raise ManagementError("MANAGEMENT_WORKER_CERTIFICATE_INVALID")
        cur.execute("""SELECT 1 FROM crawler.workers w
            JOIN crawler.worker_certificates c USING(worker_id)
            WHERE w.worker_id=%s AND w.status='ACTIVE'
              AND c.certificate_sha256=%s AND c.revoked_at IS NULL
              AND c.not_before<=clock_timestamp() AND c.not_after>clock_timestamp()""",
            (worker_id, certificate_sha256))
        return cur.fetchone() is not None

    @staticmethod
    def _lock(cur, grant_id):
        cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,210021))", (str(grant_id),))

    def issue(self, actor_id, worker_id, project_id, archive_sha256, idempotency_key, ttl_seconds=3600):
        self._resource(worker_id, project_id, archive_sha256)
        if not isinstance(actor_id, str) or not IDENTIFIER.fullmatch(actor_id):
            raise ManagementError("MANAGEMENT_ACTOR_INVALID")
        if (not isinstance(idempotency_key, str) or not 1 <= len(idempotency_key) <= 128
                or any(ord(c) < 0x21 or ord(c) > 0x7e for c in idempotency_key)):
            raise ManagementError("MANAGEMENT_IDEMPOTENCY_KEY_INVALID")
        if type(ttl_seconds) is not int or not 60 <= ttl_seconds <= 86400:
            raise ManagementError("MANAGEMENT_DEPLOYMENT_TTL_INVALID")
        key_hash = digest(idempotency_key.encode("ascii"))
        request_hash = digest(json.dumps({"worker": worker_id, "project": project_id,
            "archive": archive_sha256, "ttl": ttl_seconds}, sort_keys=True,
            separators=(",", ":")).encode())
        with self.service.transaction() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,210020))",
                        (actor_id + ":" + key_hash,))
            cur.execute("""SELECT grant_id,worker_id,project_id,archive_sha256,created_at,expires_at,request_sha256
                FROM crawler.project_deployment_grants WHERE actor_id=%s AND idempotency_key_sha256=%s""",
                (actor_id, key_hash))
            previous = cur.fetchone()
            if previous:
                if previous["request_sha256"] != request_hash:
                    raise ManagementError("MANAGEMENT_DEPLOYMENT_IDEMPOTENCY_CONFLICT", 409)
                result = {k: v for k, v in previous.items() if k != "request_sha256"}
                result["replayed"] = True
            else:
                if not self._live_worker(cur, worker_id):
                    raise ManagementError("MANAGEMENT_WORKER_UNAVAILABLE", 409)
                cur.execute("""SELECT manifest_sha256 FROM crawler.project_versions
                    WHERE project_id=%s AND archive_sha256=%s""", (project_id, archive_sha256))
                if cur.fetchone() is None:
                    raise ManagementError("MANAGEMENT_PROJECT_VERSION_NOT_FOUND", 404)
                grant_id = uuid4()
                cur.execute("""WITH t AS (SELECT clock_timestamp() AS now)
                    INSERT INTO crawler.project_deployment_grants(grant_id,worker_id,project_id,
                        archive_sha256,actor_id,idempotency_key_sha256,request_sha256,created_at,expires_at)
                    SELECT %s,%s,%s,%s,%s,%s,%s,t.now,t.now+make_interval(secs=>%s)
                    FROM t RETURNING grant_id,worker_id,project_id,archive_sha256,created_at,expires_at""",
                    (grant_id, worker_id, project_id, archive_sha256, actor_id, key_hash,
                     request_hash, ttl_seconds))
                result = dict(cur.fetchone(), replayed=False)
        return result

    def revoke(self, actor_id, grant_id):
        if not isinstance(actor_id, str) or not IDENTIFIER.fullmatch(actor_id):
            raise ManagementError("MANAGEMENT_ACTOR_INVALID")
        grant_id = canonical_uuid(str(grant_id))
        with self.service.transaction() as cur:
            self._lock(cur, grant_id)
            cur.execute("SELECT grant_id FROM crawler.project_deployment_grants WHERE grant_id=%s", (grant_id,))
            if cur.fetchone() is None:
                raise ManagementError("MANAGEMENT_DEPLOYMENT_NOT_FOUND", 404)
            cur.execute("""SELECT revoked_at FROM crawler.project_deployment_revocations WHERE grant_id=%s""",
                        (grant_id,))
            old = cur.fetchone()
            if old:
                result = {"grant_id": grant_id, "revoked_at": old["revoked_at"], "replayed": True}
            else:
                cur.execute("""INSERT INTO crawler.project_deployment_revocations(grant_id,actor_id)
                    VALUES(%s,%s) RETURNING grant_id,revoked_at""", (grant_id, actor_id))
                result = dict(cur.fetchone(), replayed=False)
        return result

    def authorize(self, worker_id, project_id, archive_sha256, *, certificate_sha256):
        self._resource(worker_id, project_id, archive_sha256)
        if not isinstance(certificate_sha256, str) or not SHA256.fullmatch(certificate_sha256):
            raise ManagementError("MANAGEMENT_WORKER_CERTIFICATE_INVALID")
        with self.service.transaction() as cur:
            if not self._certificate_current(cur, worker_id, certificate_sha256):
                return False
            cur.execute("""SELECT EXISTS(
                SELECT 1 FROM crawler.project_deployment_grants g
                JOIN crawler.project_versions v USING(project_id,archive_sha256)
                LEFT JOIN crawler.project_deployment_revocations x USING(grant_id)
                WHERE g.worker_id=%s AND g.project_id=%s AND g.archive_sha256=%s
                  AND g.created_at<=clock_timestamp() AND g.expires_at>clock_timestamp()
                  AND x.grant_id IS NULL) AS allowed""",
                (worker_id, project_id, archive_sha256))
            return bool(cur.fetchone()["allowed"])

    def record_receipt(self, worker_id, grant_id, archive_sha256, manifest_sha256, *, certificate_sha256):
        if not isinstance(worker_id, str) or not WORKER.fullmatch(worker_id):
            raise ManagementError("MANAGEMENT_WORKER_ID_INVALID")
        grant_id = canonical_uuid(str(grant_id))
        if not isinstance(archive_sha256, str) or not SHA256.fullmatch(archive_sha256):
            raise ManagementError("MANAGEMENT_PROJECT_DIGEST_INVALID")
        if not isinstance(manifest_sha256, str) or not SHA256.fullmatch(manifest_sha256):
            raise ManagementError("MANAGEMENT_PROJECT_MANIFEST_INVALID")
        if not isinstance(certificate_sha256, str) or not SHA256.fullmatch(certificate_sha256):
            raise ManagementError("MANAGEMENT_WORKER_CERTIFICATE_INVALID")
        with self.service.transaction() as cur:
            self._lock(cur, grant_id)
            if not self._certificate_current(cur, worker_id, certificate_sha256):
                raise ManagementError("MANAGEMENT_WORKER_UNAVAILABLE", 409)
            cur.execute("""SELECT g.project_id,g.worker_id,g.archive_sha256,g.expires_at,
                    v.manifest_sha256,x.grant_id AS revoked
                FROM crawler.project_deployment_grants g
                JOIN crawler.project_versions v USING(project_id,archive_sha256)
                LEFT JOIN crawler.project_deployment_revocations x USING(grant_id)
                WHERE g.grant_id=%s""", (grant_id,))
            grant = cur.fetchone()
            if grant is None:
                raise ManagementError("MANAGEMENT_DEPLOYMENT_NOT_FOUND", 404)
            if grant["worker_id"] != worker_id or grant["archive_sha256"] != archive_sha256:
                raise ManagementError("MANAGEMENT_DEPLOYMENT_BINDING_INVALID", 403)
            if grant["revoked"] is not None or grant["expires_at"] is None:
                raise ManagementError("MANAGEMENT_DEPLOYMENT_NOT_ACTIVE", 409)
            cur.execute("SELECT %s::timestamptz > clock_timestamp() AS active", (grant["expires_at"],))
            if not cur.fetchone()["active"]:
                raise ManagementError("MANAGEMENT_DEPLOYMENT_NOT_ACTIVE", 409)
            if grant["manifest_sha256"] != manifest_sha256:
                raise ManagementError("MANAGEMENT_PROJECT_MANIFEST_MISMATCH", 409)
            cur.execute("""SELECT worker_id,archive_sha256,certificate_sha256,manifest_sha256,reported_at
                FROM crawler.project_deployment_receipts WHERE grant_id=%s""", (grant_id,))
            old = cur.fetchone()
            if old:
                if (old["worker_id"], old["archive_sha256"], old["certificate_sha256"], old["manifest_sha256"]) != (
                        worker_id, archive_sha256, certificate_sha256, manifest_sha256):
                    raise ManagementError("MANAGEMENT_DEPLOYMENT_RECEIPT_CONFLICT", 409)
                result = dict(old, grant_id=grant_id, project_id=grant["project_id"], replayed=True,
                              status="WORKER_REPORTED_ARCHIVE")
            else:
                cur.execute("""INSERT INTO crawler.project_deployment_receipts
                    (grant_id,worker_id,archive_sha256,certificate_sha256,manifest_sha256)
                    VALUES(%s,%s,%s,%s,%s) RETURNING reported_at""",
                    (grant_id, worker_id, archive_sha256, certificate_sha256, manifest_sha256))
                row = cur.fetchone()
                result = dict(grant_id=grant_id, worker_id=worker_id, project_id=grant["project_id"],
                    archive_sha256=archive_sha256, certificate_sha256=certificate_sha256,
                    manifest_sha256=manifest_sha256,
                    reported_at=row["reported_at"], replayed=False, status="WORKER_REPORTED_ARCHIVE")
        return result

    def has_receipt(self, cur, worker_id, project_version_id):
        if not isinstance(worker_id, str) or not WORKER.fullmatch(worker_id):
            return False
        match = VERSION_ID.fullmatch(project_version_id) if isinstance(project_version_id, str) else None
        if not match:
            return False
        project_id, archive_sha256 = match.groups()
        # Revocation and admission serialize on each grant lock. Discover ids,
        # lock each candidate, then repeat the effective-state test under lock.
        cur.execute("""SELECT g.grant_id FROM crawler.project_deployment_grants g
            JOIN crawler.project_deployment_receipts r
              ON r.grant_id=g.grant_id AND r.worker_id=g.worker_id AND r.archive_sha256=g.archive_sha256
            JOIN crawler.project_versions v ON v.project_id=g.project_id AND v.archive_sha256=g.archive_sha256
            JOIN crawler.worker_certificates c ON c.worker_id=r.worker_id AND c.certificate_sha256=r.certificate_sha256
            JOIN crawler.workers w ON w.worker_id=g.worker_id AND w.status='ACTIVE'
            LEFT JOIN crawler.project_deployment_revocations x ON x.grant_id=g.grant_id
            WHERE g.worker_id=%s AND g.project_id=%s AND g.archive_sha256=%s
              AND g.created_at<=clock_timestamp() AND g.expires_at>clock_timestamp() AND x.grant_id IS NULL
              AND r.manifest_sha256=v.manifest_sha256 AND c.revoked_at IS NULL
              AND c.not_before<=clock_timestamp() AND c.not_after>clock_timestamp()
            ORDER BY g.expires_at DESC,g.grant_id LIMIT 64""", (worker_id, project_id, archive_sha256))
        grant_ids = [row["grant_id"] for row in cur.fetchall()]
        for grant_id in grant_ids:
            self._lock(cur, grant_id)
            cur.execute("""SELECT EXISTS(
                SELECT 1 FROM crawler.project_deployment_grants g
                JOIN crawler.project_versions v USING(project_id,archive_sha256)
                JOIN crawler.project_deployment_receipts r
                  ON r.grant_id=g.grant_id AND r.worker_id=g.worker_id
                 AND r.archive_sha256=g.archive_sha256
                JOIN crawler.worker_certificates c
                  ON c.certificate_sha256=r.certificate_sha256 AND c.worker_id=r.worker_id
                JOIN crawler.workers w ON w.worker_id=r.worker_id AND w.status='ACTIVE'
                LEFT JOIN crawler.project_deployment_revocations x ON x.grant_id=g.grant_id
                WHERE g.grant_id=%s AND g.worker_id=%s AND g.project_id=%s
                  AND g.archive_sha256=%s AND g.created_at<=clock_timestamp()
                  AND g.expires_at>clock_timestamp() AND x.grant_id IS NULL
                  AND r.manifest_sha256=v.manifest_sha256
                  AND c.revoked_at IS NULL AND c.not_before<=clock_timestamp()
                  AND c.not_after>clock_timestamp()) AS installed""",
                (grant_id, worker_id, project_id, archive_sha256))
            if cur.fetchone()["installed"]:
                return True
        return False

    def pending(self, worker_id, *, certificate_sha256, limit=16):
        """Return grants this exact, currently valid Worker may install.

        Discovery is deliberately read-only and certificate-bound.  A grant
        with a receipt is omitted because receipt is the durable admission
        barrier; revoked/expired grants and grants for another certificate
        never enter the response.  Only deployment inputs needed by the
        Worker are returned--no actor, path, URL, or filesystem metadata.
        """
        if not isinstance(worker_id, str) or not WORKER.fullmatch(worker_id):
            raise ManagementError("MANAGEMENT_WORKER_ID_INVALID")
        if not isinstance(certificate_sha256, str) or not SHA256.fullmatch(certificate_sha256):
            raise ManagementError("MANAGEMENT_WORKER_CERTIFICATE_INVALID")
        if type(limit) is not int or not 1 <= limit <= 16:
            raise ManagementError("MANAGEMENT_DEPLOYMENT_LIMIT_INVALID")
        with self.service.transaction() as cur:
            if not self._certificate_current(cur, worker_id, certificate_sha256):
                raise ManagementError("MANAGEMENT_WORKER_UNAVAILABLE", 403)
            # The certificate join is intentionally exact and repeats the
            # current validity checks instead of trusting a caller/header.
            cur.execute("""SELECT g.grant_id::text AS grant_id,
                    g.project_id,g.archive_sha256,v.manifest_sha256
                FROM crawler.project_deployment_grants g
                JOIN crawler.project_versions v
                  ON v.project_id=g.project_id AND v.archive_sha256=g.archive_sha256
                JOIN crawler.workers w
                  ON w.worker_id=g.worker_id AND w.status='ACTIVE'
                JOIN crawler.worker_certificates c
                  ON c.worker_id=g.worker_id AND c.certificate_sha256=%s
                LEFT JOIN crawler.project_deployment_revocations x
                  ON x.grant_id=g.grant_id
                LEFT JOIN crawler.project_deployment_receipts r
                  ON r.grant_id=g.grant_id
                WHERE g.worker_id=%s
                  AND c.revoked_at IS NULL
                  AND c.not_before<=clock_timestamp()
                  AND c.not_after>clock_timestamp()
                  AND g.created_at<=clock_timestamp()
                  AND g.expires_at>clock_timestamp()
                  AND x.grant_id IS NULL
                  AND r.grant_id IS NULL
                ORDER BY g.created_at,g.grant_id
                LIMIT %s""", (certificate_sha256, worker_id, limit))
            rows = cur.fetchall()
        return {
            "worker_id": worker_id,
            "certificate_sha256": certificate_sha256,
            "deployments": [
                {"grant_id": row["grant_id"], "project_id": row["project_id"],
                 "archive_sha256": row["archive_sha256"], "manifest_sha256": row["manifest_sha256"]}
                for row in rows
            ],
        }

    def get(self, grant_id):
        grant_id = canonical_uuid(str(grant_id))
        with self.service.transaction() as cur:
            cur.execute("""SELECT g.grant_id,g.worker_id,g.project_id,g.archive_sha256,
                    g.actor_id,g.created_at,g.expires_at,x.revoked_at,
                    r.certificate_sha256 AS receipt_certificate_sha256,
                    r.manifest_sha256 AS receipt_manifest_sha256,r.reported_at,
                    CASE WHEN x.grant_id IS NOT NULL THEN 'REVOKED'
                         WHEN g.expires_at<=clock_timestamp() THEN 'EXPIRED'
                         WHEN r.grant_id IS NOT NULL THEN 'WORKER_REPORTED_ARCHIVE'
                         ELSE 'GRANTED' END AS status
                FROM crawler.project_deployment_grants g
                LEFT JOIN crawler.project_deployment_revocations x USING(grant_id)
                LEFT JOIN crawler.project_deployment_receipts r USING(grant_id)
                WHERE g.grant_id=%s""", (grant_id,))
            row = cur.fetchone()
            if row is None:
                raise ManagementError("MANAGEMENT_DEPLOYMENT_NOT_FOUND", 404)
            return row
