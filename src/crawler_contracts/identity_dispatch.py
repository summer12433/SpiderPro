"""Local identity and Outbox admission guards; no TLS server, PG or Redis client."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hmac
import ipaddress
import re
from pathlib import Path
from typing import Mapping
from uuid import UUID

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry

from .schema import ContractError, SchemaCatalog, _offline_only, load_json
from .topology import HOSTNAME_LABEL

CODE = Path(__file__).resolve().parents[2]
SHA = re.compile(r"^[0-9a-f]{64}$")
WORKER_ID = re.compile(r"^[A-Za-z0-9._-]{1,128}$")


def fail(code: str, path: str = "") -> None:
    raise ContractError(code, path)


def _utc(value: datetime, path: str) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        fail("IDENTITY_TIME_INVALID", path)


def _uuid(value: str, path: str) -> None:
    try:
        if not isinstance(value, str) or str(UUID(value)) != value:
            fail("DISPATCH_ID_INVALID", path)
    except (ValueError, AttributeError):
        fail("DISPATCH_ID_INVALID", path)


def normalize_trust_domain(value: str) -> str:
    if not isinstance(value, str) or value != value.strip() or "://" in value or "/" in value or ":" in value:
        fail("IDENTITY_TRUST_DOMAIN_INVALID", "/trust_domain")
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        labels = value.rstrip(".").split(".")
        if not labels or not all(HOSTNAME_LABEL.fullmatch(part) for part in labels):
            fail("IDENTITY_TRUST_DOMAIN_INVALID", "/trust_domain")
        return value.rstrip(".").lower()


@dataclass(frozen=True)
class TLSClientEvidence:
    """Facts supplied by the configured TLS stack, never parsed from request JSON."""
    chain_verified: bool
    uri_sans: tuple[str, ...]
    certificate_sha256: str
    not_before: datetime
    not_after: datetime


@dataclass(frozen=True)
class WorkerPrincipal:
    worker_id: str
    trust_domain: str
    certificate_sha256: str


def authenticate_worker(evidence: TLSClientEvidence, *, trust_domain: str,
                        trusted_fingerprints: Mapping[str, tuple[str, ...] | list[str] | set[str]],
                        now: datetime) -> WorkerPrincipal:
    """Bind one verified mTLS URI SAN to a registered worker and leaf fingerprint.

    Consumes verification facts from a TLS stack; it does not itself parse X.509,
    validate a CA chain, rotate certificates, or accept bearer tokens.
    """
    _utc(now, "/now")
    domain = normalize_trust_domain(trust_domain)
    _utc(evidence.not_before, "/certificate/not_before")
    _utc(evidence.not_after, "/certificate/not_after")
    if (evidence.chain_verified is not True or evidence.not_before > now or evidence.not_after <= now or
            not isinstance(evidence.certificate_sha256, str) or not SHA.fullmatch(evidence.certificate_sha256)):
        fail("IDENTITY_CERTIFICATE_INVALID")
    if not isinstance(evidence.uri_sans, tuple) or len(evidence.uri_sans) != 1:
        fail("IDENTITY_SAN_INVALID")
    prefix = f"spiffe://{domain}/workers/"
    san = evidence.uri_sans[0]
    if not isinstance(san, str) or not san.startswith(prefix):
        fail("IDENTITY_SAN_INVALID")
    worker_id = san[len(prefix):]
    if not WORKER_ID.fullmatch(worker_id) or worker_id in (".", "..") or "%" in worker_id:
        fail("IDENTITY_SAN_INVALID")
    registered = trusted_fingerprints.get(worker_id)
    if not isinstance(registered, (tuple, list, set)) or not registered:
        fail("IDENTITY_WORKER_UNREGISTERED")
    allowed = [item for item in registered if isinstance(item, str) and SHA.fullmatch(item)]
    if not any(hmac.compare_digest(evidence.certificate_sha256, item) for item in allowed):
        fail("IDENTITY_CERTIFICATE_UNREGISTERED")
    return WorkerPrincipal(worker_id, domain, evidence.certificate_sha256)


@dataclass(frozen=True)
class PersistedDispatchAuthorization:
    """Normalized row returned by a trusted adapter after reading committed PG Outbox."""
    run_id: str
    attempt_id: str
    dispatch_id: str
    worker_id: str
    fencing_generation: int
    payload_sha256: str

    def __post_init__(self):
        for name in ("run_id", "attempt_id", "dispatch_id"):
            _uuid(getattr(self, name), "/" + name)
        if not isinstance(self.worker_id, str) or not WORKER_ID.fullmatch(self.worker_id):
            fail("DISPATCH_AUTHORIZATION_INVALID", "/worker_id")
        if type(self.fencing_generation) is not int or not 1 <= self.fencing_generation <= (1 << 63) - 1:
            fail("DISPATCH_AUTHORIZATION_INVALID", "/fencing_generation")
        if not isinstance(self.payload_sha256, str) or not SHA.fullmatch(self.payload_sha256):
            fail("DISPATCH_AUTHORIZATION_INVALID", "/payload_sha256")


@dataclass(frozen=True)
class AdmissionResult:
    outcome: str
    dispatch_id: str


class DispatchInbox:
    """Bounded idempotency guard for deliveries sourced from committed Outbox rows."""
    def __init__(self, *, max_entries: int = 100_000):
        if type(max_entries) is not int or not 1 <= max_entries <= 1_000_000:
            fail("DISPATCH_INBOX_LIMIT_INVALID")
        self._max_entries = max_entries
        self._seen: dict[str, PersistedDispatchAuthorization] = {}
        self._highest_generation: dict[str, int] = {}

    def admit(self, authorization: PersistedDispatchAuthorization, principal: WorkerPrincipal) -> AdmissionResult:
        if not isinstance(authorization, PersistedDispatchAuthorization) or not isinstance(principal, WorkerPrincipal):
            fail("DISPATCH_AUTHORIZATION_INVALID")
        if authorization.worker_id != principal.worker_id:
            fail("DISPATCH_WORKER_IDENTITY_MISMATCH", "/worker_id")
        previous = self._seen.get(authorization.dispatch_id)
        if previous is not None:
            if previous == authorization:
                return AdmissionResult("duplicate", authorization.dispatch_id)
            fail("DISPATCH_IDEMPOTENCY_CONFLICT", "/dispatch_id")
        high = self._highest_generation.get(authorization.run_id, 0)
        if authorization.fencing_generation <= high:
            fail("DISPATCH_GENERATION_STALE", "/fencing_generation")
        if len(self._seen) >= self._max_entries:
            fail("DISPATCH_INBOX_FULL")
        self._seen[authorization.dispatch_id] = authorization
        self._highest_generation[authorization.run_id] = authorization.fencing_generation
        return AdmissionResult("accepted", authorization.dispatch_id)


def audit_event(*, event_id: str, occurred_at: datetime, actor_kind: str, actor_id: str,
                action: str, outcome: str, reason_code: str | None = None,
                worker_id: str | None = None, run_id: str | None = None,
                attempt_id: str | None = None, dispatch_id: str | None = None,
                fencing_generation: int | None = None, payload_sha256: str | None = None,
                certificate_sha256: str | None = None) -> dict:
    """Create a strict allowlisted, credential-free audit value."""
    _utc(occurred_at, "/occurred_at")
    value = {"schema": "crawler.audit-event.v1", "event_id": event_id,
             "occurred_at": occurred_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
             "actor_kind": actor_kind, "actor_id": actor_id, "action": action, "outcome": outcome}
    for name, item in (("reason_code", reason_code), ("worker_id", worker_id), ("run_id", run_id),
                       ("attempt_id", attempt_id), ("dispatch_id", dispatch_id),
                       ("fencing_generation", fencing_generation), ("payload_sha256", payload_sha256),
                       ("certificate_sha256", certificate_sha256)):
        if item is not None:
            value[name] = item
    schema = load_json(CODE / "schemas/audit-event.schema.json")
    validator = Draft202012Validator(schema, registry=Registry(retrieve=_offline_only), format_checker=FormatChecker())
    SchemaCatalog.validate_with(validator, value, code="AUDIT_EVENT_INVALID")
    return value
