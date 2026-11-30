"""S2 local identity, audit allowlist and Outbox duplicate/fencing guards."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_contracts import ContractError
from crawler_contracts.identity_dispatch import (
    DispatchInbox, PersistedDispatchAuthorization, TLSClientEvidence,
    WorkerPrincipal, audit_event, authenticate_worker,
)

NOW = datetime(2026, 10, 24, 10, 0, tzinfo=timezone.utc)
FP1 = "a" * 64
FP2 = "b" * 64


class IdentityDispatchTests(unittest.TestCase):
    def reject(self, code, callback):
        with self.assertRaises(ContractError) as raised:
            callback()
        self.assertEqual(raised.exception.code, code)

    def evidence(self, **changes):
        value = dict(chain_verified=True,
                     uri_sans=("spiffe://workers.example.invalid/workers/worker-01",),
                     certificate_sha256=FP1,
                     not_before=NOW - timedelta(days=1),
                     not_after=NOW + timedelta(days=1))
        value.update(changes)
        return TLSClientEvidence(**value)

    def principal(self):
        return authenticate_worker(self.evidence(), trust_domain="workers.example.invalid",
                                   trusted_fingerprints={"worker-01": (FP1,)}, now=NOW)

    def authorization(self, *, run_id="00000000-0000-4000-8000-000000000001",
                      attempt_id="00000000-0000-4000-8000-000000000002",
                      dispatch_id="00000000-0000-4000-8000-000000000003",
                      worker_id="worker-01", generation=1, digest="c" * 64):
        return PersistedDispatchAuthorization(run_id, attempt_id, dispatch_id, worker_id, generation, digest)

    def test_tls_identity_binds_single_san_to_registered_fingerprint(self):
        result = self.principal()
        self.assertEqual((result.worker_id, result.trust_domain, result.certificate_sha256),
                         ("worker-01", "workers.example.invalid", FP1))
        rotated = authenticate_worker(self.evidence(certificate_sha256=FP2),
            trust_domain="workers.example.invalid", trusted_fingerprints={"worker-01": (FP1, FP2)}, now=NOW)
        self.assertEqual(rotated.certificate_sha256, FP2)

    def test_tls_identity_rejects_unverified_expired_ambiguous_and_unregistered_peers(self):
        for evidence, trust, code in (
            (self.evidence(chain_verified=False), {"worker-01": (FP1,)}, "IDENTITY_CERTIFICATE_INVALID"),
            (self.evidence(not_after=NOW), {"worker-01": (FP1,)}, "IDENTITY_CERTIFICATE_INVALID"),
            (self.evidence(uri_sans=("spiffe://workers.example.invalid/workers/worker-01",
                                     "spiffe://workers.example.invalid/workers/worker-01")), {"worker-01": (FP1,)}, "IDENTITY_SAN_INVALID"),
            (self.evidence(uri_sans=("spiffe://evil.invalid/workers/worker-01",)), {"worker-01": (FP1,)}, "IDENTITY_SAN_INVALID"),
            (self.evidence(), {}, "IDENTITY_WORKER_UNREGISTERED"),
            (self.evidence(certificate_sha256=FP2), {"worker-01": (FP1,)}, "IDENTITY_CERTIFICATE_UNREGISTERED"),
        ):
            self.reject(code, lambda evidence=evidence, trust=trust:
                authenticate_worker(evidence, trust_domain="workers.example.invalid", trusted_fingerprints=trust, now=NOW))

    def test_trust_domain_and_naive_time_are_rejected(self):
        self.reject("IDENTITY_TRUST_DOMAIN_INVALID", lambda:
            authenticate_worker(self.evidence(), trust_domain="https://workers.example.invalid",
                                trusted_fingerprints={"worker-01": (FP1,)}, now=NOW))
        self.reject("IDENTITY_TIME_INVALID", lambda:
            authenticate_worker(self.evidence(), trust_domain="workers.example.invalid",
                                trusted_fingerprints={"worker-01": (FP1,)}, now=datetime(2026, 10, 24)))

    def test_dispatch_first_delivery_duplicate_and_payload_conflict(self):
        inbox, principal, auth = DispatchInbox(), self.principal(), self.authorization()
        self.assertEqual(inbox.admit(auth, principal).outcome, "accepted")
        self.assertEqual(inbox.admit(auth, principal).outcome, "duplicate")
        changed = self.authorization(digest="d" * 64)
        self.reject("DISPATCH_IDEMPOTENCY_CONFLICT", lambda: inbox.admit(changed, principal))
        self.assertEqual(len(inbox._seen), 1)

    def test_dispatch_requires_mtls_worker_match_and_monotonic_generation(self):
        inbox, auth = DispatchInbox(), self.authorization()
        other = WorkerPrincipal("worker-02", "workers.example.invalid", FP2)
        self.reject("DISPATCH_WORKER_IDENTITY_MISMATCH", lambda: inbox.admit(auth, other))
        inbox.admit(auth, self.principal())
        stale = self.authorization(dispatch_id="00000000-0000-4000-8000-000000000004",
                                   attempt_id="00000000-0000-4000-8000-000000000005", generation=1)
        self.reject("DISPATCH_GENERATION_STALE", lambda: inbox.admit(stale, self.principal()))
        newer = self.authorization(dispatch_id="00000000-0000-4000-8000-000000000006",
                                   attempt_id="00000000-0000-4000-8000-000000000007", generation=2)
        self.assertEqual(inbox.admit(newer, self.principal()).outcome, "accepted")

    def test_outbox_authorization_rejects_bad_uuid_generation_and_digest(self):
        self.reject("DISPATCH_ID_INVALID", lambda: self.authorization(run_id="bad"))
        self.reject("DISPATCH_AUTHORIZATION_INVALID", lambda: self.authorization(generation=True))
        self.reject("DISPATCH_AUTHORIZATION_INVALID", lambda: self.authorization(digest="SHA256"))

    def test_dispatch_inbox_capacity_fails_closed(self):
        inbox = DispatchInbox(max_entries=1)
        inbox.admit(self.authorization(), self.principal())
        second = self.authorization(dispatch_id="00000000-0000-4000-8000-000000000004",
                                    attempt_id="00000000-0000-4000-8000-000000000005",
                                    run_id="00000000-0000-4000-8000-000000000008")
        self.reject("DISPATCH_INBOX_FULL", lambda: inbox.admit(second, self.principal()))

    def test_audit_event_is_allowlisted_and_contains_no_credentials(self):
        value = audit_event(event_id="00000000-0000-4000-8000-000000000009", occurred_at=NOW,
            actor_kind="worker", actor_id="worker-01", action="dispatch.outbox.admitted",
            outcome="accepted", worker_id="worker-01",
            run_id="00000000-0000-4000-8000-000000000001",
            attempt_id="00000000-0000-4000-8000-000000000002",
            dispatch_id="00000000-0000-4000-8000-000000000003",
            fencing_generation=1, payload_sha256="e" * 64)
        self.assertEqual(value["occurred_at"], "2026-10-24T10:00:00Z")
        self.assertNotIn("lease_token", value)
        self.assertNotIn("certificate", value)
        registered = audit_event(event_id="00000000-0000-4000-8000-000000000011", occurred_at=NOW,
            actor_kind="operator", actor_id="operator-01", action="worker.registry.created",
            outcome="accepted", worker_id="worker-01", certificate_sha256=FP1)
        self.assertEqual(registered["certificate_sha256"], FP1)
        self.reject("AUDIT_EVENT_INVALID", lambda: audit_event(
            event_id="00000000-0000-4000-8000-000000000010", occurred_at=NOW,
            actor_kind="worker", actor_id="worker-01", action="secret.dump",
            outcome="accepted"))

    def test_terminal_resolution_audit_action_is_allowlisted(self):
        event = audit_event(event_id="00000000-0000-4000-8000-000000000041", occurred_at=NOW,
            actor_kind="worker", actor_id="worker-01", action="dispatch.terminal.committed",
            outcome="accepted", worker_id="worker-01", run_id="00000000-0000-4000-8000-000000000004",
            attempt_id="00000000-0000-4000-8000-000000000005", dispatch_id="00000000-0000-4000-8000-000000000002",
            fencing_generation=1, payload_sha256=FP1, certificate_sha256=FP1)
        self.assertEqual(event["action"], "dispatch.terminal.committed")

    def test_hello_and_snapshot_audit_actions_are_explicitly_allowlisted(self):
        hello = audit_event(event_id="00000000-0000-4000-8000-000000000031", occurred_at=NOW,
            actor_kind="worker", actor_id="worker-01", action="worker.hello.accepted",
            outcome="accepted", worker_id="worker-01", certificate_sha256=FP1)
        refreshed = audit_event(event_id="00000000-0000-4000-8000-000000000032", occurred_at=NOW,
            actor_kind="system", actor_id="gateway", action="worker.identity.snapshot_refreshed",
            outcome="accepted")
        self.assertEqual(hello["certificate_sha256"], FP1)
        self.assertNotIn("worker_id", refreshed)


if __name__ == "__main__":
    unittest.main()
