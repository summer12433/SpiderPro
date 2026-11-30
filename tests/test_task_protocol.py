"""Task contract tests only; no DB, Redis, network service or real credentials."""

from __future__ import annotations

import copy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys
import unittest

CODE = Path(__file__).resolve().parents[1]
ROOT = CODE.parent
sys.path.insert(0, str(CODE / "src"))
from crawler.agent.v2 import task_protocol_pb2 as pb
from crawler_contracts import ContractError, ProfileCatalog
from crawler_contracts.protocol import (
    MAX_BATCH_BYTES, MAX_SEQUENCE, PROTOCOL_VERSION, DispatchCommit, Lease, StreamCursor,
    StreamIndex, TaskProtocol, check_message_replay, check_replay, check_terminal_replay,
    committed_prefix, durable_ack, message_digest, renew_lease, validate_ack, validate_envelope,
    validate_stream_index, validate_successor, validate_terminal, validate_terminal_committed,
    xack_permitted,
)
from crawler_contracts.schema import SCHEMA_DIR, load_json, loads_json


def uid(number):
    return f"00000000-0000-4000-8000-{number:012d}"


class TaskProtocolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.protocol = TaskProtocol()
        cls.golden = load_json(CODE / "tests/fixtures/protocol-golden.json")

    def setUp(self):
        self.now = datetime(2026, 10, 23, 12, tzinfo=timezone.utc)
        self.lease = Lease(uid(1), uid(2), uid(3), "fixture-worker", "fixture-only-not-a-credential",
                           1, self.now + timedelta(seconds=60))
        self.envelope = pb.TaskEnvelope.FromString(bytes.fromhex(self.golden["wire_hex"]["envelope"]))
        self.legacy = load_json(SCHEMA_DIR / "fixtures/task.valid.json")
        self.legacy["lease_token"] = self.lease.lease_token  # align two synthetic fixtures, never real credentials
        self.task = self.protocol.upgrade_v1_task(self.legacy, lease=self.lease)
        self.digest = self.golden["boundary_sha256"]

    def reject(self, code, call, path=None):
        with self.assertRaises(ContractError) as raised:
            call()
        self.assertEqual(raised.exception.code, code)
        if path is not None:
            self.assertEqual(raised.exception.path, path)

    def index(self, records, stream=pb.STDOUT, lease=None, event_ids=None):
        lease = lease or self.lease
        return StreamIndex(lease.run_id, lease.attempt_id, stream, records, event_ids)

    def record(self, seq=0, data=b"hello\n", event_id=None):
        record = pb.StreamRecord(seq=seq, data=data, sha256=hashlib.sha256(data).hexdigest())
        if event_id is not None:
            record.event_id = event_id
        return record

    def batch(self, records=None, stream=pb.STDOUT):
        return pb.DataBatch(stream=stream, records=records if records is not None else [self.record()])

    def event_record(self, seq=0, event_id=None):
        event = load_json(SCHEMA_DIR / "fixtures/event.seq-zero.valid.json")
        event.update(run_id=self.lease.run_id, attempt_id=self.lease.attempt_id, seq=seq)
        if event_id is not None:
            event["event_id"] = event_id
        return self.record(seq, json.dumps(event).encode(), event["event_id"])

    def ack(self, through=0, stream=pb.STDOUT, digest=None):
        return pb.DurableAck(stream=stream, ack_through=through, boundary_sha256=digest or self.digest)

    def accept_ack(self, ack=None, sent=None, previous=None, envelope=None):
        return validate_ack(envelope or self.envelope, ack if ack is not None else self.ack(), self.lease,
                            now=self.now, sent=sent if sent is not None else self.index({0: self.digest}), previous=previous)

    def test_valid_envelope_and_secret_free_lease_repr(self):
        validate_envelope(self.envelope, self.lease, now=self.now)
        self.assertNotIn(self.lease.lease_token, repr(self.lease))

    def test_fencing_pg_bigint_positive_integer_boundaries(self):
        for generation in (0, -1, True, 1.0, MAX_SEQUENCE + 1):
            with self.subTest(generation=generation):
                self.reject("FENCING_INVALID", lambda: replace(self.lease, fencing_generation=generation))
        replace(self.lease, fencing_generation=MAX_SEQUENCE)

    def test_envelope_required_presence_and_unknown_version(self):
        self.envelope.protocol_version = "crawler.agent.v1"
        self.reject("PROTOCOL_VERSION_UNSUPPORTED", lambda: validate_envelope(self.envelope, self.lease, now=self.now))
        self.envelope.protocol_version = PROTOCOL_VERSION
        self.envelope.ClearField("fencing_generation")
        self.reject("FIELD_REQUIRED", lambda: validate_envelope(self.envelope, self.lease, now=self.now), "/fencing_generation")
        self.envelope.fencing_generation = 1
        self.envelope.ClearField("created_at")
        self.reject("FIELD_REQUIRED", lambda: validate_envelope(self.envelope, self.lease, now=self.now), "/created_at")

    def test_envelope_ids_timestamp_and_uint_overflow_rejected(self):
        for name, value, code in (("message_id", "bad", "ID_INVALID"), ("dispatch_id", "", "ID_INVALID"),
                                  ("fencing_generation", MAX_SEQUENCE + 1, "FENCING_INVALID")):
            envelope = copy.deepcopy(self.envelope)
            setattr(envelope, name, value)
            self.reject(code, lambda: validate_envelope(envelope, self.lease, now=self.now))
        self.envelope.created_at.nanos = 1000000000
        self.reject("FIELD_REQUIRED", lambda: validate_envelope(self.envelope, self.lease, now=self.now))

    def test_every_assignment_component_is_fenced(self):
        for name, value in (("run_id", uid(101)), ("attempt_id", uid(102)), ("dispatch_id", uid(103)),
                            ("worker_id", "other-worker"), ("lease_token", "different-fixture-token"),
                            ("fencing_generation", 2)):
            envelope = copy.deepcopy(self.envelope)
            setattr(envelope, name, value)
            self.reject("LEASE_MISMATCH", lambda: validate_envelope(envelope, self.lease, now=self.now), "/" + name)

    def test_expiry_is_exclusive_and_renewal_keeps_identity(self):
        self.reject("LEASE_EXPIRED", lambda: validate_envelope(self.envelope, self.lease, now=self.lease.expires_at))
        renewed = renew_lease(self.lease, self.lease.expires_at + timedelta(seconds=60), now=self.now)
        validate_envelope(self.envelope, renewed, now=self.lease.expires_at)
        self.assertEqual(renewed.fencing_generation, self.lease.fencing_generation)
        self.reject("LEASE_EXPIRED", lambda: renew_lease(self.lease, self.now, now=self.now))
        self.reject("LEASE_EXPIRED", lambda: renew_lease(self.lease, self.lease.expires_at + timedelta(seconds=60), now=self.lease.expires_at))

    def test_replacement_grant_requires_new_identity_and_exact_generation_successor(self):
        new = replace(self.lease, attempt_id=uid(12), dispatch_id=uid(13), lease_token="replacement-fixture-token",
                      fencing_generation=2)
        validate_successor(self.lease, new)
        for changes in ({"fencing_generation": 1}, {"fencing_generation": 3}, {"attempt_id": self.lease.attempt_id},
                        {"dispatch_id": self.lease.dispatch_id}, {"lease_token": self.lease.lease_token}):
            self.reject("FENCING_INVALID", lambda: validate_successor(self.lease, replace(new, **changes)))

    def test_explicit_v1_upgrade_preserves_execution_and_payload_alias(self):
        self.assertEqual(self.task["schema"], "crawler.task.v2")
        self.assertEqual(self.task["dispatch_id"], self.legacy["message_id"])
        self.assertEqual(self.task["entrypoint"], self.legacy["entrypoint"])
        self.assertEqual(self.legacy["schema"], "crawler.task.v1")
        self.reject("TASK_INVALID", lambda: self.protocol.validate_task(self.legacy, self.lease))
        self.reject("OFFER_MISMATCH", lambda: self.protocol.upgrade_v1_task(self.legacy, lease=replace(self.lease, dispatch_id=uid(99))))

    def test_offer_envelope_message_id_is_not_payload_dispatch_alias(self):
        self.assertNotEqual(self.envelope.message_id, self.task["message_id"])
        offer = pb.TaskOffer(task_json=json.dumps(self.task).encode())
        self.assertEqual(self.protocol.validate_offer(self.envelope, offer, self.lease, now=self.now), self.task)
        changed = dict(self.task, message_id=uid(99))
        self.reject("OFFER_MISMATCH", lambda: self.protocol.validate_task(changed, self.lease), "/message_id")

    def test_task_schema_positive_and_negative_fields_and_headful_rules(self):
        for key, value in (("fencing_generation", True), ("schema", "crawler.task.v9"),
                           ("dispatch_id", "bad"), ("browser_profile", ["chrome"]), ("unexpected", 1)):
            task = dict(self.task, **{key: value})
            self.reject("TASK_INVALID", lambda: self.protocol.validate_task(task, self.lease))
        for key in ("dispatch_id", "fencing_generation", "worker_id"):
            task = dict(self.task)
            del task[key]
            self.reject("TASK_INVALID", lambda: self.protocol.validate_task(task, self.lease))
        task = copy.deepcopy(self.task)
        task["browser"].update(mode="headful", session="service")
        self.reject("TASK_INVALID", lambda: self.protocol.validate_task(task, self.lease))
        self.reject("FENCING_INVALID", lambda: self.protocol.validate_task(dict(self.task, fencing_generation=1.0), self.lease))

    def test_task_assignment_and_worker_selector_mismatch(self):
        for key, value in (("worker_id", "other"), ("fencing_generation", 2), ("attempt_id", uid(22)),
                           ("lease_token", "other-fixture-lease-token")):
            self.reject("OFFER_MISMATCH", lambda: self.protocol.validate_task(dict(self.task, **{key: value}), self.lease))
        task = copy.deepcopy(self.task)
        task["worker_selector"]["worker_id"] = "other"
        self.reject("OFFER_MISMATCH", lambda: self.protocol.validate_task(task, self.lease))

    def test_v2_composes_existing_profile_bindings_without_loosening_them(self):
        runtimes = load_json(CODE / "tests/fixtures/runtimes.json")
        browsers = load_json(CODE / "tests/fixtures/browsers.json")
        protocol = TaskProtocol(profiles=ProfileCatalog(runtimes, browsers))
        task = copy.deepcopy(self.task)
        task.update(runtime_profile=runtimes[0]["profile_id"], browser_profile=browsers[0]["browser_id"])
        task["browser"].update(required=True, mode="headful", session="interactive")
        protocol.validate_task(task, self.lease)
        task["browser_profile"] = "missing"
        self.reject("TASK_INVALID", lambda: protocol.validate_task(task, self.lease), "/browser_profile")

    def test_offer_bad_json_duplicate_keys_nonfinite_and_size_rejected(self):
        for raw in (b'{"schema":"x","schema":"y"}', b'{"n":1e999}', b'[]', b'\xff',
                    json.dumps(self.task).encode("utf-16"), b'{' * (MAX_BATCH_BYTES + 1)):
            self.reject("TASK_INVALID", lambda: self.protocol.validate_offer(self.envelope, pb.TaskOffer(task_json=raw), self.lease, now=self.now))

    def test_task_accepted_started_and_missing_body_are_distinct(self):
        message = pb.WorkerTaskMessage(envelope=self.envelope, task_accepted=pb.TaskAccepted(worker_id=self.lease.worker_id))
        self.protocol.validate_worker_message(message, self.lease, now=self.now)
        self.assertFalse(xack_permitted(self.lease.dispatch_id, self.lease, message.task_accepted))
        message.task_accepted.worker_id = "other"
        self.reject("LEASE_MISMATCH", lambda: self.protocol.validate_worker_message(message, self.lease, now=self.now))
        message.task_started.SetInParent()
        self.protocol.validate_worker_message(message, self.lease, now=self.now)
        message.ClearField("task_started")
        self.reject("FIELD_REQUIRED", lambda: self.protocol.validate_worker_message(message, self.lease, now=self.now), "/body")

    def test_log_seq_zero_presence_and_separate_streams(self):
        for stream in (pb.STDOUT, pb.STDERR):
            self.protocol.validate_batch(self.batch([self.record(0), self.record(1)], stream), self.lease)
        record = self.record()
        record.ClearField("seq")
        self.reject("FIELD_REQUIRED", lambda: self.protocol.validate_batch(self.batch([record]), self.lease), "/records/0/seq")

    def test_batch_out_of_order_duplicate_gap_and_unsigned_overflow_rejected(self):
        for seqs in ((0, 0), (1, 0), (0, 2), (MAX_SEQUENCE + 1,)):
            records = [self.record(n) for n in seqs]
            self.reject("SEQUENCE_INVALID", lambda: self.protocol.validate_batch(self.batch(records), self.lease))

    def test_batch_against_committed_history_is_idempotent_or_conflicting(self):
        first = self.record(0)
        committed = self.index({0: first.sha256})
        self.protocol.validate_batch(self.batch(), self.lease, committed=committed)
        self.protocol.validate_batch(self.batch([first]), self.lease, committed=committed)
        changed = self.record(0)
        changed.data = b"changed"
        changed.sha256 = hashlib.sha256(changed.data).hexdigest()
        self.reject("DIGEST_MISMATCH", lambda: self.protocol.validate_batch(
            self.batch([changed]), self.lease, committed=committed), "/records/0/sha256")
        gap = self.index({1: self.digest})
        self.protocol.validate_batch(self.batch([self.record(0)]), self.lease, committed=gap)
        foreign = self.index({0: self.digest}, lease=replace(self.lease, attempt_id=uid(55)))
        self.reject("ACK_CONFLICT", lambda: self.protocol.validate_batch(
            self.batch(), self.lease, committed=foreign))

    def test_batch_invalid_stream_digest_event_id_and_limits_rejected(self):
        for stream in (pb.STREAM_UNSPECIFIED, 99):
            self.reject("STREAM_INVALID", lambda: self.protocol.validate_batch(self.batch(stream=stream), self.lease))
        record = self.record()
        record.sha256 = "0" * 64
        self.reject("DIGEST_MISMATCH", lambda: self.protocol.validate_batch(self.batch([record]), self.lease))
        self.reject("RECORD_INVALID", lambda: self.protocol.validate_batch(self.batch([]), self.lease))
        self.reject("RECORD_INVALID", lambda: self.protocol.validate_batch(self.batch([self.record(i) for i in range(257)]), self.lease))
        self.reject("RECORD_INVALID", lambda: self.protocol.validate_batch(self.batch([self.record(data=b'x' * (MAX_BATCH_BYTES + 1))]), self.lease))
        self.reject("RECORD_INVALID", lambda: self.protocol.validate_batch(self.batch([self.record(event_id=uid(9))]), self.lease))

    def test_event_v1_body_is_reused_with_record_identity_bound(self):
        record = self.event_record()
        self.protocol.validate_batch(self.batch([record], pb.EVENT), self.lease)
        for field, value in (("seq", 1), ("event_id", uid(101)), ("run_id", uid(102)), ("attempt_id", uid(103))):
            event = loads_json(record.data)
            event[field] = value
            changed = self.record(0, json.dumps(event).encode(), record.event_id)
            self.reject("EVENT_CONFLICT", lambda: self.protocol.validate_batch(self.batch([changed], pb.EVENT), self.lease))

    def test_event_missing_id_duplicate_id_and_bad_json_rejected(self):
        record = self.event_record()
        missing = copy.deepcopy(record)
        missing.ClearField("event_id")
        self.reject("FIELD_REQUIRED", lambda: self.protocol.validate_batch(self.batch([missing], pb.EVENT), self.lease))
        second = copy.deepcopy(record)
        second.seq = 1
        self.reject("EVENT_CONFLICT", lambda: self.protocol.validate_batch(self.batch([record, second], pb.EVENT), self.lease))
        bad = self.record(0, b'{"seq":NaN}', uid(5))
        self.reject("RECORD_INVALID", lambda: self.protocol.validate_batch(self.batch([bad], pb.EVENT), self.lease))
        bad = self.record(0, record.data.decode().encode("utf-16"), record.event_id)
        self.reject("RECORD_INVALID", lambda: self.protocol.validate_batch(self.batch([bad], pb.EVENT), self.lease))

    def test_event_id_is_owned_by_one_stream_sequence_across_batches(self):
        first = self.event_record()
        committed = self.index({0: first.sha256}, pb.EVENT, event_ids={0: first.event_id})
        self.protocol.validate_batch(self.batch([first], pb.EVENT), self.lease)
        self.protocol.validate_batch(self.batch([first], pb.EVENT), self.lease, committed=committed)
        moved = self.event_record(seq=1, event_id=first.event_id)
        self.reject("EVENT_CONFLICT", lambda: self.protocol.validate_batch(
            self.batch([moved], pb.EVENT), self.lease, committed=committed), "/records/0/event_id")
        same_bytes_new_id = self.event_record(event_id=uid(77))
        self.reject("EVENT_CONFLICT", lambda: self.protocol.validate_batch(
            self.batch([same_bytes_new_id], pb.EVENT), self.lease, committed=committed), "/records/0/event_id")
        replaced_event = loads_json(first.data)
        replaced_event["event_id"] = uid(77)
        replaced = self.record(0, json.dumps(replaced_event).encode(), uid(77))
        self.reject("EVENT_CONFLICT", lambda: self.protocol.validate_batch(
            self.batch([replaced], pb.EVENT), self.lease, committed=committed), "/records/0/event_id")
        rewritten_event = loads_json(first.data)
        rewritten_event["type"] = "item_failed"
        rewritten = self.record(0, json.dumps(rewritten_event).encode(), first.event_id)
        self.reject("DIGEST_MISMATCH", lambda: self.protocol.validate_batch(
            self.batch([rewritten], pb.EVENT), self.lease, committed=committed), "/records/0/sha256")
        moved_history = self.index({1: first.sha256}, pb.EVENT, event_ids={1: first.event_id})
        self.reject("ACK_CONFLICT", lambda: validate_stream_index(self.lease, moved_history, committed))
        self.reject("EVENT_CONFLICT", lambda: self.index(
            {0: first.sha256, 1: first.sha256}, pb.EVENT,
            event_ids={0: first.event_id, 1: first.event_id}))
        ack_only = self.index({0: first.sha256}, pb.EVENT)
        self.assertIsNone(ack_only.event_ids)
        self.reject("EVENT_CONFLICT", lambda: self.protocol.validate_batch(
            self.batch([first], pb.EVENT), self.lease, committed=ack_only))
        self.reject("EVENT_CONFLICT", lambda: validate_stream_index(self.lease, ack_only, committed))
        self.reject("EVENT_CONFLICT", lambda: self.index({0: first.sha256}, pb.EVENT, event_ids={0: first.event_id, 1: uid(78)}))
        self.reject("EVENT_CONFLICT", lambda: self.index({0: first.sha256}, pb.STDOUT, event_ids={0: first.event_id}))

    def test_committed_prefix_empty_zero_and_holes(self):
        self.assertIsNone(committed_prefix(self.lease, self.index({})))
        self.assertIsNone(committed_prefix(self.lease, self.index({1: self.digest})))
        zero = committed_prefix(self.lease, self.index({2: self.digest, 0: self.digest}))
        self.assertEqual(zero.through, 0)
        full = committed_prefix(self.lease, self.index({2: self.digest, 1: self.digest}), zero)
        self.assertEqual(full.through, 2)
        self.assertTrue(durable_ack(zero).HasField("ack_through"))

    def test_committed_prefix_rejects_history_rewrite_and_event_relocation(self):
        event_zero = self.event_record()
        earlier = self.index({0: event_zero.sha256}, pb.EVENT, event_ids={0: event_zero.event_id})
        self.reject("ACK_CONFLICT", lambda: committed_prefix(
            self.lease, self.index({}, pb.EVENT, event_ids={}), previous_index=earlier))
        self.reject("DIGEST_MISMATCH", lambda: committed_prefix(
            self.lease, self.index({0: "0" * 64}, pb.EVENT, event_ids={0: event_zero.event_id}),
            previous_index=earlier))
        event_one = self.event_record(seq=1, event_id=uid(88))
        self.reject("EVENT_CONFLICT", lambda: committed_prefix(
            self.lease, self.index({0: event_zero.sha256, 1: event_one.sha256}, pb.EVENT,
                                   event_ids={0: event_zero.event_id, 1: event_zero.event_id}),
            previous_index=earlier))
        moved = self.index({1: event_zero.sha256}, pb.EVENT, event_ids={1: event_zero.event_id})
        self.reject("ACK_CONFLICT", lambda: committed_prefix(
            self.lease, moved, previous_index=earlier))
        advanced = self.index({0: event_zero.sha256, 1: event_one.sha256}, pb.EVENT,
                              event_ids={0: event_zero.event_id, 1: event_one.event_id})
        cursor = committed_prefix(self.lease, advanced, previous_index=earlier)
        self.assertEqual(cursor.through, 1)

    def test_indexes_snapshot_and_reject_invalid_keys_or_digest(self):
        source = {0: self.digest}
        index = self.index(source)
        source[0] = "0" * 64
        self.assertEqual(index.records[0], self.digest)
        with self.assertRaises(TypeError):
            index.records[0] = "0" * 64
        for key in (-1, True, 1.0, MAX_SEQUENCE + 1):
            self.reject("SEQUENCE_INVALID", lambda: self.index({key: self.digest}))
        self.reject("DIGEST_MISMATCH", lambda: self.index({0: "bad"}))

    def test_commit_prefix_rejects_scope_and_boundary_conflicts(self):
        old = committed_prefix(self.lease, self.index({0: self.digest}))
        self.reject("ACK_CONFLICT", lambda: committed_prefix(self.lease, self.index({0: "0" * 64}), old))
        foreign = self.index({0: self.digest}, lease=replace(self.lease, attempt_id=uid(55)))
        self.reject("ACK_CONFLICT", lambda: committed_prefix(self.lease, foreign))

    def test_ack_absent_not_zero_and_unknown_stream_rejected(self):
        absent = pb.DurableAck.FromString(bytes.fromhex(self.golden["wire_hex"]["ack_absent"]))
        self.reject("FIELD_REQUIRED", lambda: self.accept_ack(absent), "/ack_through")
        self.assertEqual(self.accept_ack().through, 0)
        self.reject("STREAM_INVALID", lambda: self.accept_ack(self.ack(stream=99)))

    def test_ack_cannot_skip_holes_or_ack_unsent_future_sequence(self):
        for ack, sent in ((self.ack(1), self.index({1: self.digest})),
                          (self.ack(2), self.index({0: self.digest, 2: self.digest})),
                          (self.ack(MAX_SEQUENCE), self.index({0: self.digest}))):
            self.reject("ACK_GAP", lambda: self.accept_ack(ack, sent))

    def test_ack_progress_can_use_trimmed_sent_history_but_cannot_skip_new_gap(self):
        previous = self.accept_ack()
        self.reject("ACK_GAP", lambda: self.accept_ack(
            self.ack(2), self.index({2: self.digest}), previous))
        advanced = self.accept_ack(self.ack(2), self.index({1: self.digest, 2: self.digest}), previous)
        self.assertEqual(advanced.through, 2)

    def test_ack_stream_attempt_and_digest_scopes_are_not_interchangeable(self):
        self.reject("ACK_CONFLICT", lambda: self.accept_ack(self.ack(stream=pb.STDERR)))
        foreign = self.index({0: self.digest}, lease=replace(self.lease, attempt_id=uid(55)))
        self.reject("ACK_CONFLICT", lambda: self.accept_ack(sent=foreign))
        self.reject("ACK_CONFLICT", lambda: self.accept_ack(self.ack(digest="0" * 64)))

    def test_ack_progress_replay_after_trim_and_regression(self):
        previous = self.accept_ack()
        self.assertIs(self.accept_ack(sent=self.index({}), previous=previous), previous)
        advanced = self.accept_ack(self.ack(1), self.index({1: self.digest}), previous)
        self.assertEqual(advanced.through, 1)
        self.reject("ACK_REGRESSION", lambda: self.accept_ack(previous=advanced))
        self.reject("ACK_CONFLICT", lambda: self.accept_ack(self.ack(digest="0" * 64), previous=previous))

    def test_ack_rejects_boundary_digest_rewrite_and_accepts_trimmed_history(self):
        previous = self.accept_ack()
        rewritten = self.index({0: "0" * 64})
        self.reject("ACK_CONFLICT", lambda: self.accept_ack(sent=rewritten, previous=previous))
        self.assertIs(self.accept_ack(sent=self.index({}), previous=previous), previous)
        self.reject("ACK_CONFLICT", lambda: self.accept_ack(
            self.ack(digest="0" * 64), sent=self.index({}), previous=previous))

    def test_ack_old_fencing_rejected_but_expiry_does_not_erase_durable_data(self):
        envelope = copy.deepcopy(self.envelope)
        envelope.fencing_generation = 2
        self.reject("LEASE_MISMATCH", lambda: self.accept_ack(envelope=envelope))
        self.now = self.lease.expires_at
        self.assertEqual(self.accept_ack().through, 0)

    def test_archived_data_does_not_allow_late_run_state_writes(self):
        late = self.lease.expires_at + timedelta(seconds=30)
        message = pb.WorkerTaskMessage(envelope=self.envelope, data_batch=self.batch())
        self.protocol.validate_worker_message(message, self.lease, now=late)
        message.terminal_report.CopyFrom(pb.TerminalReport(status=pb.SUCCEEDED, exit_code=0))
        self.reject("LEASE_EXPIRED", lambda: self.protocol.validate_worker_message(message, self.lease, now=late))
        other = replace(self.lease, attempt_id=uid(99), fencing_generation=2)
        self.reject("LEASE_MISMATCH", lambda: self.protocol.validate_worker_message(message, other, now=self.now))

    def test_worker_message_entrypoint_forwards_committed_history(self):
        record = self.record(0)
        message = pb.WorkerTaskMessage(envelope=self.envelope, data_batch=self.batch([record]))
        committed = self.index({0: record.sha256})
        self.protocol.validate_worker_message(message, self.lease, now=self.now, committed=committed)
        changed = self.record(0, b"changed")
        message.data_batch.records[0].CopyFrom(changed)
        self.reject("DIGEST_MISMATCH", lambda: self.protocol.validate_worker_message(
            message, self.lease, now=self.now, committed=committed), "/records/0/sha256")

    def test_identical_message_replay_is_idempotent_but_changed_content_conflicts(self):
        message = pb.WorkerTaskMessage(envelope=self.envelope, data_batch=self.batch())
        digest = message_digest(message)
        self.assertFalse(check_replay(message, None))
        self.assertTrue(check_replay(message, digest))
        message.data_batch.records[0].data = b"changed"
        self.reject("MESSAGE_CONFLICT", lambda: check_replay(message, digest))

    def test_message_replay_is_bound_to_message_id_not_only_content(self):
        message = pb.WorkerTaskMessage(envelope=self.envelope, data_batch=self.batch())
        digest = message_digest(message)
        message_id = self.envelope.message_id
        self.assertFalse(check_message_replay(message, None, None))
        self.assertTrue(check_message_replay(message, message_id, digest))
        self.reject("MESSAGE_CONFLICT", lambda: check_message_replay(message, uid(99), digest))
        self.reject("MESSAGE_CONFLICT", lambda: check_message_replay(message, None, digest))
        self.reject("MESSAGE_CONFLICT", lambda: check_message_replay(message, message_id, None))
        self.reject("MESSAGE_CONFLICT", lambda: check_message_replay(message, message_id, "0" * 64))
        self.reject("ID_INVALID", lambda: check_message_replay(message, "bad", digest))
        envelope_only = copy.deepcopy(self.envelope)
        self.assertTrue(check_message_replay(envelope_only, message_id, message_digest(envelope_only)))

    def test_terminal_success_presence_and_failure_status_rules(self):
        for report in (pb.TerminalReport(status=pb.SUCCEEDED, exit_code=0),
                       pb.TerminalReport(status=pb.FAILED, failure=pb.RUNTIME_UNAVAILABLE),
                       pb.TerminalReport(status=pb.FAILED, failure=pb.EXECUTION_FAILURE, exit_code=1),
                       pb.TerminalReport(status=pb.FAILED, failure=pb.EXECUTION_FAILURE, exit_code=0xC000013A),
                       pb.TerminalReport(status=pb.FAILED, failure=pb.EXECUTION_FAILURE, exit_code=-9),
                       pb.TerminalReport(status=pb.CANCELLED, failure=pb.TASK_CANCELLED),
                       pb.TerminalReport(status=pb.TIMED_OUT, failure=pb.DEADLINE_EXCEEDED)):
            validate_terminal(report)
        for report in (pb.TerminalReport(status=pb.SUCCEEDED), pb.TerminalReport(status=pb.SUCCEEDED, exit_code=1),
                       pb.TerminalReport(status=pb.FAILED, failure=pb.EXECUTION_FAILURE, exit_code=0),
                       pb.TerminalReport(status=pb.CANCELLED), pb.TerminalReport(status=pb.LOST),
                       pb.TerminalReport(status=pb.FAILED, failure=pb.EXECUTION_FAILURE, exit_code=1 << 32),
                       pb.TerminalReport(status=pb.FAILED, failure=pb.EXECUTION_FAILURE, exit_code=-(1 << 31) - 1),
                       pb.TerminalReport(status=99)):
            self.reject("TERMINAL_INVALID", lambda: validate_terminal(report))

    def test_committed_terminal_cannot_be_arbitrarily_changed(self):
        success = pb.TerminalReport(status=pb.SUCCEEDED, exit_code=0)
        failed = pb.TerminalReport(status=pb.FAILED, failure=pb.EXECUTION_FAILURE, exit_code=1)
        self.assertFalse(check_terminal_replay(success, None))
        self.assertTrue(check_terminal_replay(success, success))
        self.reject("TERMINAL_CONFLICT", lambda: check_terminal_replay(failed, success))

    def test_terminal_commit_confirmation_binds_report_but_is_not_data_ack(self):
        success = pb.TerminalReport(status=pb.SUCCEEDED, exit_code=0)
        confirmation = pb.TerminalCommitted(report_message_id=uid(44), status=pb.SUCCEEDED)
        validate_terminal_committed(self.envelope, confirmation, self.lease, now=self.now, report_message_id=uid(44), report=success)
        self.assertNotIn("ack_through", confirmation.DESCRIPTOR.fields_by_name)
        confirmation.report_message_id = uid(45)
        self.reject("TERMINAL_CONFLICT", lambda: validate_terminal_committed(self.envelope, confirmation, self.lease,
                    now=self.now, report_message_id=uid(44), report=success))

    def test_xack_requires_durable_resolution_not_any_rpc_or_data_ack(self):
        for non_receipt in (None, pb.TaskAccepted(worker_id=self.lease.worker_id), self.ack(),
                            pb.TerminalReport(status=pb.SUCCEEDED, exit_code=0), True):
            self.assertFalse(xack_permitted(self.lease.dispatch_id, self.lease, non_receipt))
        for status in (pb.SUCCEEDED, pb.FAILED, pb.CANCELLED, pb.TIMED_OUT, pb.LOST):
            receipt = DispatchCommit(self.lease, uid(66), "terminal", status)
            self.assertTrue(xack_permitted(self.lease.dispatch_id, self.lease, receipt))
            self.assertFalse(xack_permitted(uid(99), self.lease, receipt))
            self.assertFalse(xack_permitted(self.lease.dispatch_id, replace(self.lease, fencing_generation=2), receipt))
            renewed = renew_lease(self.lease, self.lease.expires_at + timedelta(seconds=60), now=self.now)
            self.assertTrue(xack_permitted(self.lease.dispatch_id, renewed, receipt))

    def test_superseded_receipt_requires_committed_newer_fencing(self):
        receipt = DispatchCommit(self.lease, uid(66), "superseded", replacement_generation=2)
        self.assertTrue(xack_permitted(self.lease.dispatch_id, self.lease, receipt))
        self.reject("FENCING_INVALID", lambda: DispatchCommit(self.lease, uid(66), "superseded", replacement_generation=1))
        self.reject("COMMIT_RECEIPT_REQUIRED", lambda: DispatchCommit(self.lease, uid(66), "accepted"))

    def test_python_wire_goldens_and_presence_match_go_test_inputs(self):
        classes = {"envelope": pb.TaskEnvelope, "ack_zero": pb.DurableAck, "ack_absent": pb.DurableAck,
                   "success_zero": pb.TerminalReport, "success_absent": pb.TerminalReport,
                   "windows_failure": pb.TerminalReport, "record_zero": pb.StreamRecord}
        for name, message_type in classes.items():
            wire = bytes.fromhex(self.golden["wire_hex"][name])
            message = message_type.FromString(wire)
            self.assertEqual(message.SerializeToString(deterministic=True), wire)
        self.assertNotEqual(self.golden["wire_hex"]["ack_zero"], self.golden["wire_hex"]["ack_absent"])
        self.assertTrue(pb.TerminalReport.FromString(bytes.fromhex(self.golden["wire_hex"]["success_zero"])).HasField("exit_code"))

    def test_error_enum_and_go_package_are_explicit(self):
        self.assertEqual(pb.DESCRIPTOR.package, "crawler.agent.v2")
        self.assertEqual(pb.DESCRIPTOR.GetOptions().go_package, "crawler-platform/contracts/gen/agent/v2;agentv2")
        for field, number in (("message_id", 2), ("dispatch_id", 8), ("fencing_generation", 9)):
            self.assertEqual(pb.TaskEnvelope.DESCRIPTOR.fields_by_name[field].number, number)
        self.assertIn("ACK_GAP", pb.ErrorCode.keys())


if __name__ == "__main__":
    unittest.main(verbosity=2)
