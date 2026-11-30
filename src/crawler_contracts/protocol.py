"""Pure task/ACK contract guards, NOT storage, a spool, or a running Gateway.

Commit receipts/committed indexes must come from a future authenticated storage
adapter AFTER commit. These types cannot prove that someone actually fsynced.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field, replace
from datetime import datetime
import hashlib
import hmac
from pathlib import Path
import re
from types import MappingProxyType
from typing import Any, Mapping
from uuid import UUID

from google.protobuf.message import Message
from crawler.agent.v2 import task_protocol_pb2 as pb

from .schema import ContractError, SchemaCatalog, load_json, loads_json
from .project import ProfileCatalog

PROTOCOL_VERSION = "crawler.agent.v2"
TASK_VERSION = "crawler.task.v2"
MAX_SEQUENCE = (1 << 63) - 1  # PostgreSQL BIGINT; reject unsigned-only values
MAX_BATCH_RECORDS = 256
MAX_BATCH_BYTES = 1024 * 1024
STREAMS = (pb.STDOUT, pb.STDERR, pb.EVENT)
TERMINALS = (pb.SUCCEEDED, pb.FAILED, pb.CANCELLED, pb.TIMED_OUT, pb.LOST)
DIGEST = re.compile(r"^[0-9a-f]{64}$")


def _fail(code: str, path: str = "") -> None:
    pb.ErrorCode.Value(code)  # reject accidental Python/wire error-code divergence
    raise ContractError(code, path)


def _uuid(value: Any, path: str) -> None:
    try:
        if not isinstance(value, str) or str(UUID(value)) != value:
            _fail("ID_INVALID", path)
    except (ValueError, AttributeError):
        _fail("ID_INVALID", path)


def _number(value: Any, path: str, *, minimum: int = 0) -> None:
    if type(value) is not int or not minimum <= value <= MAX_SEQUENCE:
        _fail("FENCING_INVALID" if minimum else "SEQUENCE_INVALID", path)


def _digest(value: str, path: str) -> None:
    if not isinstance(value, str) or not DIGEST.fullmatch(value):
        _fail("DIGEST_MISMATCH", path)


def _stream(value: int) -> None:
    if value not in STREAMS:
        _fail("STREAM_INVALID", "/stream")


@dataclass(frozen=True)
class Lease:
    run_id: str
    attempt_id: str
    dispatch_id: str
    worker_id: str
    lease_token: str = field(repr=False)
    fencing_generation: int
    expires_at: datetime

    def __post_init__(self) -> None:
        for name in ("run_id", "attempt_id", "dispatch_id"):
            _uuid(getattr(self, name), "/" + name)
        if not self.worker_id or not isinstance(self.worker_id, str):
            _fail("FIELD_REQUIRED", "/worker_id")
        if not isinstance(self.lease_token, str) or not 16 <= len(self.lease_token) <= 256:
            _fail("FIELD_REQUIRED", "/lease_token")
        _number(self.fencing_generation, "/fencing_generation", minimum=1)
        if self.expires_at.tzinfo is None or self.expires_at.utcoffset() is None:
            _fail("LEASE_EXPIRED", "/expires_at")


def renew_lease(lease: Lease, expires_at: datetime, *, now: datetime) -> Lease:
    """Identity/generation stays unchanged. PG CAS/authorization is S2."""
    if now.tzinfo is None or now >= lease.expires_at or expires_at.tzinfo is None or expires_at <= lease.expires_at:
        _fail("LEASE_EXPIRED", "/expires_at")
    return replace(lease, expires_at=expires_at)


def validate_successor(previous: Lease, successor: Lease) -> None:
    """A replacement grant uses a new attempt/dispatch/token and generation+1."""
    if (successor.run_id != previous.run_id or successor.attempt_id == previous.attempt_id or
            successor.dispatch_id == previous.dispatch_id or
            hmac.compare_digest(successor.lease_token.encode(), previous.lease_token.encode()) or
            successor.fencing_generation != previous.fencing_generation + 1):
        _fail("FENCING_INVALID", "/fencing_generation")


def validate_envelope(envelope: pb.TaskEnvelope, lease: Lease, *, now: datetime, require_live: bool = True) -> None:
    if envelope.protocol_version != PROTOCOL_VERSION:
        _fail("PROTOCOL_VERSION_UNSUPPORTED", "/protocol_version")
    for name in ("message_id", "run_id", "attempt_id", "dispatch_id"):
        _uuid(getattr(envelope, name), "/" + name)
    if not envelope.HasField("fencing_generation"):
        _fail("FIELD_REQUIRED", "/fencing_generation")
    _number(envelope.fencing_generation, "/fencing_generation", minimum=1)
    if (not envelope.HasField("created_at") or
            not -62135596800 <= envelope.created_at.seconds <= 253402300799 or
            not 0 <= envelope.created_at.nanos <= 999999999):
        _fail("FIELD_REQUIRED", "/created_at")
    for name in ("run_id", "attempt_id", "dispatch_id", "worker_id", "fencing_generation"):
        if getattr(envelope, name) != getattr(lease, name):
            _fail("LEASE_MISMATCH", "/" + name)
    if not hmac.compare_digest(envelope.lease_token.encode(), lease.lease_token.encode()):
        _fail("LEASE_MISMATCH", "/lease_token")
    if now.tzinfo is None or (require_live and now >= lease.expires_at):
        _fail("LEASE_EXPIRED")


class TaskProtocol:
    def __init__(self, schemas: SchemaCatalog | None = None, *, profiles: ProfileCatalog | None = None) -> None:
        self.schemas = schemas if schemas is not None else SchemaCatalog()
        self.profiles = profiles
        schema = load_json(Path(__file__).resolve().parents[2] / "schemas/task.v2.schema.json")
        self.task_validator = self.schemas.validators["task"].evolve(schema=schema)

    def validate_task(self, task: Mapping[str, Any], lease: Lease) -> None:
        self.schemas.validate_with(self.task_validator, task, code="TASK_INVALID")
        _number(task["fencing_generation"], "/fencing_generation", minimum=1)
        # v1 payload.message_id is retained as a DEPRECATED dispatch alias.
        if task["message_id"] != task["dispatch_id"]:
            _fail("OFFER_MISMATCH", "/message_id")
        for name in ("run_id", "attempt_id", "dispatch_id", "worker_id", "fencing_generation", "lease_token"):
            if task[name] != getattr(lease, name):
                _fail("OFFER_MISMATCH", "/" + name)
        selected_worker = task.get("worker_selector", {}).get("worker_id")
        if selected_worker is not None and selected_worker != lease.worker_id:
            _fail("OFFER_MISMATCH", "/worker_selector/worker_id")
        if self.profiles is not None:
            projection = {key: value for key, value in task.items() if key not in
                          ("dispatch_id", "fencing_generation", "worker_id")}
            projection["schema"] = "crawler.task.v1"
            try:
                self.profiles.validate_task(projection)
            except ContractError as error:
                _fail("TASK_INVALID", error.path)

    def upgrade_v1_task(self, task: Mapping[str, Any], *, lease: Lease) -> dict[str, Any]:
        """Offline explicit migration only; lease is trusted PG assignment context.

        Never invent generation/Worker credentials from an incoming legacy task.
        Legacy payload message_id must be the persisted Outbox dispatch identity.
        """
        self.schemas.validate("task", task, code="TASK_INVALID")
        upgraded = copy.deepcopy(dict(task))
        upgraded.update(schema=TASK_VERSION, dispatch_id=task["message_id"],
                        fencing_generation=lease.fencing_generation, worker_id=lease.worker_id)
        self.validate_task(upgraded, lease)
        return upgraded

    def validate_worker_message(self, message: pb.WorkerTaskMessage, lease: Lease, *, now: datetime,
                                committed: StreamIndex | None = None) -> None:
        body = message.WhichOneof("body")
        # Archived data is append-only for its ORIGINAL bound attempt. It must
        # never update run state; authenticate/authorize that attempt in S2/S4.
        validate_envelope(message.envelope, lease, now=now, require_live=body != "data_batch")
        if body == "task_accepted":
            if message.task_accepted.worker_id != lease.worker_id:
                _fail("LEASE_MISMATCH", "/task_accepted/worker_id")
        elif body == "data_batch":
            self.validate_batch(message.data_batch, lease, committed=committed)
        elif body == "terminal_report":
            validate_terminal(message.terminal_report)
        elif body != "task_started":
            _fail("FIELD_REQUIRED", "/body")

    def validate_offer(self, envelope: pb.TaskEnvelope, offer: pb.TaskOffer,
                       lease: Lease, *, now: datetime) -> dict[str, Any]:
        validate_envelope(envelope, lease, now=now)
        if len(offer.task_json) > MAX_BATCH_BYTES:
            _fail("TASK_INVALID", "/task_json")
        try:
            task = loads_json(offer.task_json.decode("utf-8"))
        except (ContractError, UnicodeError):
            _fail("TASK_INVALID", "/task_json")
        self.validate_task(task, lease)
        return task

    def validate_batch(self, batch: pb.DataBatch, lease: Lease, *,
                       committed: StreamIndex | None = None) -> None:
        """Validate one batch, optionally against an AFTER-COMMIT history index.

        ``committed`` is read-only evidence supplied by a trusted storage
        adapter. This method never records a batch or claims persistence; it
        only rejects history rewrites, duplicate record identities, and EVENT
        ID reuse across batches.
        """
        _stream(batch.stream)
        if not 1 <= len(batch.records) <= MAX_BATCH_RECORDS:
            _fail("RECORD_INVALID", "/records")
        if sum(len(r.data) for r in batch.records) > MAX_BATCH_BYTES:
            _fail("RECORD_INVALID", "/records")
        if committed is not None:
            _cursor_scope(committed, lease, batch.stream)
            if batch.stream == pb.EVENT and committed.event_ids is None:
                _fail("EVENT_CONFLICT", "/event_ids")
        previous = None
        seen_events = set()
        committed_events = ({event_id: seq for seq, event_id in committed.event_ids.items()}
                            if committed is not None and committed.event_ids is not None else {})
        for i, record in enumerate(batch.records):
            path = f"/records/{i}"
            if not record.HasField("seq"):
                _fail("FIELD_REQUIRED", path + "/seq")
            _number(record.seq, path + "/seq")
            if previous is not None and record.seq != previous + 1:
                _fail("SEQUENCE_INVALID", path + "/seq")
            previous = record.seq
            _digest(record.sha256, path + "/sha256")
            if hashlib.sha256(record.data).hexdigest() != record.sha256:
                _fail("DIGEST_MISMATCH", path + "/sha256")
            if batch.stream == pb.EVENT:
                if not record.HasField("event_id"):
                    _fail("FIELD_REQUIRED", path + "/event_id")
                _uuid(record.event_id, path + "/event_id")
                if record.event_id in seen_events:
                    _fail("EVENT_CONFLICT", path + "/event_id")
                seen_events.add(record.event_id)
                try:
                    event = loads_json(record.data.decode("utf-8"))
                    self.schemas.validate("event", event)
                except (ContractError, UnicodeError):
                    _fail("RECORD_INVALID", path + "/data")
                for name, expected in (("run_id", lease.run_id), ("attempt_id", lease.attempt_id),
                                       ("event_id", record.event_id), ("seq", record.seq)):
                    if event[name] != expected:
                        _fail("EVENT_CONFLICT", path + "/data/" + name)
            elif record.HasField("event_id"):
                _fail("RECORD_INVALID", path + "/event_id")
            if committed is not None:
                if record.seq in committed.records:
                    if batch.stream == pb.EVENT and committed.event_ids.get(record.seq) != record.event_id:
                        _fail("EVENT_CONFLICT", path + "/event_id")
                    if committed.records[record.seq] != record.sha256:
                        _fail("DIGEST_MISMATCH", path + "/sha256")
                elif batch.stream == pb.EVENT and record.event_id in committed_events:
                    _fail("EVENT_CONFLICT", path + "/event_id")


@dataclass(frozen=True)
class StreamIndex:
    run_id: str
    attempt_id: str
    stream: int
    records: Mapping[int, str]
    event_ids: Mapping[int, str] | None = None

    def __post_init__(self) -> None:
        _uuid(self.run_id, "/run_id")
        _uuid(self.attempt_id, "/attempt_id")
        _stream(self.stream)
        copied = dict(self.records)
        for seq, digest in copied.items():
            _number(seq, "/seq")
            _digest(digest, "/sha256")
        events = None
        if self.event_ids is not None:
            try:
                events = dict(self.event_ids)
            except (TypeError, ValueError):
                _fail("EVENT_CONFLICT", "/event_ids")
            seen_events = set()
            for seq, event_id in events.items():
                _number(seq, "/event_ids/seq")
                _uuid(event_id, "/event_ids/" + str(seq))
                if event_id in seen_events:
                    _fail("EVENT_CONFLICT", "/event_ids/" + str(seq))
                seen_events.add(event_id)
            if self.stream != pb.EVENT:
                if events:
                    _fail("EVENT_CONFLICT", "/event_ids")
            elif set(events) != set(copied):
                _fail("EVENT_CONFLICT", "/event_ids")
        object.__setattr__(self, "records", MappingProxyType(copied))
        if events is not None:
            object.__setattr__(self, "event_ids", MappingProxyType(events))


@dataclass(frozen=True)
class StreamCursor:
    run_id: str
    attempt_id: str
    stream: int
    through: int
    boundary_sha256: str

    def __post_init__(self) -> None:
        _uuid(self.run_id, "/run_id")
        _uuid(self.attempt_id, "/attempt_id")
        _stream(self.stream)
        _number(self.through, "/ack_through")
        _digest(self.boundary_sha256, "/boundary_sha256")


def _cursor_scope(cursor: StreamCursor | StreamIndex, lease: Lease, stream: int) -> None:
    if (cursor.run_id, cursor.attempt_id, cursor.stream) != (lease.run_id, lease.attempt_id, stream):
        _fail("ACK_CONFLICT")


def validate_stream_index(lease: Lease, current: StreamIndex, previous: StreamIndex) -> None:
    """Compare two AFTER-COMMIT stream indexes without persisting anything.

    ``current`` may add records, including records that fill a hole. It may not
    drop an already committed record or change its digest/event identity.
    """
    _cursor_scope(current, lease, current.stream)
    _cursor_scope(previous, lease, current.stream)
    for seq, digest in previous.records.items():
        if seq not in current.records:
            _fail("ACK_CONFLICT", "/records")
        if current.records[seq] != digest:
            _fail("DIGEST_MISMATCH", "/records/" + str(seq))
    if current.stream == pb.EVENT:
        if previous.event_ids is None or current.event_ids is None:
            _fail("EVENT_CONFLICT", "/event_ids")
        previous_by_event = {event_id: seq for seq, event_id in previous.event_ids.items()}
        for seq, event_id in previous.event_ids.items():
            if current.event_ids.get(seq) != event_id:
                _fail("EVENT_CONFLICT", "/event_ids")
        for seq, event_id in current.event_ids.items():
            if event_id in previous_by_event and previous_by_event[event_id] != seq:
                _fail("EVENT_CONFLICT", "/event_ids")


def committed_prefix(lease: Lease, committed: StreamIndex,
                     previous: StreamCursor | None = None, *,
                     previous_index: StreamIndex | None = None) -> StreamCursor | None:
    """Compute contiguous prefix from an AFTER-COMMIT storage index; no I/O.

    Holes are retained, not acknowledged. No rows => None, not implicit seq=0.
    Storage must reject same (run,attempt,stream,seq) or event_id/digest conflicts.
    ``previous_index`` is an optional earlier complete snapshot used only to
    detect dropped records, changed historical digests, or moved event IDs.
    """
    stream = committed.stream
    _cursor_scope(committed, lease, stream)
    if previous is not None:
        _cursor_scope(previous, lease, stream)
    if previous_index is not None:
        validate_stream_index(lease, committed, previous_index)
    through = previous.through if previous is not None else -1
    boundary = previous.boundary_sha256 if previous is not None else None
    if previous is not None and previous.through in committed.records:
        # A snapshot may omit already acknowledged history; when it retains the
        # boundary record, its digest must still match the committed cursor.
        if committed.records[previous.through] != previous.boundary_sha256:
            _fail("ACK_CONFLICT", "/boundary_sha256")
    for seq in sorted(committed.records):
        _number(seq, "/seq")
        _digest(committed.records[seq], "/sha256")
        if seq <= through:
            continue
        if seq != through + 1:
            break
        through, boundary = seq, committed.records[seq]
    if through == -1:
        return None
    return StreamCursor(lease.run_id, lease.attempt_id, stream, through, boundary)


def durable_ack(cursor: StreamCursor) -> pb.DurableAck:
    return pb.DurableAck(stream=cursor.stream, ack_through=cursor.through,
                         boundary_sha256=cursor.boundary_sha256)


def validate_ack(envelope: pb.TaskEnvelope, ack: pb.DurableAck, lease: Lease, *,
                 now: datetime, sent: StreamIndex, previous: StreamCursor | None = None) -> StreamCursor:
    """Client-side trim guard. Call only on an authenticated Master response."""
    validate_envelope(envelope, lease, now=now, require_live=False)
    _stream(ack.stream)
    _cursor_scope(sent, lease, ack.stream)
    if not ack.HasField("ack_through"):
        _fail("FIELD_REQUIRED", "/ack_through")
    _number(ack.ack_through, "/ack_through")
    _digest(ack.boundary_sha256, "/boundary_sha256")
    if previous is not None:
        _cursor_scope(previous, lease, ack.stream)
        if ack.ack_through < previous.through:
            _fail("ACK_REGRESSION", "/ack_through")
        if (previous.through in sent.records and
                sent.records[previous.through] != previous.boundary_sha256):
            _fail("ACK_CONFLICT", "/boundary_sha256")
        if ack.ack_through == previous.through:
            if ack.boundary_sha256 != previous.boundary_sha256:
                _fail("ACK_CONFLICT", "/boundary_sha256")
            return previous  # ACK replay remains valid after acknowledged spool was trimmed
    start = previous.through + 1 if previous is not None else 0
    keys = sorted(seq for seq in sent.records if start <= seq <= ack.ack_through)
    if len(keys) != ack.ack_through - start + 1 or any(seq != start + i for i, seq in enumerate(keys)):
        _fail("ACK_GAP", "/ack_through")
    if sent.records[ack.ack_through] != ack.boundary_sha256:
        _fail("ACK_CONFLICT", "/boundary_sha256")
    return StreamCursor(lease.run_id, lease.attempt_id, ack.stream, ack.ack_through, ack.boundary_sha256)


def message_digest(message: Message) -> str:
    return hashlib.sha256(message.SerializeToString(deterministic=True)).hexdigest()


def check_replay(message: Message, known_digest: str | None) -> bool:
    """True for identical replay; caller persists ID -> digest atomically in S2/S4."""
    if known_digest is None:
        return False
    _digest(known_digest, "/message_digest")
    if message_digest(message) != known_digest:
        _fail("MESSAGE_CONFLICT")
    return True


def _task_message_id(message: Message) -> str:
    if isinstance(message, pb.TaskEnvelope):
        value = message.message_id
    else:
        envelope = getattr(message, "envelope", None)
        if not isinstance(envelope, pb.TaskEnvelope):
            _fail("FIELD_REQUIRED", "/message_id")
        value = envelope.message_id
    _uuid(value, "/message_id")
    return value


def check_message_replay(message: Message, known_message_id: str | None,
                         known_digest: str | None) -> bool:
    """Bind replay lookup to a stable message_id as well as content digest.

    A digest without its recorded message identity is not a safe replay proof.
    Unknown identity returns False; a known identity with no stored digest is
    unverifiable and rejected instead of being treated as a fresh message.
    """
    actual_message_id = _task_message_id(message)
    if known_message_id is None:
        if known_digest is not None:
            _fail("MESSAGE_CONFLICT", "/message_id")
        return False
    _uuid(known_message_id, "/message_id")
    if known_message_id != actual_message_id:
        _fail("MESSAGE_CONFLICT", "/message_id")
    if known_digest is None:
        _fail("MESSAGE_CONFLICT", "/message_digest")
    return check_replay(message, known_digest)


def validate_terminal(report: pb.TerminalReport) -> None:
    if report.HasField("exit_code") and not -(1 << 31) <= report.exit_code <= (1 << 32) - 1:
        _fail("TERMINAL_INVALID", "/terminal_report/exit_code")
    if report.status == pb.SUCCEEDED:
        valid = report.HasField("exit_code") and report.exit_code == 0 and report.failure == pb.FAILURE_UNSPECIFIED
    elif report.status == pb.FAILED:
        valid = report.failure in (pb.EXECUTION_FAILURE, pb.RUNTIME_UNAVAILABLE) and (
            not report.HasField("exit_code") or report.exit_code != 0)
    elif report.status in (pb.CANCELLED, pb.TIMED_OUT):
        valid = report.failure == (pb.TASK_CANCELLED if report.status == pb.CANCELLED else pb.DEADLINE_EXCEEDED)
    else:
        valid = False  # LOST is a Master lease-expiry decision, never a Worker report
    if not valid:
        _fail("TERMINAL_INVALID", "/terminal_report")


def check_terminal_replay(report: pb.TerminalReport, committed_report: pb.TerminalReport | None) -> bool:
    """Precondition for future PG terminal CAS, not a replacement for that CAS."""
    validate_terminal(report)
    if committed_report is None:
        return False
    if message_digest(report) != message_digest(committed_report):
        _fail("TERMINAL_CONFLICT")
    return True


def validate_terminal_committed(envelope: pb.TaskEnvelope, confirmation: pb.TerminalCommitted,
                                lease: Lease, *, now: datetime, report_message_id: str,
                                report: pb.TerminalReport) -> None:
    validate_envelope(envelope, lease, now=now, require_live=False)
    validate_terminal(report)
    _uuid(confirmation.report_message_id, "/report_message_id")
    if confirmation.report_message_id != report_message_id or confirmation.status != report.status:
        _fail("TERMINAL_CONFLICT")


@dataclass(frozen=True)
class DispatchCommit:
    """Receipt from a trusted PG adapter AFTER durable dispatch resolution.

    Not a network message or a boolean supplied by a Worker. Tests use synthetic
    receipts; actual transaction, artifacts and crash recovery remain S2/S4.
    """
    lease: Lease
    commit_id: str
    outcome: str  # terminal | superseded
    status: int = pb.TERMINAL_UNSPECIFIED
    replacement_generation: int | None = None

    def __post_init__(self) -> None:
        _uuid(self.commit_id, "/commit_id")
        if self.outcome == "terminal":
            if self.status not in TERMINALS or self.replacement_generation is not None:
                _fail("TERMINAL_INVALID")
        elif self.outcome == "superseded":
            _number(self.replacement_generation, "/replacement_generation", minimum=1)
            if self.replacement_generation <= self.lease.fencing_generation or self.status != pb.TERMINAL_UNSPECIFIED:
                _fail("FENCING_INVALID")
        else:
            _fail("COMMIT_RECEIPT_REQUIRED")


def xack_permitted(stream_dispatch_id: str, lease: Lease, receipt: DispatchCommit | None) -> bool:
    """No acceptance/log ACK/terminal RPC alone can authorize Redis XACK."""
    if not isinstance(receipt, DispatchCommit) or receipt.lease.dispatch_id != stream_dispatch_id:
        return False
    return all(getattr(receipt.lease, name) == getattr(lease, name) for name in
               ("run_id", "attempt_id", "dispatch_id", "worker_id", "fencing_generation")) and hmac.compare_digest(
                   receipt.lease.lease_token.encode(), lease.lease_token.encode())
