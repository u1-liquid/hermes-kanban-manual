"""Reusable offline H1 handoff product logic (stdlib Python 3.12 only).

Documented Offline Limits & Boundaries:
- No real authentication: callers inject a synthetic trusted bound persistent
  PrincipalContext (principal_id, scope) independent of payload.
- No host board schema changes: SQLiteHandoffStore operates only on a disposable
  synthetic SQLite fixture schema supplied by the caller (e.g. under TMPDIR).
- No network, sockets, receiver/transport delivery, async, timers, sleep, or I/O:
  notification attempt admission is purely offline and atomic in sender retry state,
  kept strictly separate from shared handoff/ACK truth.
- Synthetic clock only: server timestamps and reminder/scan intervals come solely
  from an injected SyntheticClock, never from wall clock or caller payloads.
- No task ownership, status, or claim mutations: handoff creation and ACK never
  alter owner_id, status, or claim_token.
- No implicit ACK: handoff reports (including report_kind='completed'), progress
  records, inspected manual heartbeats, and simulated delivery outcomes never ACK.
- Explicit synthetic inspection required before manual heartbeat: manual heartbeat
  records offline synthetic liveness only and never advances progress.
- No live/host native heartbeat claim: preserve_native_heartbeat is only a pure
  stateless offline helper on synthetic data and requires no storage registration.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
import re
import sqlite3
import threading
from typing import Callable, Iterable, Iterator, Mapping
import unicodedata
import weakref

PROTOCOL_VERSION = 1
COMMENT_PREFIX = "H1/v1 "
REPORT_KINDS = frozenset({"intermediate", "completed", "decision", "problem"})
ATTEMPT_OUTCOMES = frozenset({"failed", "unknown", "delivered_unacked"})
_IMMEDIATE_ROUTE_UNAVAILABLE_DETAIL = "route_unavailable"

MAX_TOTAL_ATTEMPTS = 3  # 1 immediate + at most 2 reminders
MAX_REMINDERS = 2
REMINDER_COOLDOWN_SECONDS = 900
SCAN_INTERVAL_SECONDS = 600

MAX_ID_LEN = 128
MAX_SUMMARY_LEN = 500
MAX_TEXT_LEN = 1000
MAX_ARTIFACTS = 16
MAX_ARTIFACT_LEN = 200
MAX_PAYLOAD_BYTES = 4096

_IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}$")
_RECIPIENT_ID_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z")
_ARTIFACT_SEG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$")
_URL_SCHEME_RE = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://", re.IGNORECASE)
_DANGEROUS_SCHEME_RE = re.compile(
    r"(?:^|[\s(\[\"'<])(?:javascript|data|vbscript|file|mailto):",
    re.IGNORECASE,
)
_WWW_RE = re.compile(r"(?:^|[\s(\[\"'<])www\.[A-Za-z0-9-]+", re.IGNORECASE)

FORBIDDEN_OVERRIDE_KEYS = frozenset(
    {
        "actor",
        "actor_id",
        "sender",
        "sender_id",
        "principal",
        "principal_id",
        "owner",
        "owner_id",
        "author",
        "author_id",
        "persona",
        "persona_id",
        "grants",
        "scope",
        "board_id",
        "tenant_id",
        "task_id",
        "manual_run_id",
        "server_time",
        "created_at",
        "acked",
        "acked_by",
        "acked_at",
        "handoff_id",
    }
)

_ALLOWED_HANDOFF_KEYS = frozenset(
    {
        "request_id",
        "recipient_id",
        "report_kind",
        "summary",
        "completed",
        "remaining",
        "next_action",
        "artifacts",
    }
)


class HandoffError(Exception):
    code: str = "handoff_error"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code


class ValidationError(HandoffError):
    code: str = "validation_error"


class IdentityOverrideError(ValidationError):
    code: str = "identity_override"


class AuthorizationError(HandoffError):
    code: str = "unauthorized"


class ScopeMismatchError(AuthorizationError):
    code: str = "scope_mismatch"


class StaleRunError(ScopeMismatchError):
    code: str = "stale_run"


class RecipientMismatchError(AuthorizationError):
    code: str = "recipient_mismatch"


class IdempotencyConflictError(HandoffError):
    code: str = "idempotency_conflict"


class HandoffNotFoundError(HandoffError):
    code: str = "handoff_not_found"


class CommentReferenceError(ValidationError):
    code: str = "comment_reference_mismatch"


class ConsistencyError(HandoffError):
    code: str = "consistency_error"


class SyntheticClock:
    """Deterministic integer-second synthetic clock (no wall clock / sleep)."""

    def __init__(self, initial_epoch: int = 1_700_000_000) -> None:
        _require_strict_nonneg_int(initial_epoch, "initial_epoch")
        self._now = initial_epoch

    def now(self) -> int:
        return self._now

    def advance(self, seconds: int) -> int:
        _require_strict_nonneg_int(seconds, "seconds")
        self._now += seconds
        return self._now


@dataclass(frozen=True)
class Scope:
    board_id: str
    tenant_id: str
    task_id: str
    manual_run_id: int


@dataclass(frozen=True)
class PrincipalContext:
    principal_id: str
    scope: Scope
    persona_id: str | None = None


@dataclass(frozen=True)
class HandoffPayload:
    request_id: str
    recipient_id: str
    report_kind: str
    summary: str
    completed: str
    remaining: str
    next_action: str
    artifacts: tuple[str, ...] = ()


@dataclass(frozen=True)
class NotificationEligibility:
    eligible: bool
    admitted: bool
    attempt_id: int | None
    attempt_number: int | None
    attempt_kind: str | None
    admitted_at: int | None
    reason: str


@dataclass(frozen=True)
class HandoffResult:
    persisted: bool
    replayed: bool
    handoff_id: str
    comment_id: int
    acked: bool
    notification: NotificationEligibility


@dataclass(frozen=True)
class AckReceipt:
    handoff_id: str
    origin_comment_id: int
    ack_comment_id: int
    ack_event_id: int
    acked_by: str
    acked_at: int
    manual_run_id: int
    acked: bool = True


@dataclass(frozen=True)
class ReplayedHandoff:
    handoff_id: str
    comment_id: int
    event_id: int
    board_id: str
    tenant_id: str
    task_id: str
    manual_run_id: int
    sender_id: str
    recipient_id: str
    request_id: str
    report_kind: str
    summary: str
    completed: str
    remaining: str
    next_action: str
    artifacts: tuple[str, ...]
    created_at: int
    payload_digest: str
    acked: bool
    ack_receipt: AckReceipt | None


@dataclass(frozen=True)
class RetryAttempt:
    attempt_id: int
    handoff_id: str
    attempt_number: int
    attempt_kind: str
    status: str
    admitted_at: int
    resolved_at: int | None
    outcome_detail: str | None


@dataclass(frozen=True)
class AttemptResultRecord:
    attempt_id: int
    handoff_id: str
    applied: bool
    stale: bool
    status: str
    acked: bool
    reopened: bool
    reason: str


@dataclass(frozen=True)
class ScanResult:
    scanned: bool
    scanned_at: int
    skipped_reason: str | None
    next_scan_at: int | None
    admitted: tuple[NotificationEligibility, ...]
    decisions: dict[str, NotificationEligibility]


@dataclass(frozen=True)
class ProgressResult:
    advanced: bool
    duplicate: bool
    progress_seq: int
    last_progress_at: int | None
    evidence_digest: str


@dataclass(frozen=True)
class SyntheticInspection:
    inspector_id: str
    scope: Scope
    inspected_at: int
    summary: str
    task_status: str
    progress_seq: int


@dataclass(frozen=True)
class HeartbeatResult:
    recorded: bool
    recorded_at: int
    heartbeat_count: int
    progress_seq: int
    last_progress_at: int | None
    advances_progress: bool = False
    implies_ack: bool = False
    inspected_at: int | None = None


@dataclass(frozen=True)
class NativeHeartbeat:
    source: str
    timestamp: int
    token: str


@dataclass(frozen=True)
class NativeHeartbeatCheck:
    preserved: bool
    requires_registration: bool
    advances_progress: bool
    implies_ack: bool
    beat: NativeHeartbeat


@dataclass(frozen=True)
class TaskSnapshot:
    board_id: str
    tenant_id: str
    task_id: str
    current_manual_run_id: int
    owner_id: str
    status: str
    claim_token: str | None
    hold_reason: str | None
    progress_seq: int
    last_progress_at: int | None
    last_manual_heartbeat_at: int | None
    manual_heartbeat_count: int


def preserve_native_heartbeat(beat: NativeHeartbeat) -> NativeHeartbeatCheck:
    """Preserve native heartbeat untouched with zero registration or side effects."""
    if not isinstance(beat, NativeHeartbeat):
        raise ValidationError("beat must be a NativeHeartbeat")
    _validate_identifier(beat.source, "source")
    _require_strict_nonneg_int(beat.timestamp, "timestamp")
    _validate_identifier(beat.token, "token")
    return NativeHeartbeatCheck(
        preserved=True,
        requires_registration=False,
        advances_progress=False,
        implies_ack=False,
        beat=beat,
    )


def _require_strict_pos_int(value: object, field_name: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValidationError(f"{field_name} must be a strict positive integer")
    return value


def _require_strict_nonneg_int(value: object, field_name: str) -> int:
    if type(value) is not int or value < 0:
        raise ValidationError(f"{field_name} must be a strict non-negative integer")
    return value


def _has_control_or_bidi(text: str) -> bool:
    for ch in text:
        cp = ord(ch)
        if (
            cp < 0x20
            or 0x7F <= cp <= 0x9F
            or cp in (0x061C, 0x200E, 0x200F, 0x2028, 0x2029)
            or 0x202A <= cp <= 0x202E
            or 0x2066 <= cp <= 0x2069
        ):
            return True
    return False


def _has_url(text: str) -> bool:
    return bool(
        _URL_SCHEME_RE.search(text)
        or _DANGEROUS_SCHEME_RE.search(text)
        or _WWW_RE.search(text)
    )


def _validate_identifier(value: object, field_name: str) -> str:
    if type(value) is not str or not value or len(value) > MAX_ID_LEN:
        raise ValidationError(f"{field_name} must be a non-empty bounded string")
    if _has_control_or_bidi(value) or _has_url(value) or not _IDENT_RE.match(value):
        raise ValidationError(f"{field_name} contains disallowed characters")
    return value


def _validate_principal_token(value: object, field_name: str) -> str:
    ident = _validate_identifier(value, field_name)
    low = ident.lower()
    if (
        low in ("self", "custom")
        or low.startswith("persona:")
        or low.startswith("persona-")
    ):
        raise ValidationError(
            f"{field_name} cannot be self, custom, or a persona identifier"
        )
    return ident


def _validate_named_recipient(value: object, field_name: str) -> str:
    ident = _validate_principal_token(value, field_name)
    if not _RECIPIENT_ID_RE.fullmatch(ident):
        raise ValidationError(
            f"{field_name} must be a valid named recipient identifier"
        )
    return ident


def _validate_safe_text(
    value: object,
    field_name: str,
    *,
    max_len: int,
    allow_empty: bool = False,
) -> str:
    if type(value) is not str:
        raise ValidationError(f"{field_name} must be a string")
    if len(value) > max_len:
        raise ValidationError(f"{field_name} exceeds maximum length {max_len}")
    if _has_control_or_bidi(value):
        raise ValidationError(f"{field_name} contains forbidden control characters")
    if _has_url(value):
        raise ValidationError(f"{field_name} must not contain URLs")
    if not allow_empty and not value.strip():
        raise ValidationError(f"{field_name} must be non-empty")
    return value


def _validate_artifacts(artifacts: object) -> tuple[str, ...]:
    if not isinstance(artifacts, (tuple, list)):
        raise ValidationError("artifacts must be a tuple or list of relative paths")
    if len(artifacts) > MAX_ARTIFACTS:
        raise ValidationError(f"artifacts exceeds maximum count {MAX_ARTIFACTS}")
    out: list[str] = []
    for item in artifacts:
        if type(item) is not str or not item or len(item) > MAX_ARTIFACT_LEN:
            raise ValidationError("artifact must be a non-empty bounded relative path")
        if _has_control_or_bidi(item) or _has_url(item):
            raise ValidationError("artifact contains forbidden control chars or URL")
        if (
            item.startswith("/")
            or item.endswith("/")
            or "\\" in item
            or "?" in item
            or "#" in item
            or ":" in item
            or "~" in item
            or any(ch.isspace() for ch in item)
        ):
            raise ValidationError(f"artifact must be an inert task-relative path: {item}")
        segments = item.split("/")
        for seg in segments:
            if not seg or seg in (".", "..") or not _ARTIFACT_SEG_RE.match(seg):
                raise ValidationError(f"unsafe artifact path segment: {item}")
        out.append(item)
    return tuple(out)


def _validate_scope(scope: object) -> Scope:
    if not isinstance(scope, Scope):
        raise ValidationError("scope must be a Scope instance")
    _validate_identifier(scope.board_id, "board_id")
    _validate_identifier(scope.tenant_id, "tenant_id")
    _validate_identifier(scope.task_id, "task_id")
    _require_strict_pos_int(scope.manual_run_id, "manual_run_id")
    return scope


def _validate_context(ctx: object) -> PrincipalContext:
    if not isinstance(ctx, PrincipalContext):
        raise ValidationError("ctx must be a PrincipalContext instance")
    _validate_scope(ctx.scope)
    _validate_principal_token(ctx.principal_id, "principal_id")
    if ctx.persona_id is not None:
        _validate_identifier(ctx.persona_id, "persona_id")
        if ctx.persona_id == ctx.principal_id:
            raise ValidationError("principal_id cannot equal persona_id")
    return ctx


def _coerce_handoff_payload(payload: HandoffPayload | Mapping[str, object]) -> HandoffPayload:
    if isinstance(payload, Mapping):
        for key in payload:
            if key in FORBIDDEN_OVERRIDE_KEYS:
                raise IdentityOverrideError(f"forbidden override field in payload: {key}")
            if key not in _ALLOWED_HANDOFF_KEYS:
                raise ValidationError(f"unexpected field in payload: {key}")
        missing = (_ALLOWED_HANDOFF_KEYS - {"artifacts"}) - set(payload.keys())
        if missing:
            raise ValidationError(f"missing payload fields: {sorted(missing)}")
        hp = HandoffPayload(
            request_id=payload["request_id"],  # type: ignore[arg-type]
            recipient_id=payload["recipient_id"],  # type: ignore[arg-type]
            report_kind=payload["report_kind"],  # type: ignore[arg-type]
            summary=payload["summary"],  # type: ignore[arg-type]
            completed=payload["completed"],  # type: ignore[arg-type]
            remaining=payload["remaining"],  # type: ignore[arg-type]
            next_action=payload["next_action"],  # type: ignore[arg-type]
            artifacts=payload.get("artifacts", ()),  # type: ignore[arg-type]
        )
    elif isinstance(payload, HandoffPayload):
        hp = payload
    else:
        raise ValidationError("payload must be HandoffPayload or Mapping")

    request_id = _validate_identifier(hp.request_id, "request_id")
    recipient_id = _validate_named_recipient(hp.recipient_id, "recipient_id")
    if type(hp.report_kind) is not str or hp.report_kind not in REPORT_KINDS:
        raise ValidationError(f"invalid report_kind: {hp.report_kind!r}")
    summary = _validate_safe_text(hp.summary, "summary", max_len=MAX_SUMMARY_LEN)
    completed = _validate_safe_text(
        hp.completed, "completed", max_len=MAX_TEXT_LEN, allow_empty=True
    )
    remaining = _validate_safe_text(
        hp.remaining, "remaining", max_len=MAX_TEXT_LEN, allow_empty=True
    )
    next_action = _validate_safe_text(
        hp.next_action, "next_action", max_len=MAX_SUMMARY_LEN
    )
    artifacts = _validate_artifacts(hp.artifacts)
    normalized = HandoffPayload(
        request_id=request_id,
        recipient_id=recipient_id,
        report_kind=hp.report_kind,
        summary=summary,
        completed=completed,
        remaining=remaining,
        next_action=next_action,
        artifacts=artifacts,
    )
    if len(_canonical_json(_payload_dict(normalized)).encode("utf-8")) > MAX_PAYLOAD_BYTES:
        raise ValidationError("payload exceeds maximum serialized byte size")
    return normalized


def _canonical_json(obj: object) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _sha256_hex(data: str) -> str:
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def _payload_dict(payload: HandoffPayload) -> dict[str, object]:
    return {
        "artifacts": list(payload.artifacts),
        "completed": payload.completed,
        "next_action": payload.next_action,
        "recipient_id": payload.recipient_id,
        "remaining": payload.remaining,
        "report_kind": payload.report_kind,
        "summary": payload.summary,
    }


def _compute_payload_digest(payload: HandoffPayload) -> str:
    return _sha256_hex(_canonical_json(_payload_dict(payload)))


def _compute_handoff_id(scope: Scope, sender_id: str, request_id: str) -> str:
    key = _canonical_json(
        {
            "board_id": scope.board_id,
            "domain": "h1-handoff-id-v1",
            "manual_run_id": scope.manual_run_id,
            "request_id": request_id,
            "sender_id": sender_id,
            "task_id": scope.task_id,
            "tenant_id": scope.tenant_id,
        }
    )
    return "h1_" + _sha256_hex(key)[:24]


def _format_canonical_comment(record: Mapping[str, object]) -> tuple[str, str]:
    body = COMMENT_PREFIX + _canonical_json(record)
    if "\n" in body or "\r" in body:
        raise ConsistencyError("canonical comment must be strictly single-line")
    return body, _sha256_hex(body)


def _validate_evidence(evidence: object) -> str:
    if type(evidence) is str:
        safe = _validate_safe_text(evidence, "evidence", max_len=MAX_TEXT_LEN)
        normalized = " ".join(unicodedata.normalize("NFKC", safe).casefold().split())
        if not normalized:
            raise ValidationError("evidence must be non-empty")
        return _sha256_hex(_canonical_json({"kind": "text", "value": normalized}))
    if isinstance(evidence, Mapping):
        if not evidence or len(evidence) > 16:
            raise ValidationError("evidence mapping must have 1..16 entries")
        clean: dict[str, object] = {}
        for k, v in evidence.items():
            if k in FORBIDDEN_OVERRIDE_KEYS:
                raise IdentityOverrideError(f"forbidden override field in evidence: {k}")
            key = _validate_identifier(k, "evidence_key")
            if type(v) is str:
                clean[key] = _validate_safe_text(
                    v, f"evidence[{key}]", max_len=MAX_SUMMARY_LEN, allow_empty=True
                )
            elif type(v) in (int, bool):
                clean[key] = v
            else:
                raise ValidationError(f"unsupported evidence value type for {key}")
        serialized = _canonical_json({"kind": "map", "value": clean})
        if len(serialized.encode("utf-8")) > MAX_PAYLOAD_BYTES:
            raise ValidationError("evidence exceeds maximum byte size")
        return _sha256_hex(serialized)
    raise ValidationError("evidence must be a string or bounded mapping")


def _compute_progress_dedup_key(author_id: str, evidence_digest: str) -> str:
    return _sha256_hex(
        _canonical_json(
            {
                "author_id": author_id,
                "domain": "task-progress-dedup-v1",
                "evidence_digest": evidence_digest,
            }
        )
    )


def _create_schema_in_cursor(cur: sqlite3.Cursor) -> None:
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS task_state (
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            current_manual_run_id INTEGER NOT NULL CHECK(current_manual_run_id > 0),
            owner_id TEXT NOT NULL,
            status TEXT NOT NULL,
            claim_token TEXT,
            hold_reason TEXT,
            progress_seq INTEGER NOT NULL DEFAULT 0,
            last_progress_at INTEGER,
            last_manual_heartbeat_at INTEGER,
            manual_heartbeat_count INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (board_id, tenant_id, task_id)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS task_principals (
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            principal_id TEXT NOT NULL,
            is_persona INTEGER NOT NULL DEFAULT 0 CHECK(is_persona IN (0, 1)),
            is_eligible_recipient INTEGER NOT NULL DEFAULT 0 CHECK(is_eligible_recipient IN (0, 1)),
            PRIMARY KEY (board_id, tenant_id, task_id, principal_id),
            FOREIGN KEY (board_id, tenant_id, task_id)
                REFERENCES task_state(board_id, tenant_id, task_id) ON DELETE CASCADE
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS comments (
            comment_id INTEGER PRIMARY KEY AUTOINCREMENT,
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            manual_run_id INTEGER NOT NULL,
            author_id TEXT NOT NULL,
            body TEXT NOT NULL,
            created_at INTEGER NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS handoff_events (
            event_id INTEGER PRIMARY KEY AUTOINCREMENT,
            comment_id INTEGER NOT NULL UNIQUE,
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            manual_run_id INTEGER NOT NULL,
            handoff_id TEXT NOT NULL,
            event_type TEXT NOT NULL CHECK(event_type IN ('handoff.created', 'handoff.acked')),
            actor_id TEXT NOT NULL,
            comment_digest TEXT NOT NULL,
            payload_digest TEXT NOT NULL,
            request_id TEXT,
            origin_comment_id INTEGER,
            created_at INTEGER NOT NULL,
            FOREIGN KEY (comment_id) REFERENCES comments(comment_id)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS sender_retry_attempts (
            attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            manual_run_id INTEGER NOT NULL,
            handoff_id TEXT NOT NULL,
            attempt_number INTEGER NOT NULL CHECK(attempt_number >= 1 AND attempt_number <= 3),
            attempt_kind TEXT NOT NULL CHECK(attempt_kind IN ('immediate', 'reminder')),
            status TEXT NOT NULL CHECK(status IN ('in_flight', 'failed', 'unknown', 'delivered_unacked')),
            admitted_at INTEGER NOT NULL,
            resolved_at INTEGER,
            outcome_detail TEXT,
            UNIQUE (handoff_id, attempt_number)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS sender_attempt_outcomes (
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            manual_run_id INTEGER NOT NULL,
            handoff_id TEXT NOT NULL,
            attempt_id INTEGER NOT NULL,
            attempt_number INTEGER NOT NULL CHECK(attempt_number >= 1 AND attempt_number <= 3),
            outcome TEXT NOT NULL CHECK(outcome IN ('failed', 'unknown', 'delivered_unacked')),
            proven_non_send INTEGER NOT NULL DEFAULT 0 CHECK(proven_non_send IN (0, 1)),
            recorded_at INTEGER NOT NULL,
            outcome_detail TEXT,
            PRIMARY KEY (board_id, tenant_id, task_id, manual_run_id, handoff_id, attempt_id, attempt_number)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS sender_scan_state (
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            last_scan_at INTEGER NOT NULL,
            PRIMARY KEY (board_id, tenant_id, task_id)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS task_progress_evidence (
            board_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            manual_run_id INTEGER NOT NULL,
            evidence_digest TEXT NOT NULL,
            recorded_at INTEGER NOT NULL,
            PRIMARY KEY (board_id, tenant_id, task_id, manual_run_id, evidence_digest)
        )
        """
    )


def _effective_producer_outcome(outcome_row: sqlite3.Row) -> str:
    if outcome_row["outcome"] == "failed" and outcome_row["proven_non_send"] == 1:
        return "failed"
    if outcome_row["outcome"] == "delivered_unacked":
        return "delivered_unacked"
    return "unknown"


class SQLiteHandoffStore:
    """Simple transactional storage seam backed by a disposable synthetic SQLite DB."""

    def __init__(self, db_path: str | os.PathLike[str]) -> None:
        self._db_path = os.fspath(db_path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            self._db_path, isolation_level=None, check_same_thread=False
        )
        try:
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA foreign_keys = ON")
            self._conn.execute("PRAGMA synchronous = FULL")
            self._init_schema()
        except BaseException:
            self._conn.close()
            raise

    def _init_schema(self) -> None:
        with self.transaction(write=True) as cur:
            _create_schema_in_cursor(cur)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> SQLiteHandoffStore:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    @contextmanager
    def transaction(self, *, write: bool) -> Iterator[sqlite3.Cursor]:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE" if write else "BEGIN DEFERRED")
            try:
                yield cur
                cur.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    cur.execute("ROLLBACK")
                raise
            finally:
                cur.close()

    def seed_task(
        self,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        current_manual_run_id: int,
        owner_id: str,
        status: str = "in_progress",
        claim_token: str | None = "claim-1",
        hold_reason: str | None = None,
        eligible_recipients: Iterable[str] = (),
        personas: Iterable[str] = (),
    ) -> None:
        _validate_identifier(board_id, "board_id")
        _validate_identifier(tenant_id, "tenant_id")
        _validate_identifier(task_id, "task_id")
        _require_strict_pos_int(current_manual_run_id, "current_manual_run_id")
        _validate_principal_token(owner_id, "owner_id")
        _validate_identifier(status, "status")
        if claim_token is not None:
            _validate_identifier(claim_token, "claim_token")
        if hold_reason is not None:
            _validate_safe_text(hold_reason, "hold_reason", max_len=MAX_ID_LEN)

        with self.transaction(write=True) as cur:
            cur.execute(
                """
                INSERT INTO task_state (
                    board_id, tenant_id, task_id, current_manual_run_id,
                    owner_id, status, claim_token, hold_reason
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    board_id,
                    tenant_id,
                    task_id,
                    current_manual_run_id,
                    owner_id,
                    status,
                    claim_token,
                    hold_reason,
                ),
            )
            for pid in eligible_recipients:
                _validate_principal_token(pid, "eligible_recipient")
                cur.execute(
                    """
                    INSERT OR REPLACE INTO task_principals (
                        board_id, tenant_id, task_id, principal_id,
                        is_persona, is_eligible_recipient
                    ) VALUES (?, ?, ?, ?, 0, 1)
                    """,
                    (board_id, tenant_id, task_id, pid),
                )
            for persona in personas:
                _validate_identifier(persona, "persona")
                cur.execute(
                    """
                    INSERT OR REPLACE INTO task_principals (
                        board_id, tenant_id, task_id, principal_id,
                        is_persona, is_eligible_recipient
                    ) VALUES (?, ?, ?, ?, 1, 0)
                    """,
                    (board_id, tenant_id, task_id, persona),
                )

    @staticmethod
    def _prepare_sync_task_state_args(
        board_id: str,
        tenant_id: str,
        task_id: str,
        current_manual_run_id: int,
        owner_id: str,
        status: str,
        claim_token: str | None,
        hold_reason: str | None,
    ) -> None:
        _validate_identifier(board_id, "board_id")
        _validate_identifier(tenant_id, "tenant_id")
        _validate_identifier(task_id, "task_id")
        _require_strict_pos_int(current_manual_run_id, "current_manual_run_id")
        _validate_principal_token(owner_id, "owner_id")
        _validate_identifier(status, "status")
        if claim_token is not None:
            _validate_identifier(claim_token, "claim_token")
        if hold_reason is not None:
            _validate_safe_text(hold_reason, "hold_reason", max_len=MAX_ID_LEN)

    @staticmethod
    def _apply_sync_task_state_in_cursor(
        cur: sqlite3.Cursor,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        current_manual_run_id: int,
        owner_id: str,
        status: str,
        claim_token: str | None,
        hold_reason: str | None,
        confirm_owner_change: Callable[[], bool] | None = None,
    ) -> bool:
        persona_conflict = cur.execute(
            """
            SELECT 1 FROM task_principals
            WHERE board_id = ? AND tenant_id = ? AND task_id = ?
              AND principal_id = ? AND is_persona = 1
            """,
            (board_id, tenant_id, task_id, owner_id),
        ).fetchone()
        if persona_conflict is not None:
            raise ValidationError(
                f"owner_id conflicts with registered persona: {owner_id}"
            )
        existing = cur.execute(
            """
            SELECT current_manual_run_id, owner_id, status, claim_token, hold_reason
            FROM task_state
            WHERE board_id = ? AND tenant_id = ? AND task_id = ?
            """,
            (board_id, tenant_id, task_id),
        ).fetchone()
        if existing is None:
            cur.execute(
                """
                INSERT INTO task_state (
                    board_id, tenant_id, task_id, current_manual_run_id,
                    owner_id, status, claim_token, hold_reason
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    board_id,
                    tenant_id,
                    task_id,
                    current_manual_run_id,
                    owner_id,
                    status,
                    claim_token,
                    hold_reason,
                ),
            )
        elif current_manual_run_id < existing["current_manual_run_id"]:
            return True
        elif current_manual_run_id > existing["current_manual_run_id"]:
            cur.execute(
                """
                UPDATE task_state
                SET current_manual_run_id = ?,
                    owner_id = ?,
                    status = ?,
                    claim_token = ?,
                    hold_reason = ?,
                    last_progress_at = NULL,
                    last_manual_heartbeat_at = NULL,
                    manual_heartbeat_count = 0
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                """,
                (
                    current_manual_run_id,
                    owner_id,
                    status,
                    claim_token,
                    hold_reason,
                    board_id,
                    tenant_id,
                    task_id,
                ),
            )
        elif (
            existing["owner_id"] != owner_id
            or existing["status"] != status
            or existing["claim_token"] != claim_token
            or existing["hold_reason"] != hold_reason
        ):
            owner_changed = existing["owner_id"] != owner_id
            if owner_changed and confirm_owner_change is not None:
                if not confirm_owner_change():
                    return False
            cur.execute(
                """
                UPDATE task_state
                SET owner_id = ?,
                    status = ?,
                    claim_token = ?,
                    hold_reason = ?,
                    last_progress_at = CASE WHEN ? THEN NULL ELSE last_progress_at END
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                """,
                (
                    owner_id,
                    status,
                    claim_token,
                    hold_reason,
                    1 if owner_changed else 0,
                    board_id,
                    tenant_id,
                    task_id,
                ),
            )
        return True

    @classmethod
    def _sync_task_state_in_cursor(
        cls,
        cur: sqlite3.Cursor,
        board_id: str,
        tenant_id: str,
        task_id: str,
        current_manual_run_id: int,
        owner_id: str,
        status: str,
        claim_token: str | None,
        hold_reason: str | None,
    ) -> bool:
        cls._prepare_sync_task_state_args(
            board_id,
            tenant_id,
            task_id,
            current_manual_run_id,
            owner_id,
            status,
            claim_token,
            hold_reason,
        )
        return cls._apply_sync_task_state_in_cursor(
            cur,
            board_id=board_id,
            tenant_id=tenant_id,
            task_id=task_id,
            current_manual_run_id=current_manual_run_id,
            owner_id=owner_id,
            status=status,
            claim_token=claim_token,
            hold_reason=hold_reason,
        )

    def sync_task_state(
        self,
        board_id: str,
        tenant_id: str,
        task_id: str,
        current_manual_run_id: int,
        owner_id: str,
        status: str,
        claim_token: str | None,
        hold_reason: str | None,
    ) -> None:
        self._prepare_sync_task_state_args(
            board_id,
            tenant_id,
            task_id,
            current_manual_run_id,
            owner_id,
            status,
            claim_token,
            hold_reason,
        )
        with self.transaction(write=True) as cur:
            self._apply_sync_task_state_in_cursor(
                cur,
                board_id=board_id,
                tenant_id=tenant_id,
                task_id=task_id,
                current_manual_run_id=current_manual_run_id,
                owner_id=owner_id,
                status=status,
                claim_token=claim_token,
                hold_reason=hold_reason,
            )

    def _sync_task_state_if_current(
        self,
        board_id: str,
        tenant_id: str,
        task_id: str,
        current_manual_run_id: int,
        owner_id: str,
        status: str,
        claim_token: str | None,
        hold_reason: str | None,
        *,
        is_current: Callable[[], bool],
        only_on_owner_change: bool = False,
    ) -> bool:
        self._prepare_sync_task_state_args(
            board_id,
            tenant_id,
            task_id,
            current_manual_run_id,
            owner_id,
            status,
            claim_token,
            hold_reason,
        )
        with self.transaction(write=True) as cur:
            if not only_on_owner_change and not is_current():
                return False
            return self._apply_sync_task_state_in_cursor(
                cur,
                board_id=board_id,
                tenant_id=tenant_id,
                task_id=task_id,
                current_manual_run_id=current_manual_run_id,
                owner_id=owner_id,
                status=status,
                claim_token=claim_token,
                hold_reason=hold_reason,
                confirm_owner_change=is_current if only_on_owner_change else None,
            )

    def set_task_hold(
        self,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        hold_reason: str | None,
    ) -> None:
        if hold_reason is not None:
            _validate_safe_text(hold_reason, "hold_reason", max_len=MAX_ID_LEN)
        with self.transaction(write=True) as cur:
            cur.execute(
                """
                UPDATE task_state SET hold_reason = ?
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                """,
                (hold_reason, board_id, tenant_id, task_id),
            )
            if cur.rowcount != 1:
                raise ScopeMismatchError("task not found for scope")

    def set_current_manual_run(
        self,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        manual_run_id: int,
    ) -> None:
        _require_strict_pos_int(manual_run_id, "manual_run_id")
        with self.transaction(write=True) as cur:
            cur.execute(
                """
                UPDATE task_state SET current_manual_run_id = ?
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                """,
                (manual_run_id, board_id, tenant_id, task_id),
            )
            if cur.rowcount != 1:
                raise ScopeMismatchError("task not found for scope")

    def get_task_snapshot(
        self, *, board_id: str, tenant_id: str, task_id: str
    ) -> TaskSnapshot:
        with self.transaction(write=False) as cur:
            row = cur.execute(
                """
                SELECT board_id, tenant_id, task_id, current_manual_run_id,
                       owner_id, status, claim_token, hold_reason,
                       progress_seq, last_progress_at,
                       last_manual_heartbeat_at, manual_heartbeat_count
                FROM task_state
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                """,
                (board_id, tenant_id, task_id),
            ).fetchone()
        if row is None:
            raise ScopeMismatchError("task not found for scope")
        return TaskSnapshot(
            board_id=row["board_id"],
            tenant_id=row["tenant_id"],
            task_id=row["task_id"],
            current_manual_run_id=row["current_manual_run_id"],
            owner_id=row["owner_id"],
            status=row["status"],
            claim_token=row["claim_token"],
            hold_reason=row["hold_reason"],
            progress_seq=row["progress_seq"],
            last_progress_at=row["last_progress_at"],
            last_manual_heartbeat_at=row["last_manual_heartbeat_at"],
            manual_heartbeat_count=row["manual_heartbeat_count"],
        )

    def list_task_states(self, *, board_id: str) -> tuple[TaskSnapshot, ...]:
        clean_board = _validate_identifier(board_id, "board_id")
        with self.transaction(write=False) as cur:
            rows = cur.execute(
                """
                SELECT board_id, tenant_id, task_id, current_manual_run_id,
                       owner_id, status, claim_token, hold_reason,
                       progress_seq, last_progress_at,
                       last_manual_heartbeat_at, manual_heartbeat_count
                FROM task_state
                WHERE board_id = ?
                ORDER BY tenant_id ASC, task_id ASC
                """,
                (clean_board,),
            ).fetchall()
        return tuple(
            TaskSnapshot(
                board_id=row["board_id"],
                tenant_id=row["tenant_id"],
                task_id=row["task_id"],
                current_manual_run_id=row["current_manual_run_id"],
                owner_id=row["owner_id"],
                status=row["status"],
                claim_token=row["claim_token"],
                hold_reason=row["hold_reason"],
                progress_seq=row["progress_seq"],
                last_progress_at=row["last_progress_at"],
                last_manual_heartbeat_at=row["last_manual_heartbeat_at"],
                manual_heartbeat_count=row["manual_heartbeat_count"],
            )
            for row in rows
        )

    def add_unpaired_prose_comment(
        self,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        manual_run_id: int,
        author_id: str,
        body: str,
        created_at: int,
    ) -> int:
        with self.transaction(write=True) as cur:
            cur.execute(
                """
                INSERT INTO comments (
                    board_id, tenant_id, task_id, manual_run_id,
                    author_id, body, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (board_id, tenant_id, task_id, manual_run_id, author_id, body, created_at),
            )
            return int(cur.lastrowid)

    def list_attempts(self, handoff_id: str) -> tuple[RetryAttempt, ...]:
        with self.transaction(write=False) as cur:
            rows = cur.execute(
                """
                SELECT attempt_id, handoff_id, attempt_number, attempt_kind,
                       status, admitted_at, resolved_at, outcome_detail
                FROM sender_retry_attempts
                WHERE handoff_id = ?
                ORDER BY attempt_number ASC
                """,
                (handoff_id,),
            ).fetchall()
        return tuple(
            RetryAttempt(
                attempt_id=r["attempt_id"],
                handoff_id=r["handoff_id"],
                attempt_number=r["attempt_number"],
                attempt_kind=r["attempt_kind"],
                status=r["status"],
                admitted_at=r["admitted_at"],
                resolved_at=r["resolved_at"],
                outcome_detail=r["outcome_detail"],
            )
            for r in rows
        )

    def record_producer_attempt_outcome(
        self,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        manual_run_id: int,
        handoff_id: str,
        attempt_id: int,
        attempt_number: int,
        outcome: str,
        proven_non_send: bool,
        recorded_at: int,
        detail: str = "",
    ) -> bool:
        """Persist an immutable attempt-bound producer delivery outcome."""
        _validate_identifier(board_id, "board_id")
        _validate_identifier(tenant_id, "tenant_id")
        _validate_identifier(task_id, "task_id")
        _require_strict_pos_int(manual_run_id, "manual_run_id")
        _validate_identifier(handoff_id, "handoff_id")
        _require_strict_pos_int(attempt_id, "attempt_id")
        _require_strict_pos_int(attempt_number, "attempt_number")
        if attempt_number > MAX_TOTAL_ATTEMPTS:
            raise ValidationError("attempt_number exceeds MAX_TOTAL_ATTEMPTS")
        if type(outcome) is not str or outcome not in ATTEMPT_OUTCOMES:
            raise ValidationError(f"invalid attempt outcome: {outcome!r}")
        if type(proven_non_send) is not bool:
            raise ValidationError("proven_non_send must be a bool")
        _require_strict_nonneg_int(recorded_at, "recorded_at")
        safe_detail = _validate_safe_text(
            detail, "detail", max_len=MAX_SUMMARY_LEN, allow_empty=True
        )
        # Only proven_non_send=True may persist as 'failed'; unproven failure downgrades to 'unknown'.
        if outcome == "failed" and proven_non_send:
            persisted_outcome = "failed"
            persisted_proven = 1
        elif outcome == "delivered_unacked":
            persisted_outcome = "delivered_unacked"
            persisted_proven = 0
        else:
            persisted_outcome = "unknown"
            persisted_proven = 0

        with self.transaction(write=True) as cur:
            att_row = cur.execute(
                """
                SELECT status FROM sender_retry_attempts
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                  AND manual_run_id = ? AND handoff_id = ?
                  AND attempt_id = ? AND attempt_number = ?
                """,
                (
                    board_id,
                    tenant_id,
                    task_id,
                    manual_run_id,
                    handoff_id,
                    attempt_id,
                    attempt_number,
                ),
            ).fetchone()
            if att_row is None:
                return False

            existing = cur.execute(
                """
                SELECT outcome, proven_non_send, recorded_at, outcome_detail
                FROM sender_attempt_outcomes
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                  AND manual_run_id = ? AND handoff_id = ?
                  AND attempt_id = ? AND attempt_number = ?
                """,
                (
                    board_id,
                    tenant_id,
                    task_id,
                    manual_run_id,
                    handoff_id,
                    attempt_id,
                    attempt_number,
                ),
            ).fetchone()
            if existing is None:
                if (
                    att_row["status"] in ("failed", "unknown", "delivered_unacked")
                    and att_row["status"] != persisted_outcome
                ):
                    conflict_detail = (
                        f"conflict:{att_row['status']}_vs_{persisted_outcome}"[:MAX_SUMMARY_LEN]
                    )
                    persisted_outcome = "unknown"
                    persisted_proven = 0
                    safe_detail = conflict_detail
                    cur.execute(
                        """
                        UPDATE sender_retry_attempts
                        SET status = 'unknown',
                            resolved_at = COALESCE(resolved_at, ?),
                            outcome_detail = ?
                        WHERE attempt_id = ? AND status IN ('failed', 'unknown', 'delivered_unacked')
                        """,
                        (recorded_at, conflict_detail, attempt_id),
                    )
                cur.execute(
                    """
                    INSERT INTO sender_attempt_outcomes (
                        board_id, tenant_id, task_id, manual_run_id, handoff_id,
                        attempt_id, attempt_number, outcome, proven_non_send,
                        recorded_at, outcome_detail
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        board_id,
                        tenant_id,
                        task_id,
                        manual_run_id,
                        handoff_id,
                        attempt_id,
                        attempt_number,
                        persisted_outcome,
                        persisted_proven,
                        recorded_at,
                        safe_detail,
                    ),
                )
                return True

            existing_eff = _effective_producer_outcome(existing)
            if existing_eff == persisted_outcome:
                return False

            # Contradictory producer signals for the same attempt must never leave a usable non-send.
            conflict_detail = (
                f"conflict:{existing_eff}_vs_{persisted_outcome}"[:MAX_SUMMARY_LEN]
            )
            cur.execute(
                """
                UPDATE sender_attempt_outcomes
                SET outcome = 'unknown',
                    proven_non_send = 0,
                    recorded_at = ?,
                    outcome_detail = ?
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                  AND manual_run_id = ? AND handoff_id = ?
                  AND attempt_id = ? AND attempt_number = ?
                """,
                (
                    recorded_at,
                    conflict_detail,
                    board_id,
                    tenant_id,
                    task_id,
                    manual_run_id,
                    handoff_id,
                    attempt_id,
                    attempt_number,
                ),
            )
            cur.execute(
                """
                UPDATE sender_retry_attempts
                SET status = 'unknown',
                    resolved_at = COALESCE(resolved_at, ?),
                    outcome_detail = ?
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                  AND manual_run_id = ? AND handoff_id = ?
                  AND attempt_id = ? AND attempt_number = ?
                  AND status IN ('failed', 'delivered_unacked')
                """,
                (
                    recorded_at,
                    conflict_detail,
                    board_id,
                    tenant_id,
                    task_id,
                    manual_run_id,
                    handoff_id,
                    attempt_id,
                    attempt_number,
                ),
            )
            return False


class OfflineHandoffService:
    """Offline H1 handoff protocol, replay verification, retry admission, and progress."""

    def __init__(
        self,
        store: SQLiteHandoffStore,
        clock: SyntheticClock,
        *,
        reminder_recipient: str | None = None,
        allow_immediate: Callable[[ReplayedHandoff], bool] | None = None,
        recipient_eligibility: Callable[[ReplayedHandoff], str | None] | None = None,
    ) -> None:
        if reminder_recipient is not None:
            reminder_recipient = _validate_principal_token(
                reminder_recipient, "reminder_recipient"
            )
        if allow_immediate is not None and not callable(allow_immediate):
            raise TypeError("allow_immediate must be callable or None")
        if recipient_eligibility is not None and not callable(recipient_eligibility):
            raise TypeError("recipient_eligibility must be callable or None")
        self._store = store
        self._clock = clock
        self._reminder_recipient = reminder_recipient
        self._allow_immediate = allow_immediate
        self._recipient_eligibility = recipient_eligibility
        self._local = threading.local()
        self._issued_inspections: dict[
            int,
            tuple[weakref.ref[SyntheticInspection], str, Scope, int, str, str, int],
        ] = {}

    @contextmanager
    def _atomic_pre_send_non_send(
        self,
        *,
        scope: Scope,
        handoff_id: str,
        attempt_id: int,
        attempt_number: int | None,
        detail: str,
    ) -> Iterator[None]:
        """Bind a one-shot, thread-local genuine pre-send non-send proof to a single attempt."""
        prev = getattr(self._local, "pre_send_non_send", None)
        self._local.pre_send_non_send = (
            scope.board_id,
            scope.tenant_id,
            scope.task_id,
            scope.manual_run_id,
            handoff_id,
            attempt_id,
            attempt_number,
            detail,
        )
        try:
            yield
        finally:
            self._local.pre_send_non_send = prev

    def _record_issued_inspection(self, inspection: SyntheticInspection) -> None:
        insp_key = id(inspection)

        def _cleanup(
            dead_ref: weakref.ref[SyntheticInspection],
            key: int = insp_key,
        ) -> None:
            entry = self._issued_inspections.get(key)
            if entry is not None and entry[0] is dead_ref:
                self._issued_inspections.pop(key, None)

        ref = weakref.ref(inspection, _cleanup)
        self._issued_inspections[insp_key] = (
            ref,
            inspection.inspector_id,
            inspection.scope,
            inspection.inspected_at,
            inspection.summary,
            inspection.task_status,
            inspection.progress_seq,
        )

    def _has_issued_inspection(
        self,
        inspection: SyntheticInspection,
        *,
        actor_id: str,
        scope: Scope,
    ) -> bool:
        entry = self._issued_inspections.get(id(inspection))
        if entry is None:
            return False
        (
            ref,
            issued_actor,
            issued_scope,
            issued_at,
            issued_summary,
            issued_status,
            issued_progress_seq,
        ) = entry
        return (
            ref() is inspection
            and issued_actor == actor_id
            and issued_scope == scope
            and inspection.inspector_id == issued_actor
            and inspection.scope == issued_scope
            and inspection.inspected_at == issued_at
            and inspection.summary == issued_summary
            and inspection.task_status == issued_status
            and inspection.progress_seq == issued_progress_seq
        )

    def _load_task_row(
        self, cur: sqlite3.Cursor, *, board_id: str, tenant_id: str, task_id: str
    ) -> sqlite3.Row:
        row = cur.execute(
            """
            SELECT board_id, tenant_id, task_id, current_manual_run_id,
                   owner_id, status, claim_token, hold_reason,
                   progress_seq, last_progress_at,
                   last_manual_heartbeat_at, manual_heartbeat_count
            FROM task_state
            WHERE board_id = ? AND tenant_id = ? AND task_id = ?
            """,
            (board_id, tenant_id, task_id),
        ).fetchone()
        if row is None:
            raise ScopeMismatchError("unknown board/tenant/task scope")
        return row

    def _is_registered_persona(
        self, cur: sqlite3.Cursor, scope: Scope, principal_id: str
    ) -> bool:
        row = cur.execute(
            """
            SELECT is_persona FROM task_principals
            WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = ?
            """,
            (scope.board_id, scope.tenant_id, scope.task_id, principal_id),
        ).fetchone()
        return bool(row is not None and row["is_persona"] == 1)

    def _replay_in_cursor(
        self,
        cur: sqlite3.Cursor,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
    ) -> dict[str, ReplayedHandoff]:
        comments = cur.execute(
            """
            SELECT comment_id, board_id, tenant_id, task_id, manual_run_id,
                   author_id, body, created_at
            FROM comments
            WHERE board_id = ? AND tenant_id = ? AND task_id = ?
            ORDER BY comment_id ASC
            """,
            (board_id, tenant_id, task_id),
        ).fetchall()
        events = cur.execute(
            """
            SELECT event_id, comment_id, board_id, tenant_id, task_id, manual_run_id,
                   handoff_id, event_type, actor_id, comment_digest, payload_digest,
                   request_id, origin_comment_id, created_at
            FROM handoff_events
            WHERE board_id = ? AND tenant_id = ? AND task_id = ?
            ORDER BY event_id ASC
            """,
            (board_id, tenant_id, task_id),
        ).fetchall()

        comments_by_id: dict[int, sqlite3.Row] = {r["comment_id"]: r for r in comments}
        event_comment_ids: set[int] = set()
        for ev in events:
            cid = ev["comment_id"]
            if cid in event_comment_ids:
                raise ConsistencyError(f"duplicate bound event for comment_id={cid}")
            event_comment_ids.add(cid)

        # Unpaired prose is ignored; unpaired canonical H1/ protocol comments fail closed.
        for cid, crow in comments_by_id.items():
            if cid not in event_comment_ids:
                if crow["body"].startswith("H1/"):
                    raise ConsistencyError(
                        f"unpaired canonical comment without bound event: comment_id={cid}"
                    )

        handoffs: dict[str, ReplayedHandoff] = {}
        seen_idempotency: set[tuple[int, str, str]] = set()

        for ev in events:
            cid = ev["comment_id"]
            crow = comments_by_id.get(cid)
            if crow is None:
                raise ConsistencyError(f"orphan bound event without comment: comment_id={cid}")

            body = crow["body"]
            if "\n" in body or "\r" in body:
                raise ConsistencyError(f"multiline canonical comment: comment_id={cid}")
            if not body.startswith(COMMENT_PREFIX):
                raise ConsistencyError(f"invalid canonical comment prefix: comment_id={cid}")
            if _sha256_hex(body) != ev["comment_digest"]:
                raise ConsistencyError(f"comment digest mismatch: comment_id={cid}")

            try:
                parsed = json.loads(body[len(COMMENT_PREFIX) :])
            except json.JSONDecodeError as exc:
                raise ConsistencyError(f"malformed canonical JSON: comment_id={cid}") from exc
            if not isinstance(parsed, dict):
                raise ConsistencyError(f"canonical JSON must be object: comment_id={cid}")

            if (
                parsed.get("v") != PROTOCOL_VERSION
                or parsed.get("type") != ev["event_type"]
                or parsed.get("board_id") != ev["board_id"]
                or parsed.get("tenant_id") != ev["tenant_id"]
                or parsed.get("task_id") != ev["task_id"]
                or parsed.get("manual_run_id") != ev["manual_run_id"]
                or parsed.get("handoff_id") != ev["handoff_id"]
                or parsed.get("server_time") != ev["created_at"]
                or crow["author_id"] != ev["actor_id"]
                or crow["manual_run_id"] != ev["manual_run_id"]
                or crow["created_at"] != ev["created_at"]
            ):
                raise ConsistencyError(
                    f"bound event and canonical comment metadata mismatch: comment_id={cid}"
                )

            if (
                type(cid) is not int
                or type(ev["event_id"]) is not int
                or type(ev["manual_run_id"]) is not int
                or type(ev["created_at"]) is not int
            ):
                raise ConsistencyError(f"non-integer canonical event metadata: comment_id={cid}")

            hid = ev["handoff_id"]
            ev_type = ev["event_type"]

            if ev_type == "handoff.created":
                if hid in handoffs:
                    raise ConsistencyError(f"duplicate handoff.created for {hid}")
                if parsed.get("sender_id") != ev["actor_id"]:
                    raise ConsistencyError(f"sender_id mismatch for {hid}")
                if parsed.get("request_id") != ev["request_id"]:
                    raise ConsistencyError(f"request_id mismatch for {hid}")
                scope = Scope(
                    board_id=ev["board_id"],
                    tenant_id=ev["tenant_id"],
                    task_id=ev["task_id"],
                    manual_run_id=ev["manual_run_id"],
                )
                expected_hid = _compute_handoff_id(scope, ev["actor_id"], ev["request_id"])
                if expected_hid != hid:
                    raise ConsistencyError(f"handoff_id binding mismatch for {hid}")
                idem_key = (ev["manual_run_id"], ev["actor_id"], ev["request_id"])
                if idem_key in seen_idempotency:
                    raise ConsistencyError(f"duplicate idempotency key in history: {idem_key}")
                seen_idempotency.add(idem_key)

                try:
                    rebuilt = _coerce_handoff_payload(
                        {
                            "request_id": parsed["request_id"],
                            "recipient_id": parsed["recipient_id"],
                            "report_kind": parsed["report_kind"],
                            "summary": parsed["summary"],
                            "completed": parsed["completed"],
                            "remaining": parsed["remaining"],
                            "next_action": parsed["next_action"],
                            "artifacts": parsed["artifacts"],
                        }
                    )
                except (KeyError, TypeError, ValidationError) as exc:
                    raise ConsistencyError(
                        f"malformed canonical handoff payload in history for {hid}"
                    ) from exc
                if _compute_payload_digest(rebuilt) != ev["payload_digest"]:
                    raise ConsistencyError(f"payload digest mismatch for {hid}")

                handoffs[hid] = ReplayedHandoff(
                    handoff_id=hid,
                    comment_id=cid,
                    event_id=ev["event_id"],
                    board_id=ev["board_id"],
                    tenant_id=ev["tenant_id"],
                    task_id=ev["task_id"],
                    manual_run_id=ev["manual_run_id"],
                    sender_id=ev["actor_id"],
                    recipient_id=rebuilt.recipient_id,
                    request_id=rebuilt.request_id,
                    report_kind=rebuilt.report_kind,
                    summary=rebuilt.summary,
                    completed=rebuilt.completed,
                    remaining=rebuilt.remaining,
                    next_action=rebuilt.next_action,
                    artifacts=rebuilt.artifacts,
                    created_at=ev["created_at"],
                    payload_digest=ev["payload_digest"],
                    acked=False,
                    ack_receipt=None,
                )
            elif ev_type == "handoff.acked":
                existing = handoffs.get(hid)
                if existing is None:
                    raise ConsistencyError(f"ACK references unknown handoff: {hid}")
                if existing.acked:
                    raise ConsistencyError(f"duplicate handoff.acked event for {hid}")
                origin_cid = parsed.get("origin_comment_id")
                if (
                    type(origin_cid) is not int
                    or origin_cid != ev["origin_comment_id"]
                    or origin_cid != existing.comment_id
                ):
                    raise ConsistencyError(f"ACK origin_comment_id mismatch for {hid}")
                if parsed.get("actor_id") != ev["actor_id"] or ev["actor_id"] != existing.recipient_id:
                    raise ConsistencyError(f"ACK actor mismatch for {hid}")
                if ev["manual_run_id"] != existing.manual_run_id:
                    raise ConsistencyError(f"ACK manual_run_id mismatch for {hid}")
                if (
                    type(ev["payload_digest"]) is not str
                    or ev["payload_digest"] != existing.payload_digest
                ):
                    raise ConsistencyError(f"ACK payload_digest mismatch for {hid}")

                receipt = AckReceipt(
                    handoff_id=hid,
                    origin_comment_id=existing.comment_id,
                    ack_comment_id=cid,
                    ack_event_id=ev["event_id"],
                    acked_by=ev["actor_id"],
                    acked_at=ev["created_at"],
                    manual_run_id=existing.manual_run_id,
                    acked=True,
                )
                handoffs[hid] = ReplayedHandoff(
                    handoff_id=existing.handoff_id,
                    comment_id=existing.comment_id,
                    event_id=existing.event_id,
                    board_id=existing.board_id,
                    tenant_id=existing.tenant_id,
                    task_id=existing.task_id,
                    manual_run_id=existing.manual_run_id,
                    sender_id=existing.sender_id,
                    recipient_id=existing.recipient_id,
                    request_id=existing.request_id,
                    report_kind=existing.report_kind,
                    summary=existing.summary,
                    completed=existing.completed,
                    remaining=existing.remaining,
                    next_action=existing.next_action,
                    artifacts=existing.artifacts,
                    created_at=existing.created_at,
                    payload_digest=existing.payload_digest,
                    acked=True,
                    ack_receipt=receipt,
                )
            else:
                raise ConsistencyError(f"unknown event_type: {ev_type}")

        return handoffs

    def get_handoff(
        self,
        ctx: PrincipalContext,
        handoff_id: str,
    ) -> ReplayedHandoff:
        _validate_context(ctx)
        hid = _validate_identifier(handoff_id, "handoff_id")
        scope = ctx.scope

        with self._store.transaction(write=False) as cur:
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("read actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")

            history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            target = history.get(hid)
            if target is None:
                raise HandoffNotFoundError(f"handoff not found: {hid}")
            if (
                target.manual_run_id != scope.manual_run_id
                or target.manual_run_id != task["current_manual_run_id"]
            ):
                raise StaleRunError("handoff belongs to a different manual run")

            if ctx.principal_id == target.sender_id:
                if task["owner_id"] != ctx.principal_id:
                    raise AuthorizationError("sender is no longer current task owner")
                return target

            if ctx.principal_id == target.recipient_id:
                if (
                    task["owner_id"] != target.sender_id
                    or self._is_registered_persona(cur, scope, target.sender_id)
                ):
                    raise AuthorizationError("handoff sender is no longer current task owner")
                if ctx.principal_id == task["owner_id"]:
                    raise AuthorizationError("recipient cannot be current task owner")
                return target

            raise AuthorizationError("principal is not a participant in this handoff")

    def list_pending_sent_handoffs(
        self,
        ctx: PrincipalContext,
    ) -> tuple[ReplayedHandoff, ...]:
        _validate_context(ctx)
        scope = ctx.scope

        with self._store.transaction(write=False) as cur:
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("read actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError("sender is no longer current task owner")

            history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            pending = [
                h
                for h in history.values()
                if not h.acked
                and h.sender_id == ctx.principal_id
                and h.manual_run_id == task["current_manual_run_id"]
                and h.board_id == scope.board_id
                and h.tenant_id == scope.tenant_id
                and h.task_id == scope.task_id
            ]
            pending.sort(key=lambda h: h.handoff_id)
            return tuple(pending)

    def _admit_attempt_in_cursor(
        self,
        cur: sqlite3.Cursor,
        *,
        task_row: sqlite3.Row,
        handoff: ReplayedHandoff,
        ctx_principal_id: str,
        ctx_run_id: int,
        now: int,
        immediate_route_unavailable: bool = False,
        allow_immediate: bool = True,
        commit_attempt: bool = True,
        recipient_ineligible_reason: str | None = None,
    ) -> NotificationEligibility:
        if handoff.acked:
            in_flight_rows = cur.execute(
                """
                SELECT attempt_id, board_id, tenant_id, task_id, manual_run_id,
                       handoff_id, attempt_number, attempt_kind, status, admitted_at
                FROM sender_retry_attempts
                WHERE handoff_id = ? AND status = 'in_flight'
                ORDER BY attempt_number ASC
                """,
                (handoff.handoff_id,),
            ).fetchall()
            for att in in_flight_rows:
                self._reconcile_in_flight_attempt_in_cursor(
                    cur, att=att, now=now
                )
            return NotificationEligibility(
                eligible=False,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason="acked",
            )
        if task_row["hold_reason"]:
            return NotificationEligibility(
                eligible=False,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason="hold",
            )
        if (
            task_row["current_manual_run_id"] != handoff.manual_run_id
            or ctx_run_id != task_row["current_manual_run_id"]
        ):
            return NotificationEligibility(
                eligible=False,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason="stale_run",
            )

        handoff_scope = Scope(
            board_id=handoff.board_id,
            tenant_id=handoff.tenant_id,
            task_id=handoff.task_id,
            manual_run_id=handoff.manual_run_id,
        )
        if (
            task_row["owner_id"] != handoff.sender_id
            or ctx_principal_id != task_row["owner_id"]
            or self._is_registered_persona(cur, handoff_scope, handoff.sender_id)
        ):
            return NotificationEligibility(
                eligible=False,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason="owner_mismatch",
            )
        if (
            handoff.recipient_id == task_row["owner_id"]
            or handoff.recipient_id == handoff.sender_id
            or self._is_registered_persona(cur, handoff_scope, handoff.recipient_id)
        ):
            return NotificationEligibility(
                eligible=False,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason="recipient_ineligible",
            )

        if not commit_attempt:
            return NotificationEligibility(
                eligible=True,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason="deferred_to_recipient",
            )

        attempts = cur.execute(
            """
            SELECT attempt_id, board_id, tenant_id, task_id, manual_run_id,
                   handoff_id, attempt_number, attempt_kind, status, admitted_at
            FROM sender_retry_attempts
            WHERE handoff_id = ?
            ORDER BY attempt_number ASC
            """,
            (handoff.handoff_id,),
        ).fetchall()

        for att in attempts:
            att_status = att["status"]
            if att_status == "in_flight":
                att_status = self._reconcile_in_flight_attempt_in_cursor(
                    cur, att=att, now=now
                )
            elif att_status == "failed":
                prod_row = cur.execute(
                    """
                    SELECT outcome, proven_non_send, recorded_at, outcome_detail
                    FROM sender_attempt_outcomes
                    WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                      AND manual_run_id = ? AND handoff_id = ?
                      AND attempt_id = ? AND attempt_number = ?
                    """,
                    (
                        att["board_id"],
                        att["tenant_id"],
                        att["task_id"],
                        att["manual_run_id"],
                        att["handoff_id"],
                        att["attempt_id"],
                        att["attempt_number"],
                    ),
                ).fetchone()
                if (
                    prod_row is None
                    or self._effective_producer_outcome(prod_row) != "failed"
                ):
                    if prod_row is not None:
                        resolved_at = (
                            prod_row["recorded_at"]
                            if prod_row["recorded_at"] is not None
                            else now
                        )
                        cur.execute(
                            """
                            UPDATE sender_retry_attempts
                            SET status = 'unknown', resolved_at = ?, outcome_detail = ?
                            WHERE attempt_id = ? AND status = 'failed'
                            """,
                            (
                                resolved_at,
                                prod_row["outcome_detail"] or "",
                                att["attempt_id"],
                            ),
                        )
                    else:
                        cur.execute(
                            """
                            UPDATE sender_retry_attempts
                            SET status = 'unknown',
                                resolved_at = COALESCE(resolved_at, ?),
                                outcome_detail = COALESCE(NULLIF(outcome_detail, ''), 'unproven_non_send')
                            WHERE attempt_id = ? AND status = 'failed'
                            """,
                            (
                                now,
                                att["attempt_id"],
                            ),
                        )
                    att_status = "unknown"
            if att_status == "in_flight":
                return NotificationEligibility(
                    eligible=False,
                    admitted=False,
                    attempt_id=None,
                    attempt_number=None,
                    attempt_kind=None,
                    admitted_at=None,
                    reason="in_flight",
                )
            if att_status == "unknown":
                return NotificationEligibility(
                    eligible=False,
                    admitted=False,
                    attempt_id=None,
                    attempt_number=None,
                    attempt_kind=None,
                    admitted_at=None,
                    reason="unresolved_unknown",
                )

        next_number = len(attempts) + 1
        kind = "immediate" if (next_number == 1 and allow_immediate) else "reminder"
        reminder_count = sum(
            1 for att in attempts if att["attempt_kind"] == "reminder"
        )
        if len(attempts) >= MAX_TOTAL_ATTEMPTS or (
            kind == "reminder" and reminder_count >= MAX_REMINDERS
        ):
            return NotificationEligibility(
                eligible=False,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason="attempt_cap",
            )

        if attempts:
            last_admitted_at = attempts[-1]["admitted_at"]
            if now - last_admitted_at < REMINDER_COOLDOWN_SECONDS:
                return NotificationEligibility(
                    eligible=False,
                    admitted=False,
                    attempt_id=None,
                    attempt_number=None,
                    attempt_kind=None,
                    admitted_at=None,
                    reason="cooldown",
                )
        if recipient_ineligible_reason is not None:
            return NotificationEligibility(
                eligible=False,
                admitted=False,
                attempt_id=None,
                attempt_number=None,
                attempt_kind=None,
                admitted_at=None,
                reason=recipient_ineligible_reason,
            )
        if not attempts and not allow_immediate:
            if now - handoff.created_at < REMINDER_COOLDOWN_SECONDS:
                return NotificationEligibility(
                    eligible=False,
                    admitted=False,
                    attempt_id=None,
                    attempt_number=None,
                    attempt_kind=None,
                    admitted_at=None,
                    reason="cooldown",
                )
        if immediate_route_unavailable is True and next_number == 1 and kind == "immediate":
            cur.execute(
                """
                INSERT INTO sender_retry_attempts (
                    board_id, tenant_id, task_id, manual_run_id, handoff_id,
                    attempt_number, attempt_kind, status, admitted_at,
                    resolved_at, outcome_detail
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'failed', ?, ?, ?)
                """,
                (
                    handoff.board_id,
                    handoff.tenant_id,
                    handoff.task_id,
                    handoff.manual_run_id,
                    handoff.handoff_id,
                    next_number,
                    kind,
                    now,
                    now,
                    _IMMEDIATE_ROUTE_UNAVAILABLE_DETAIL,
                ),
            )
            attempt_id = int(cur.lastrowid)
            cur.execute(
                """
                INSERT OR IGNORE INTO sender_attempt_outcomes (
                    board_id, tenant_id, task_id, manual_run_id, handoff_id,
                    attempt_id, attempt_number, outcome, proven_non_send,
                    recorded_at, outcome_detail
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'failed', 1, ?, ?)
                """,
                (
                    handoff.board_id,
                    handoff.tenant_id,
                    handoff.task_id,
                    handoff.manual_run_id,
                    handoff.handoff_id,
                    attempt_id,
                    next_number,
                    now,
                    _IMMEDIATE_ROUTE_UNAVAILABLE_DETAIL,
                ),
            )
        else:
            cur.execute(
                """
                INSERT INTO sender_retry_attempts (
                    board_id, tenant_id, task_id, manual_run_id, handoff_id,
                    attempt_number, attempt_kind, status, admitted_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'in_flight', ?)
                """,
                (
                    handoff.board_id,
                    handoff.tenant_id,
                    handoff.task_id,
                    handoff.manual_run_id,
                    handoff.handoff_id,
                    next_number,
                    kind,
                    now,
                ),
            )
            attempt_id = int(cur.lastrowid)
        return NotificationEligibility(
            eligible=True,
            admitted=True,
            attempt_id=attempt_id,
            attempt_number=next_number,
            attempt_kind=kind,
            admitted_at=now,
            reason="immediate_admitted" if kind == "immediate" else "reminder_admitted",
        )

    _effective_producer_outcome = staticmethod(_effective_producer_outcome)

    def _reconcile_in_flight_attempt_in_cursor(
        self,
        cur: sqlite3.Cursor,
        *,
        att: sqlite3.Row,
        now: int,
    ) -> str:
        """Reconcile an in_flight attempt solely from an exact attempt-bound producer outcome."""
        outcome_row = cur.execute(
            """
            SELECT outcome, proven_non_send, recorded_at, outcome_detail
            FROM sender_attempt_outcomes
            WHERE board_id = ? AND tenant_id = ? AND task_id = ?
              AND manual_run_id = ? AND handoff_id = ?
              AND attempt_id = ? AND attempt_number = ?
            """,
            (
                att["board_id"],
                att["tenant_id"],
                att["task_id"],
                att["manual_run_id"],
                att["handoff_id"],
                att["attempt_id"],
                att["attempt_number"],
            ),
        ).fetchone()
        if outcome_row is None:
            return "in_flight"
        resolved_status = self._effective_producer_outcome(outcome_row)
        resolved_at = outcome_row["recorded_at"] if outcome_row["recorded_at"] is not None else now
        cur.execute(
            """
            UPDATE sender_retry_attempts
            SET status = ?, resolved_at = ?, outcome_detail = ?
            WHERE attempt_id = ? AND status = 'in_flight'
            """,
            (
                resolved_status,
                resolved_at,
                outcome_row["outcome_detail"] or "",
                att["attempt_id"],
            ),
        )
        return resolved_status

    def create_handoff(
        self,
        ctx: PrincipalContext,
        payload: HandoffPayload | Mapping[str, object],
    ) -> HandoffResult:
        return self._create_handoff(ctx, payload, immediate_route_unavailable=False)

    def _create_handoff_immediate_route_unavailable(
        self,
        ctx: PrincipalContext,
        payload: HandoffPayload | Mapping[str, object],
        *,
        before_write: Callable[[sqlite3.Cursor], None] | None = None,
    ) -> HandoffResult:
        return self._create_handoff(
            ctx,
            payload,
            immediate_route_unavailable=True,
            before_write=before_write,
        )

    def _create_handoff(
        self,
        ctx: PrincipalContext,
        payload: HandoffPayload | Mapping[str, object],
        *,
        immediate_route_unavailable: bool = False,
        defer_immediate_attempt: bool = False,
        before_write: Callable[[sqlite3.Cursor], None] | None = None,
    ) -> HandoffResult:
        # Validate context and input safety BEFORE any replay or DB lookup.
        _validate_context(ctx)
        hp = _coerce_handoff_payload(payload)
        scope = ctx.scope

        payload_digest = _compute_payload_digest(hp)
        handoff_id = _compute_handoff_id(scope, ctx.principal_id, hp.request_id)
        now = self._clock.now()

        replayed = False
        committed_comment_id: int | None = None

        # Transaction 1: revalidate owner & scope under serialization & commit shared truth.
        with self._store.transaction(write=True) as cur:
            if before_write is not None:
                before_write(cur)
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("sender cannot be a registered persona")
            if self._is_registered_persona(cur, scope, hp.recipient_id):
                raise ValidationError("recipient cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError("only current task owner may create handoff")
            if hp.recipient_id == ctx.principal_id or hp.recipient_id == task["owner_id"]:
                raise AuthorizationError("cannot hand off to self or current owner")

            history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            existing = history.get(handoff_id)
            if existing is not None:
                if existing.payload_digest != payload_digest:
                    raise IdempotencyConflictError(
                        f"conflicting payload for existing request_id={hp.request_id}"
                    )
                replayed = True
                committed_comment_id = existing.comment_id
            else:
                comment_record = {
                    "artifacts": list(hp.artifacts),
                    "board_id": scope.board_id,
                    "completed": hp.completed,
                    "handoff_id": handoff_id,
                    "manual_run_id": scope.manual_run_id,
                    "next_action": hp.next_action,
                    "recipient_id": hp.recipient_id,
                    "remaining": hp.remaining,
                    "report_kind": hp.report_kind,
                    "request_id": hp.request_id,
                    "sender_id": ctx.principal_id,
                    "server_time": now,
                    "summary": hp.summary,
                    "task_id": scope.task_id,
                    "tenant_id": scope.tenant_id,
                    "type": "handoff.created",
                    "v": PROTOCOL_VERSION,
                }
                body, comment_digest = _format_canonical_comment(comment_record)
                cur.execute(
                    """
                    INSERT INTO comments (
                        board_id, tenant_id, task_id, manual_run_id,
                        author_id, body, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        scope.board_id,
                        scope.tenant_id,
                        scope.task_id,
                        scope.manual_run_id,
                        ctx.principal_id,
                        body,
                        now,
                    ),
                )
                committed_comment_id = int(cur.lastrowid)
                cur.execute(
                    """
                    INSERT INTO handoff_events (
                        comment_id, board_id, tenant_id, task_id, manual_run_id,
                        handoff_id, event_type, actor_id, comment_digest,
                        payload_digest, request_id, origin_comment_id, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 'handoff.created', ?, ?, ?, ?, NULL, ?)
                    """,
                    (
                        committed_comment_id,
                        scope.board_id,
                        scope.tenant_id,
                        scope.task_id,
                        scope.manual_run_id,
                        handoff_id,
                        ctx.principal_id,
                        comment_digest,
                        payload_digest,
                        hp.request_id,
                        now,
                    ),
                )

        # Transaction 2: verify committed state afresh before exposing notification eligibility.
        with self._store.transaction(write=not replayed and not defer_immediate_attempt) as cur:
            fresh_history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            verified = fresh_history.get(handoff_id)
            if (
                verified is None
                or verified.comment_id != committed_comment_id
                or verified.payload_digest != payload_digest
            ):
                raise ConsistencyError("post-commit handoff verification failed")

            if replayed:
                notification = NotificationEligibility(
                    eligible=False,
                    admitted=False,
                    attempt_id=None,
                    attempt_number=None,
                    attempt_kind=None,
                    admitted_at=None,
                    reason="idempotent_replay",
                )
            else:
                fresh_task = self._load_task_row(
                    cur,
                    board_id=scope.board_id,
                    tenant_id=scope.tenant_id,
                    task_id=scope.task_id,
                )
                notification = self._admit_attempt_in_cursor(
                    cur,
                    task_row=fresh_task,
                    handoff=verified,
                    ctx_principal_id=ctx.principal_id,
                    ctx_run_id=scope.manual_run_id,
                    now=now,
                    immediate_route_unavailable=immediate_route_unavailable,
                    commit_attempt=not defer_immediate_attempt,
                )

        return HandoffResult(
            persisted=True,
            replayed=replayed,
            handoff_id=verified.handoff_id,
            comment_id=verified.comment_id,
            acked=verified.acked,
            notification=notification,
        )

    def ack_handoff(
        self,
        ctx: PrincipalContext,
        *,
        handoff_id: str,
        origin_comment_id: int,
        extra: Mapping[str, object] | None = None,
    ) -> AckReceipt:
        return self._ack_handoff(
            ctx,
            handoff_id=handoff_id,
            origin_comment_id=_require_strict_pos_int(
                origin_comment_id, "origin_comment_id"
            ),
            extra=extra,
        )

    def _ack_handoff(
        self,
        ctx: PrincipalContext,
        *,
        handoff_id: str,
        origin_comment_id: int | None,
        extra: Mapping[str, object] | None = None,
        before_write: Callable[[sqlite3.Cursor], None] | None = None,
    ) -> AckReceipt:
        # Validate context and input safety BEFORE replay or DB lookup.
        _validate_context(ctx)
        if extra is not None:
            for key in extra:
                if key in FORBIDDEN_OVERRIDE_KEYS:
                    raise IdentityOverrideError(f"forbidden override field in ACK: {key}")
                raise ValidationError(f"unexpected field in ACK: {key}")

        hid = _validate_identifier(handoff_id, "handoff_id")
        orig_cid = (
            None
            if origin_comment_id is None
            else _require_strict_pos_int(origin_comment_id, "origin_comment_id")
        )
        scope = ctx.scope
        now = self._clock.now()

        with self._store.transaction(write=True) as cur:
            if before_write is not None:
                before_write(cur)
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("ACK actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")

            history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            target = history.get(hid)
            if target is None:
                raise HandoffNotFoundError(f"handoff not found: {hid}")
            if (
                target.manual_run_id != scope.manual_run_id
                or target.manual_run_id != task["current_manual_run_id"]
            ):
                raise StaleRunError("handoff belongs to a different manual run")
            if ctx.principal_id != target.recipient_id:
                raise RecipientMismatchError(
                    f"ACK restricted to designated recipient, got {ctx.principal_id}",
                    code="recipient_mismatch",
                )
            if self._is_registered_persona(cur, scope, target.sender_id):
                raise ValidationError("handoff sender is a registered persona")
            if task["owner_id"] != target.sender_id:
                raise AuthorizationError("handoff sender is no longer current task owner")
            if (
                target.recipient_id == task["owner_id"]
                or target.recipient_id == target.sender_id
            ):
                raise AuthorizationError(
                    "recipient cannot be current task owner or sender"
                )
            if orig_cid is not None and orig_cid != target.comment_id:
                raise CommentReferenceError(
                    f"origin_comment_id {orig_cid} does not match original comment_id"
                )

            if target.acked and target.ack_receipt is not None:
                return target.ack_receipt

            ack_record = {
                "actor_id": ctx.principal_id,
                "board_id": scope.board_id,
                "handoff_id": hid,
                "manual_run_id": target.manual_run_id,
                "origin_comment_id": target.comment_id,
                "server_time": now,
                "task_id": scope.task_id,
                "tenant_id": scope.tenant_id,
                "type": "handoff.acked",
                "v": PROTOCOL_VERSION,
            }
            body, comment_digest = _format_canonical_comment(ack_record)
            cur.execute(
                """
                INSERT INTO comments (
                    board_id, tenant_id, task_id, manual_run_id,
                    author_id, body, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    scope.board_id,
                    scope.tenant_id,
                    scope.task_id,
                    target.manual_run_id,
                    ctx.principal_id,
                    body,
                    now,
                ),
            )
            ack_comment_id = int(cur.lastrowid)
            cur.execute(
                """
                INSERT INTO handoff_events (
                    comment_id, board_id, tenant_id, task_id, manual_run_id,
                    handoff_id, event_type, actor_id, comment_digest,
                    payload_digest, request_id, origin_comment_id, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'handoff.acked', ?, ?, ?, NULL, ?, ?)
                """,
                (
                    ack_comment_id,
                    scope.board_id,
                    scope.tenant_id,
                    scope.task_id,
                    target.manual_run_id,
                    hid,
                    ctx.principal_id,
                    comment_digest,
                    target.payload_digest,
                    target.comment_id,
                    now,
                ),
            )
            ack_event_id = int(cur.lastrowid)

        return AckReceipt(
            handoff_id=hid,
            origin_comment_id=target.comment_id,
            ack_comment_id=ack_comment_id,
            ack_event_id=ack_event_id,
            acked_by=ctx.principal_id,
            acked_at=now,
            manual_run_id=target.manual_run_id,
            acked=True,
        )

    def admit_reminder(
        self, ctx: PrincipalContext, handoff_id: str
    ) -> NotificationEligibility:
        _validate_context(ctx)
        hid = _validate_identifier(handoff_id, "handoff_id")
        scope = ctx.scope
        now = self._clock.now()

        with self._store.transaction(write=True) as cur:
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("retry actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError("only current task owner may admit retries")
            history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            target = history.get(hid)
            if target is None:
                raise HandoffNotFoundError(f"handoff not found: {hid}")
            if target.sender_id != ctx.principal_id:
                raise AuthorizationError("only original sender may admit retries")
            return self._admit_attempt_in_cursor(
                cur,
                task_row=task,
                handoff=target,
                ctx_principal_id=ctx.principal_id,
                ctx_run_id=scope.manual_run_id,
                now=now,
            )

    def scan_reminders(self, ctx: PrincipalContext) -> ScanResult:
        _validate_context(ctx)
        scope = ctx.scope
        now = self._clock.now()

        with self._store.transaction(write=True) as cur:
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("scanner actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError("only current task owner may scan reminders")
            if self._reminder_recipient is None:
                scan_row = cur.execute(
                    """
                    SELECT last_scan_at FROM sender_scan_state
                    WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                    """,
                    (scope.board_id, scope.tenant_id, scope.task_id),
                ).fetchone()
                if scan_row is not None:
                    last_scan_at = scan_row["last_scan_at"]
                    if now - last_scan_at < SCAN_INTERVAL_SECONDS:
                        return ScanResult(
                            scanned=False,
                            scanned_at=now,
                            skipped_reason="scan_interval",
                            next_scan_at=last_scan_at + SCAN_INTERVAL_SECONDS,
                            admitted=(),
                            decisions={},
                        )

                cur.execute(
                    """
                    INSERT INTO sender_scan_state (board_id, tenant_id, task_id, last_scan_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(board_id, tenant_id, task_id)
                    DO UPDATE SET last_scan_at = excluded.last_scan_at
                    """,
                    (scope.board_id, scope.tenant_id, scope.task_id, now),
                )

            history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            admitted: list[NotificationEligibility] = []
            decisions: dict[str, NotificationEligibility] = {}
            for hid, handoff in history.items():
                if handoff.sender_id != ctx.principal_id:
                    continue
                if (
                    self._reminder_recipient is not None
                    and handoff.recipient_id != self._reminder_recipient
                ):
                    continue
                ineligible_reason: str | None = None
                if self._recipient_eligibility is not None:
                    try:
                        raw_reason = self._recipient_eligibility(handoff)
                    except Exception:
                        raw_reason = "recipient_eligibility_error"
                    if raw_reason is not None:
                        ineligible_reason = (
                            raw_reason
                            if type(raw_reason) is str and raw_reason.strip()
                            else "recipient_binding_missing"
                        )
                allow_imm = (
                    False
                    if ineligible_reason is not None
                    else (
                        True
                        if self._allow_immediate is None
                        else bool(self._allow_immediate(handoff))
                    )
                )
                decision = self._admit_attempt_in_cursor(
                    cur,
                    task_row=task,
                    handoff=handoff,
                    ctx_principal_id=ctx.principal_id,
                    ctx_run_id=scope.manual_run_id,
                    now=now,
                    allow_immediate=allow_imm,
                    recipient_ineligible_reason=ineligible_reason,
                )
                decisions[hid] = decision
                if decision.admitted:
                    admitted.append(decision)

        return ScanResult(
            scanned=True,
            scanned_at=now,
            skipped_reason=None,
            next_scan_at=now + SCAN_INTERVAL_SECONDS,
            admitted=tuple(admitted),
            decisions=decisions,
        )

    def record_attempt_result(
        self,
        ctx: PrincipalContext,
        *,
        handoff_id: str,
        attempt_id: int,
        outcome: str,
        detail: str = "",
        attempt_number: int | None = None,
    ) -> AttemptResultRecord:
        _validate_context(ctx)
        hid = _validate_identifier(handoff_id, "handoff_id")
        aid = _require_strict_pos_int(attempt_id, "attempt_id")
        if attempt_number is not None:
            _require_strict_pos_int(attempt_number, "attempt_number")
        if type(outcome) is not str or outcome not in ATTEMPT_OUTCOMES:
            raise ValidationError(f"invalid attempt outcome: {outcome!r}")
        safe_detail = _validate_safe_text(
            detail, "detail", max_len=MAX_SUMMARY_LEN, allow_empty=True
        )
        scope = ctx.scope
        now = self._clock.now()

        conflict_error: str | None = None
        result: AttemptResultRecord | None = None
        with self._store.transaction(write=True) as cur:
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("attempt actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError("only current task owner may record attempt outcomes")
            history = self._replay_in_cursor(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            target = history.get(hid)
            if target is None:
                raise HandoffNotFoundError(f"handoff not found: {hid}")
            if target.sender_id != ctx.principal_id:
                raise AuthorizationError("only original sender may record attempt outcomes")
            if target.manual_run_id != scope.manual_run_id:
                raise StaleRunError("handoff belongs to a different manual run")

            row = cur.execute(
                """
                SELECT attempt_id, board_id, tenant_id, task_id, manual_run_id,
                       attempt_number, status
                FROM sender_retry_attempts
                WHERE attempt_id = ? AND handoff_id = ?
                """,
                (aid, hid),
            ).fetchone()
            if row is None:
                raise ValidationError(f"unknown attempt_id={aid} for handoff={hid}")
            if (
                row["board_id"] != scope.board_id
                or row["tenant_id"] != scope.tenant_id
                or row["task_id"] != scope.task_id
            ):
                raise ScopeMismatchError("attempt scope mismatch")
            if row["manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("attempt belongs to a different manual run")
            if attempt_number is not None and row["attempt_number"] != attempt_number:
                raise ValidationError(
                    f"attempt_number mismatch for attempt_id={aid}: expected {row['attempt_number']}, got {attempt_number}"
                )

            if row["status"] != "in_flight":
                return AttemptResultRecord(
                    attempt_id=aid,
                    handoff_id=hid,
                    applied=False,
                    stale=True,
                    status=row["status"],
                    acked=target.acked,
                    reopened=False,
                    reason="already_resolved",
                )

            prod_row = cur.execute(
                """
                SELECT outcome, proven_non_send, recorded_at, outcome_detail
                FROM sender_attempt_outcomes
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                  AND manual_run_id = ? AND handoff_id = ?
                  AND attempt_id = ? AND attempt_number = ?
                """,
                (
                    scope.board_id,
                    scope.tenant_id,
                    scope.task_id,
                    scope.manual_run_id,
                    hid,
                    aid,
                    row["attempt_number"],
                ),
            ).fetchone()
            effective_outcome = outcome
            if prod_row is not None:
                persisted_effective = self._effective_producer_outcome(prod_row)
                if persisted_effective != outcome:
                    conflict_detail = (
                        f"conflict:{persisted_effective}_vs_{outcome}"[:MAX_SUMMARY_LEN]
                    )
                    cur.execute(
                        """
                        UPDATE sender_attempt_outcomes
                        SET outcome = 'unknown',
                            proven_non_send = 0,
                            recorded_at = ?,
                            outcome_detail = ?
                        WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                          AND manual_run_id = ? AND handoff_id = ?
                          AND attempt_id = ? AND attempt_number = ?
                        """,
                        (
                            now,
                            conflict_detail,
                            scope.board_id,
                            scope.tenant_id,
                            scope.task_id,
                            scope.manual_run_id,
                            hid,
                            aid,
                            row["attempt_number"],
                        ),
                    )
                    cur.execute(
                        """
                        UPDATE sender_retry_attempts
                        SET status = 'unknown', resolved_at = ?, outcome_detail = ?
                        WHERE attempt_id = ?
                        """,
                        (now, conflict_detail, aid),
                    )
                    conflict_error = (
                        f"attempt outcome {outcome!r} conflicts with persisted producer outcome {persisted_effective!r}"
                    )
                else:
                    effective_outcome = persisted_effective
            elif effective_outcome == "failed":
                pre_send = getattr(self._local, "pre_send_non_send", None)
                pre_send_matches = (
                    pre_send is not None
                    and pre_send[:6]
                    == (
                        scope.board_id,
                        scope.tenant_id,
                        scope.task_id,
                        scope.manual_run_id,
                        hid,
                        aid,
                    )
                    and (pre_send[6] is None or pre_send[6] == row["attempt_number"])
                    and pre_send[7] == safe_detail
                )
                if pre_send_matches:
                    self._local.pre_send_non_send = None
                    cur.execute(
                        """
                        INSERT OR IGNORE INTO sender_attempt_outcomes (
                            board_id, tenant_id, task_id, manual_run_id, handoff_id,
                            attempt_id, attempt_number, outcome, proven_non_send,
                            recorded_at, outcome_detail
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'failed', 1, ?, ?)
                        """,
                        (
                            scope.board_id,
                            scope.tenant_id,
                            scope.task_id,
                            scope.manual_run_id,
                            hid,
                            aid,
                            row["attempt_number"],
                            now,
                            safe_detail,
                        ),
                    )
                else:
                    # Never infer proven non-send from a bare failed settlement.
                    effective_outcome = "unknown"
            else:
                cur.execute(
                    """
                    INSERT OR IGNORE INTO sender_attempt_outcomes (
                        board_id, tenant_id, task_id, manual_run_id, handoff_id,
                        attempt_id, attempt_number, outcome, proven_non_send,
                        recorded_at, outcome_detail
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        scope.board_id,
                        scope.tenant_id,
                        scope.task_id,
                        scope.manual_run_id,
                        hid,
                        aid,
                        row["attempt_number"],
                        effective_outcome,
                        0,
                        now,
                        safe_detail,
                    ),
                )

            if conflict_error is None:
                cur.execute(
                    """
                    UPDATE sender_retry_attempts
                    SET status = ?, resolved_at = ?, outcome_detail = ?
                    WHERE attempt_id = ?
                    """,
                    (effective_outcome, now, safe_detail, aid),
                )
                result = AttemptResultRecord(
                    attempt_id=aid,
                    handoff_id=hid,
                    applied=True,
                    stale=target.acked,
                    status=effective_outcome,
                    acked=target.acked,
                    reopened=False,
                    reason="recorded_after_ack" if target.acked else "recorded",
                )

        if conflict_error is not None:
            raise ConsistencyError(conflict_error)
        assert result is not None
        return result

    def record_progress(
        self,
        ctx: PrincipalContext,
        *,
        evidence: str | Mapping[str, object],
    ) -> ProgressResult:
        return self._record_progress(ctx, evidence=evidence)

    def _record_progress(
        self,
        ctx: PrincipalContext,
        *,
        evidence: str | Mapping[str, object],
        before_write: Callable[[sqlite3.Cursor], None] | None = None,
    ) -> ProgressResult:
        _validate_context(ctx)
        digest = _validate_evidence(evidence)
        dedup_key = _compute_progress_dedup_key(ctx.principal_id, digest)
        scope = ctx.scope
        now = self._clock.now()

        with self._store.transaction(write=True) as cur:
            if before_write is not None:
                before_write(cur)
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("progress actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError("only current task owner may record progress")

            dup = cur.execute(
                """
                SELECT 1 FROM task_progress_evidence
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                  AND manual_run_id = ? AND evidence_digest = ?
                """,
                (scope.board_id, scope.tenant_id, scope.task_id, scope.manual_run_id, dedup_key),
            ).fetchone()
            if dup is not None:
                return ProgressResult(
                    advanced=False,
                    duplicate=True,
                    progress_seq=task["progress_seq"],
                    last_progress_at=task["last_progress_at"],
                    evidence_digest=digest,
                )

            cur.execute(
                """
                INSERT INTO task_progress_evidence (
                    board_id, tenant_id, task_id, manual_run_id,
                    evidence_digest, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    scope.board_id,
                    scope.tenant_id,
                    scope.task_id,
                    scope.manual_run_id,
                    dedup_key,
                    now,
                ),
            )
            new_seq = task["progress_seq"] + 1
            cur.execute(
                """
                UPDATE task_state
                SET progress_seq = ?, last_progress_at = ?
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                """,
                (new_seq, now, scope.board_id, scope.tenant_id, scope.task_id),
            )
            return ProgressResult(
                advanced=True,
                duplicate=False,
                progress_seq=new_seq,
                last_progress_at=now,
                evidence_digest=digest,
            )

    def inspect_task_for_heartbeat(
        self,
        ctx: PrincipalContext,
        *,
        summary: str,
    ) -> SyntheticInspection:
        _validate_context(ctx)
        safe_summary = _validate_safe_text(summary, "summary", max_len=MAX_SUMMARY_LEN)
        scope = ctx.scope
        now = self._clock.now()

        with self._store.transaction(write=False) as cur:
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("inspection actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError(
                    "only current task owner may inspect task for manual heartbeat"
                )
            inspection = SyntheticInspection(
                inspector_id=ctx.principal_id,
                scope=scope,
                inspected_at=now,
                summary=safe_summary,
                task_status=task["status"],
                progress_seq=task["progress_seq"],
            )
            self._record_issued_inspection(inspection)
            return inspection

    @staticmethod
    def _validate_heartbeat_inspection(
        ctx: PrincipalContext,
        inspection: object,
        *,
        now: int,
    ) -> SyntheticInspection:
        if not isinstance(inspection, SyntheticInspection):
            raise ValidationError(
                "explicit synthetic inspection is required before manual heartbeat"
            )
        _validate_principal_token(inspection.inspector_id, "inspector_id")
        _validate_scope(inspection.scope)
        _validate_safe_text(
            inspection.summary, "inspection.summary", max_len=MAX_SUMMARY_LEN
        )
        _require_strict_nonneg_int(inspection.inspected_at, "inspected_at")
        _validate_identifier(inspection.task_status, "task_status")
        _require_strict_nonneg_int(inspection.progress_seq, "progress_seq")
        scope = ctx.scope
        if inspection.inspector_id != ctx.principal_id:
            raise AuthorizationError("inspection actor does not match heartbeat actor")
        if (
            inspection.scope.board_id != scope.board_id
            or inspection.scope.tenant_id != scope.tenant_id
            or inspection.scope.task_id != scope.task_id
        ):
            raise ScopeMismatchError("inspection scope does not match heartbeat scope")
        if inspection.scope.manual_run_id != scope.manual_run_id:
            raise StaleRunError("inspection manual_run_id does not match heartbeat scope")
        if inspection.inspected_at > now:
            raise ValidationError("inspection timestamp cannot be in the future")
        return inspection

    def record_manual_heartbeat(
        self,
        ctx: PrincipalContext,
        *,
        inspection: SyntheticInspection | None = None,
        note: str = "alive",
    ) -> HeartbeatResult:
        return self._record_manual_heartbeat(
            ctx,
            inspection=inspection,
            note=note,
        )

    def _record_manual_heartbeat(
        self,
        ctx: PrincipalContext,
        *,
        inspection: SyntheticInspection | None = None,
        inspection_resolver: Callable[[], SyntheticInspection | None] | None = None,
        note: str = "alive",
        before_write: Callable[[sqlite3.Cursor], None] | None = None,
    ) -> HeartbeatResult:
        _validate_context(ctx)
        scope = ctx.scope
        now: int | None = None
        validated_inspection: SyntheticInspection | None = None
        if inspection_resolver is None:
            now = self._clock.now()
            validated_inspection = self._validate_heartbeat_inspection(
                ctx, inspection, now=now
            )
        _validate_safe_text(note, "note", max_len=256)

        with self._store.transaction(write=True) as cur:
            if before_write is not None:
                before_write(cur)
            task = self._load_task_row(
                cur,
                board_id=scope.board_id,
                tenant_id=scope.tenant_id,
                task_id=scope.task_id,
            )
            if self._is_registered_persona(cur, scope, ctx.principal_id):
                raise ValidationError("heartbeat actor cannot be a registered persona")
            if task["current_manual_run_id"] != scope.manual_run_id:
                raise StaleRunError("manual_run_id does not match current task run")
            if task["owner_id"] != ctx.principal_id:
                raise AuthorizationError("only current task owner may record manual heartbeat")
            if inspection_resolver is not None:
                resolved_inspection = inspection_resolver()
                now = self._clock.now()
                validated_inspection = self._validate_heartbeat_inspection(
                    ctx, resolved_inspection, now=now
                )
            assert validated_inspection is not None
            assert now is not None
            if not self._has_issued_inspection(
                validated_inspection, actor_id=ctx.principal_id, scope=scope
            ):
                raise ValidationError(
                    "manual heartbeat requires a synthetic inspection issued by this service for this actor and scope"
                )
            if (
                validated_inspection.progress_seq != task["progress_seq"]
                or validated_inspection.task_status != task["status"]
            ):
                raise ValidationError(
                    "stale synthetic inspection does not match current task state"
                )

            new_count = task["manual_heartbeat_count"] + 1
            cur.execute(
                """
                UPDATE task_state
                SET last_manual_heartbeat_at = ?, manual_heartbeat_count = ?
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                """,
                (now, new_count, scope.board_id, scope.tenant_id, scope.task_id),
            )
            return HeartbeatResult(
                recorded=True,
                recorded_at=now,
                heartbeat_count=new_count,
                progress_seq=task["progress_seq"],
                last_progress_at=task["last_progress_at"],
                advances_progress=False,
                implies_ack=False,
                inspected_at=validated_inspection.inspected_at,
            )
