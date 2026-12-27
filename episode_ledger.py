"""Offline durable episode deduplication ledger for manual-run watchdog.

Implements profile-local SQLite persistence over a caller-owned connection:
- Never mutates connection settings (`row_factory`, `isolation_level`) or assumes WAL.
- Enforces one active scanner per shard with generation fencing and quiesce+reconcile handoff.
- Uses transactional CAS reservation with expiring pre-send lease, fresh-decision revalidation,
  and durable `sending` commit with a unique nonce before any possible I/O (no transaction across I/O).
- Preserves accepted, manually suppressed, and all unresolved dedup identities permanently across
  elapsed time, maintenance, and restarts (no age-only deletion/rearming).
- Fails closed on unavailable, locked, read-only, uncommitted, or inconsistent ledger state.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import math
import secrets
import sqlite3
from typing import Any, Iterator, Optional

if __package__:
    from .card_predicate import CardDecision, EpisodeIdentity
else:
    from card_predicate import CardDecision, EpisodeIdentity


SCHEMA_VERSION = 1
DEFAULT_SCAN_INTERVAL_SECONDS = 600
DEFAULT_INACTIVITY_THRESHOLD_SECONDS = 900
DEFAULT_PRE_SEND_LEASE_SECONDS = 60
DEFAULT_SCANNER_LEASE_SECONDS = 300
TRANSIENT_RETRY_BACKOFF_INTERVALS = (1, 2, 4)
UNRESOLVED_SURFACE_THRESHOLD_SCANS = 2

_REQUIRED_TABLES: frozenset[str] = frozenset({
    "ledger_meta",
    "ledger_control",
    "shards",
    "episodes",
})
_VALID_SHARD_STATES: frozenset[str] = frozenset({"active", "quiescing", "quiesced"})
_VALID_EPISODE_STATES: frozenset[str] = frozenset({
    "pending",
    "sending",
    "accepted",
    "retry_wait",
    "latched",
    "unknown",
    "deferred_disabled",
    "reconciled_suppressed",
})
_TERMINAL_DEDUP_STATES: frozenset[str] = frozenset({"accepted", "reconciled_suppressed"})
_UNRESOLVED_DIAGNOSTIC_STATES: frozenset[str] = frozenset({"unknown", "latched"})

_EPISODE_COLUMNS = (
    "episode_key, shard_id, board_identity, tenant, task_id, run_id, run_started_at, "
    "owner, last_novel_progress_comment_id, state, scanner_id, scanner_generation, "
    "reservation_token, reserved_at, pending_lease_expires_at, send_nonce, "
    "sending_committed_at, receipt_id, outcome_reason, retry_count, next_retry_at, "
    "backoff_intervals, unresolved_since_ts, last_stalled_scan_ts, "
    "stalled_scans_since_unresolved, reconciled_by, reconciled_note, resolved_at, updated_at"
)


class LedgerError(Exception):
    """Base fail-closed error for the durable episode ledger."""


class LedgerUnavailableError(LedgerError):
    """Raised when the injected SQLite connection or database is unavailable."""


class LedgerInconsistentError(LedgerError):
    """Raised when ledger state, schema, transaction state, or clock is inconsistent."""


@dataclass(frozen=True)
class ScannerLease:
    shard_id: str
    scanner_id: str
    generation: int
    lease_expires_at: float


@dataclass(frozen=True)
class ScannerAcquireResult:
    acquired: bool
    reason: str
    lease: Optional[ScannerLease] = None
    active_scanner_id: Optional[str] = None
    active_generation: Optional[int] = None


@dataclass(frozen=True)
class ShardReconcileResult:
    shard_id: str
    quiesced: bool
    reason: str
    discarded_pending_keys: tuple[str, ...] = ()
    orphaned_sending_marked_unknown: tuple[str, ...] = ()


@dataclass(frozen=True)
class Reservation:
    episode_key: str
    shard_id: str
    scanner_id: str
    generation: int
    reservation_token: str
    reserved_at: float
    lease_expires_at: float
    retry_count: int = 0


@dataclass(frozen=True)
class ReserveResult:
    reserved: bool
    status: str
    reservation: Optional[Reservation] = None
    next_retry_at: Optional[float] = None
    stalled_scans_since_unresolved: Optional[int] = None


@dataclass(frozen=True)
class SendTicket:
    episode_key: str
    shard_id: str
    scanner_id: str
    generation: int
    send_nonce: str
    committed_at: float
    retry_count: int = 0


@dataclass(frozen=True)
class CommitSendResult:
    committed: bool
    status: str
    ticket: Optional[SendTicket] = None


@dataclass(frozen=True)
class SendReceipt:
    send_nonce: Optional[str]
    receipt_id: Optional[str]
    malformed: bool = False


@dataclass(frozen=True)
class OutcomeResult:
    episode_key: str
    state: str
    reason: str
    retry_count: int = 0
    next_retry_at: Optional[float] = None
    backoff_intervals: Optional[int] = None


@dataclass(frozen=True)
class ReconcileEpisodeResult:
    reconciled: bool
    episode_key: str
    previous_state: Optional[str]
    new_state: Optional[str]
    reason: str


@dataclass(frozen=True)
class EpisodeRecord:
    episode_key: str
    shard_id: str
    board_identity: str
    tenant: Optional[str]
    task_id: str
    run_id: int
    run_started_at: int
    owner: str
    last_novel_progress_comment_id: int
    state: str
    scanner_id: Optional[str]
    scanner_generation: Optional[int]
    reservation_token: Optional[str]
    reserved_at: Optional[float]
    pending_lease_expires_at: Optional[float]
    send_nonce: Optional[str]
    sending_committed_at: Optional[float]
    receipt_id: Optional[str]
    outcome_reason: Optional[str]
    retry_count: int
    next_retry_at: Optional[float]
    backoff_intervals: Optional[int]
    unresolved_since_ts: Optional[float]
    last_stalled_scan_ts: Optional[float]
    stalled_scans_since_unresolved: int
    reconciled_by: Optional[str]
    reconciled_note: Optional[str]
    resolved_at: Optional[float]
    updated_at: float


@dataclass(frozen=True)
class UnresolvedEpisodeDiagnostic:
    episode_key: str
    shard_id: str
    board_identity: str
    tenant: Optional[str]
    task_id: str
    run_id: int
    run_started_at: int
    owner: str
    last_novel_progress_comment_id: int
    state: str
    reason: str
    send_nonce: Optional[str]
    retry_count: int
    unresolved_since_ts: float
    last_stalled_scan_ts: float
    stalled_scans_since_unresolved: int
    surfaced: bool


@dataclass(frozen=True)
class ShardDiagnostic:
    shard_id: str
    state: str
    scanner_id: Optional[str]
    generation: int
    lease_expires_at: float
    updated_at: float


@dataclass(frozen=True)
class LedgerDiagnostics:
    disabled: bool
    disabled_reason: Optional[str]
    disabled_at: Optional[float]
    shards: tuple[ShardDiagnostic, ...]
    all_unresolved: tuple[UnresolvedEpisodeDiagnostic, ...]
    surfaced_unresolved: tuple[UnresolvedEpisodeDiagnostic, ...]


@dataclass(frozen=True)
class PruneResult:
    pruned_count: int
    preserved_unresolved_count: int


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_positive_number(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise LedgerInconsistentError(f"{name} must be a positive finite number")
    try:
        numeric = float(value)
    except OverflowError as exc:
        raise LedgerInconsistentError(f"{name} overflows float") from exc
    if not math.isfinite(numeric) or numeric <= 0.0:
        raise LedgerInconsistentError(f"{name} must be a positive finite number")
    return numeric


def _validate_non_empty_str(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise LedgerInconsistentError(f"{name} must be a non-empty string")
    return value.strip()


def _validate_connection_ready(conn: Any) -> sqlite3.Connection:
    if not isinstance(conn, sqlite3.Connection):
        raise LedgerUnavailableError("Injected ledger connection must be a sqlite3.Connection")
    try:
        in_tx = conn.in_transaction
    except sqlite3.Error as exc:
        raise LedgerUnavailableError(f"SQLite connection unavailable: {exc}") from exc
    if in_tx:
        # Never piggyback on or implicitly commit an uncommitted caller transaction.
        raise LedgerInconsistentError("Caller has an uncommitted transaction open on ledger connection")
    return conn


def _classify_sqlite_error(exc: sqlite3.Error) -> LedgerError:
    if isinstance(exc, sqlite3.IntegrityError):
        return LedgerInconsistentError(f"Ledger integrity error: {exc}")
    if isinstance(exc, (sqlite3.OperationalError, sqlite3.ProgrammingError, sqlite3.InterfaceError)):
        msg = str(exc).lower()
        if "no such table" in msg or "no such column" in msg:
            return LedgerInconsistentError(f"Ledger schema missing or incompatible: {exc}")
        return LedgerUnavailableError(f"SQLite ledger unavailable: {exc}")
    if isinstance(exc, sqlite3.DatabaseError):
        return LedgerInconsistentError(f"Ledger database error: {exc}")
    return LedgerUnavailableError(f"SQLite ledger error: {exc}")


@contextmanager
def _write_transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Cursor]:
    """Run an explicit BEGIN IMMEDIATE transaction compatible with rollback journals and autocommit."""
    checked = _validate_connection_ready(conn)
    started = False
    try:
        checked.execute("BEGIN IMMEDIATE")
        started = True
        cur = checked.cursor()
        yield cur
        checked.execute("COMMIT")
        started = False
    except LedgerError:
        if started:
            try:
                if checked.in_transaction:
                    checked.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        raise
    except sqlite3.Error as exc:
        if started:
            try:
                if checked.in_transaction:
                    checked.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        raise _classify_sqlite_error(exc) from exc
    except Exception:
        if started:
            try:
                if checked.in_transaction:
                    checked.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        raise


@contextmanager
def _read_transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Cursor]:
    """Run an explicit read-only snapshot transaction that works on mode=ro connections."""
    checked = _validate_connection_ready(conn)
    started = False
    try:
        checked.execute("BEGIN DEFERRED")
        started = True
        cur = checked.cursor()
        yield cur
    except LedgerError:
        raise
    except sqlite3.Error as exc:
        raise _classify_sqlite_error(exc) from exc
    finally:
        if started:
            try:
                if checked.in_transaction:
                    checked.execute("ROLLBACK")
            except sqlite3.Error:
                pass


def _verify_schema_and_control(cur: sqlite3.Cursor) -> tuple[bool, Optional[str], Optional[float]]:
    """Fail closed if required tables, schema_version, or control singleton are missing or corrupted."""
    table_rows = cur.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'"
    ).fetchall()
    existing_tables = {row[0] for row in table_rows}
    if not _REQUIRED_TABLES.issubset(existing_tables):
        missing = sorted(_REQUIRED_TABLES - existing_tables)
        raise LedgerInconsistentError(f"Ledger schema incomplete; missing tables: {missing}")

    meta_row = cur.execute(
        "SELECT value FROM ledger_meta WHERE key = 'schema_version'"
    ).fetchone()
    if meta_row is None or meta_row[0] != str(SCHEMA_VERSION):
        got = None if meta_row is None else meta_row[0]
        raise LedgerInconsistentError(
            f"Unsupported or corrupted ledger schema_version: expected {SCHEMA_VERSION!r}, got {got!r}"
        )

    control_rows = cur.execute(
        "SELECT singleton_id, disabled, disabled_reason, disabled_at FROM ledger_control"
    ).fetchall()
    if len(control_rows) != 1 or control_rows[0][0] != 1:
        raise LedgerInconsistentError("Corrupted ledger_control singleton row")
    _, disabled_raw, disabled_reason, disabled_at = control_rows[0]
    if not _is_strict_int(disabled_raw) or disabled_raw not in (0, 1):
        raise LedgerInconsistentError(f"Invalid ledger_control.disabled value: {disabled_raw!r}")
    disabled = bool(disabled_raw)
    if disabled:
        if not isinstance(disabled_reason, str) or not disabled_reason.strip():
            raise LedgerInconsistentError("Disabled ledger missing disabled_reason")
        disabled_at_f = _validate_positive_number(disabled_at, "disabled_at")
        # Fail closed on damaged stored episode keys or rows before allowing any operation.
        _verify_episodes_integrity(cur)
        return True, disabled_reason, disabled_at_f
    if disabled_reason is not None or disabled_at is not None:
        raise LedgerInconsistentError("Enabled ledger has stale disabled metadata")
    # Fail closed on damaged stored episode keys or rows before allowing any operation.
    _verify_episodes_integrity(cur)
    return False, None, None


def _validate_shard_row(row: tuple[Any, ...]) -> ShardDiagnostic:
    shard_id, state, scanner_id, generation, lease_expires_at, updated_at = row
    if not isinstance(shard_id, str) or not shard_id.strip():
        raise LedgerInconsistentError("Corrupted shard_id")
    if state not in _VALID_SHARD_STATES:
        raise LedgerInconsistentError(f"Corrupted shard state {state!r} for {shard_id!r}")
    if not _is_strict_int(generation) or generation < 1:
        raise LedgerInconsistentError(f"Corrupted shard generation {generation!r} for {shard_id!r}")
    if state in ("active", "quiescing"):
        if not isinstance(scanner_id, str) or not scanner_id.strip():
            raise LedgerInconsistentError(f"Active/quiescing shard {shard_id!r} missing scanner_id")
    elif scanner_id is not None and (not isinstance(scanner_id, str) or not scanner_id.strip()):
        raise LedgerInconsistentError(f"Corrupted scanner_id on quiesced shard {shard_id!r}")
    exp_f = _validate_positive_number(lease_expires_at, "shard.lease_expires_at")
    upd_f = _validate_positive_number(updated_at, "shard.updated_at")
    return ShardDiagnostic(
        shard_id=shard_id,
        state=state,
        scanner_id=scanner_id,
        generation=generation,
        lease_expires_at=exp_f,
        updated_at=upd_f,
    )


def _validate_episode_row(row: tuple[Any, ...]) -> EpisodeRecord:
    (
        episode_key,
        shard_id,
        board_identity,
        tenant,
        task_id,
        run_id,
        run_started_at,
        owner,
        last_novel_progress_comment_id,
        state,
        scanner_id,
        scanner_generation,
        reservation_token,
        reserved_at,
        pending_lease_expires_at,
        send_nonce,
        sending_committed_at,
        receipt_id,
        outcome_reason,
        retry_count,
        next_retry_at,
        backoff_intervals,
        unresolved_since_ts,
        last_stalled_scan_ts,
        stalled_scans_since_unresolved,
        reconciled_by,
        reconciled_note,
        resolved_at,
        updated_at,
    ) = row

    if not isinstance(episode_key, str) or not episode_key:
        raise LedgerInconsistentError("Corrupted episode_key")
    if not isinstance(shard_id, str) or not shard_id.strip():
        raise LedgerInconsistentError("Corrupted episode shard_id")
    if not isinstance(board_identity, str) or not board_identity:
        raise LedgerInconsistentError("Corrupted episode board_identity")
    if tenant is not None and (not isinstance(tenant, str) or not tenant):
        raise LedgerInconsistentError("Corrupted episode tenant")
    if not isinstance(task_id, str) or not task_id:
        raise LedgerInconsistentError("Corrupted episode task_id")
    if not _is_strict_int(run_id) or run_id <= 0:
        raise LedgerInconsistentError("Corrupted episode run_id")
    if not _is_strict_int(run_started_at) or run_started_at <= 0:
        raise LedgerInconsistentError("Corrupted episode run_started_at")
    if not isinstance(owner, str) or not owner:
        raise LedgerInconsistentError("Corrupted episode owner")
    if not _is_strict_int(last_novel_progress_comment_id) or last_novel_progress_comment_id < 0:
        raise LedgerInconsistentError("Corrupted episode last_novel_progress_comment_id")

    # Verify stored identity columns match the canonical EpisodeIdentity.key.
    expected_key = EpisodeIdentity(
        board_identity=board_identity,
        tenant=tenant,
        task_id=task_id,
        run_id=run_id,
        run_started_at=run_started_at,
        owner=owner,
        last_novel_progress_comment_id=last_novel_progress_comment_id,
    ).key
    if episode_key != expected_key:
        raise LedgerInconsistentError(
            f"Corrupted episode identity columns for key {episode_key!r}"
        )

    if state not in _VALID_EPISODE_STATES:
        raise LedgerInconsistentError(f"Corrupted episode state {state!r}")
    if not _is_strict_int(retry_count) or retry_count < 0:
        raise LedgerInconsistentError("Corrupted episode retry_count")
    if not _is_strict_int(stalled_scans_since_unresolved) or stalled_scans_since_unresolved < 0:
        raise LedgerInconsistentError("Corrupted episode stalled_scans_since_unresolved")
    updated_at_f = _validate_positive_number(updated_at, "episode.updated_at")

    reserved_at_f = None if reserved_at is None else _validate_positive_number(reserved_at, "episode.reserved_at")
    pending_exp_f = (
        None
        if pending_lease_expires_at is None
        else _validate_positive_number(pending_lease_expires_at, "episode.pending_lease_expires_at")
    )
    sending_at_f = (
        None
        if sending_committed_at is None
        else _validate_positive_number(sending_committed_at, "episode.sending_committed_at")
    )
    next_retry_f = (
        None
        if next_retry_at is None
        else _validate_positive_number(next_retry_at, "episode.next_retry_at")
    )
    unresolved_since_f = (
        None
        if unresolved_since_ts is None
        else _validate_positive_number(unresolved_since_ts, "episode.unresolved_since_ts")
    )
    last_stalled_f = (
        None
        if last_stalled_scan_ts is None
        else _validate_positive_number(last_stalled_scan_ts, "episode.last_stalled_scan_ts")
    )
    resolved_at_f = None if resolved_at is None else _validate_positive_number(resolved_at, "episode.resolved_at")

    if scanner_generation is not None and (not _is_strict_int(scanner_generation) or scanner_generation < 1):
        raise LedgerInconsistentError("Corrupted episode scanner_generation")
    if backoff_intervals is not None and (not _is_strict_int(backoff_intervals) or backoff_intervals <= 0):
        raise LedgerInconsistentError("Corrupted episode backoff_intervals")

    # Enforce per-state required invariants so partially corrupted rows fail closed.
    # Pre-terminal states that carry retry_wait metadata forward (pending, sending, retry_wait,
    # unknown, deferred_disabled) must keep retry_count aligned with (backoff_intervals, next_retry_at)
    # so downgraded counts fail closed instead of normalizing or granting extra retry cycles.
    retained_retry_invalid = (
        retry_count > len(TRANSIENT_RETRY_BACKOFF_INTERVALS)
        or (
            retry_count == 0
            and (backoff_intervals is not None or next_retry_f is not None)
        )
        or (
            retry_count > 0
            and (
                next_retry_f is None
                or backoff_intervals != TRANSIENT_RETRY_BACKOFF_INTERVALS[retry_count - 1]
            )
        )
    )
    if state == "pending":
        if (
            not isinstance(scanner_id, str)
            or not scanner_id.strip()
            or scanner_generation is None
            or not isinstance(reservation_token, str)
            or not reservation_token.strip()
            or reserved_at_f is None
            or pending_exp_f is None
            or pending_exp_f <= reserved_at_f
            or send_nonce is not None
            or receipt_id is not None
            or retained_retry_invalid
            or (next_retry_f is not None and reserved_at_f < next_retry_f)
        ):
            raise LedgerInconsistentError(f"Corrupted pending episode row {episode_key!r}")
    elif state == "sending":
        if (
            not isinstance(scanner_id, str)
            or not scanner_id.strip()
            or scanner_generation is None
            or not isinstance(send_nonce, str)
            or not send_nonce.strip()
            or sending_at_f is None
            or retained_retry_invalid
        ):
            raise LedgerInconsistentError(f"Corrupted sending episode row {episode_key!r}")
    elif state == "accepted":
        if not isinstance(receipt_id, str) or not receipt_id.strip() or resolved_at_f is None:
            raise LedgerInconsistentError(f"Corrupted accepted episode row {episode_key!r}")
    elif state == "retry_wait":
        # Each retry_wait count 1..3 maps 1-to-1 to TRANSIENT_RETRY_BACKOFF_INTERVALS (1, 2, 4);
        # count > 3 must have latched and mismatched (retry_count, backoff_intervals) must fail closed.
        if retry_count < 1 or retained_retry_invalid:
            raise LedgerInconsistentError(f"Corrupted retry_wait episode row {episode_key!r}")
    elif state == "latched":
        if (
            retry_count <= len(TRANSIENT_RETRY_BACKOFF_INTERVALS)
            or not isinstance(outcome_reason, str)
            or not outcome_reason.strip()
            or unresolved_since_f is None
            or last_stalled_f is None
        ):
            raise LedgerInconsistentError(f"Corrupted latched episode row {episode_key!r}")
    elif state == "unknown":
        if (
            not isinstance(outcome_reason, str)
            or not outcome_reason.strip()
            or unresolved_since_f is None
            or last_stalled_f is None
            or retained_retry_invalid
        ):
            raise LedgerInconsistentError(f"Corrupted unknown episode row {episode_key!r}")
    elif state == "deferred_disabled":
        # Entering deferred_disabled requires a committed sending attempt after any retained
        # retry_wait due time has elapsed, so updated_at < next_retry_at is impossible.
        if (
            not isinstance(outcome_reason, str)
            or not outcome_reason.strip()
            or retained_retry_invalid
            or (next_retry_f is not None and updated_at_f < next_retry_f)
        ):
            raise LedgerInconsistentError(f"Corrupted deferred_disabled episode row {episode_key!r}")
    elif state == "reconciled_suppressed":
        if not isinstance(reconciled_by, str) or not reconciled_by.strip() or resolved_at_f is None:
            raise LedgerInconsistentError(f"Corrupted reconciled_suppressed episode row {episode_key!r}")

    return EpisodeRecord(
        episode_key=episode_key,
        shard_id=shard_id,
        board_identity=board_identity,
        tenant=tenant,
        task_id=task_id,
        run_id=run_id,
        run_started_at=run_started_at,
        owner=owner,
        last_novel_progress_comment_id=last_novel_progress_comment_id,
        state=state,
        scanner_id=scanner_id,
        scanner_generation=scanner_generation,
        reservation_token=reservation_token,
        reserved_at=reserved_at_f,
        pending_lease_expires_at=pending_exp_f,
        send_nonce=send_nonce,
        sending_committed_at=sending_at_f,
        receipt_id=receipt_id,
        outcome_reason=outcome_reason,
        retry_count=retry_count,
        next_retry_at=next_retry_f,
        backoff_intervals=backoff_intervals,
        unresolved_since_ts=unresolved_since_f,
        last_stalled_scan_ts=last_stalled_f,
        stalled_scans_since_unresolved=stalled_scans_since_unresolved,
        reconciled_by=reconciled_by,
        reconciled_note=reconciled_note,
        resolved_at=resolved_at_f,
        updated_at=updated_at_f,
    )


def _verify_episodes_integrity(cur: sqlite3.Cursor) -> None:
    """Validate every stored episode row so a damaged episode_key or row fails closed everywhere."""
    ep_rows = cur.execute(f"SELECT {_EPISODE_COLUMNS} FROM episodes").fetchall()
    for ep_row in ep_rows:
        _validate_episode_row(ep_row)


def _fetch_episode(cur: sqlite3.Cursor, episode_key: str) -> Optional[EpisodeRecord]:
    row = cur.execute(
        f"SELECT {_EPISODE_COLUMNS} FROM episodes WHERE episode_key = ?",
        (episode_key,),
    ).fetchone()
    if row is None:
        return None
    return _validate_episode_row(row)


def _advance_unresolved_stalled_scan(
    cur: sqlite3.Cursor,
    record: EpisodeRecord,
    now_f: float,
    scan_interval_seconds: float,
) -> int:
    """Increment stalled_scans_since_unresolved once per scan interval on eligible scans."""
    assert record.last_stalled_scan_ts is not None
    stalled_count = record.stalled_scans_since_unresolved
    # Only advance stalled-scan counter once per scan interval to ignore rapid re-polls.
    if now_f - record.last_stalled_scan_ts >= scan_interval_seconds:
        stalled_count += 1
        cur.execute(
            """
            UPDATE episodes
            SET stalled_scans_since_unresolved = ?,
                last_stalled_scan_ts = ?,
                updated_at = ?
            WHERE episode_key = ? AND state = ?
            """,
            (stalled_count, now_f, now_f, record.episode_key, record.state),
        )
    return stalled_count


def _discard_pending_record(cur: sqlite3.Cursor, record: EpisodeRecord, now_f: float) -> None:
    """Discard a stale pending reservation while preserving any accrued retry budget."""
    if record.retry_count == 0:
        cur.execute("DELETE FROM episodes WHERE episode_key = ?", (record.episode_key,))
        return
    # Revert to retry_wait when retry_count > 0 so expiring/discarding a pending lease never resets retries.
    cur.execute(
        """
        UPDATE episodes
        SET state = 'retry_wait',
            scanner_id = NULL,
            scanner_generation = NULL,
            reservation_token = NULL,
            reserved_at = NULL,
            pending_lease_expires_at = NULL,
            updated_at = ?
        WHERE episode_key = ? AND state = 'pending'
        """,
        (now_f, record.episode_key),
    )


def _check_active_scanner_lease(
    cur: sqlite3.Cursor,
    lease: ScannerLease,
    now_f: float,
) -> Optional[str]:
    if not isinstance(lease, ScannerLease):
        raise LedgerInconsistentError("lease must be a ScannerLease")
    _validate_non_empty_str(lease.shard_id, "lease.shard_id")
    _validate_non_empty_str(lease.scanner_id, "lease.scanner_id")
    if not _is_strict_int(lease.generation) or lease.generation < 1:
        raise LedgerInconsistentError("lease.generation must be a positive integer")

    row = cur.execute(
        "SELECT shard_id, state, scanner_id, generation, lease_expires_at, updated_at "
        "FROM shards WHERE shard_id = ?",
        (lease.shard_id,),
    ).fetchone()
    if row is None:
        return "stale_generation"
    shard = _validate_shard_row(row)
    if shard.generation != lease.generation or shard.scanner_id != lease.scanner_id:
        return "stale_generation"
    if shard.state != "active":
        return "scanner_not_active"
    if now_f >= shard.lease_expires_at:
        return "scanner_lease_expired"
    return None


def read_diagnostics(
    conn: sqlite3.Connection,
    *,
    shard_id: Optional[str] = None,
) -> LedgerDiagnostics:
    """Read local read-only ledger diagnostics, surfacing unresolved episodes after 2 further stalled scans."""
    if shard_id is not None:
        shard_id = _validate_non_empty_str(shard_id, "shard_id")

    with _read_transaction(conn) as cur:
        disabled, disabled_reason, disabled_at = _verify_schema_and_control(cur)

        if shard_id is None:
            shard_rows = cur.execute(
                "SELECT shard_id, state, scanner_id, generation, lease_expires_at, updated_at "
                "FROM shards ORDER BY shard_id"
            ).fetchall()
            ep_rows = cur.execute(
                f"SELECT {_EPISODE_COLUMNS} FROM episodes ORDER BY episode_key"
            ).fetchall()
        else:
            shard_rows = cur.execute(
                "SELECT shard_id, state, scanner_id, generation, lease_expires_at, updated_at "
                "FROM shards WHERE shard_id = ? ORDER BY shard_id",
                (shard_id,),
            ).fetchall()
            ep_rows = cur.execute(
                f"SELECT {_EPISODE_COLUMNS} FROM episodes WHERE shard_id = ? ORDER BY episode_key",
                (shard_id,),
            ).fetchall()

        shards = tuple(_validate_shard_row(r) for r in shard_rows)

        all_unresolved: list[UnresolvedEpisodeDiagnostic] = []
        surfaced_unresolved: list[UnresolvedEpisodeDiagnostic] = []
        # Validate every episode row so corruption anywhere in the ledger fails closed during diagnostics.
        for ep_row in ep_rows:
            rec = _validate_episode_row(ep_row)
            if rec.state in _UNRESOLVED_DIAGNOSTIC_STATES:
                assert rec.outcome_reason is not None
                assert rec.unresolved_since_ts is not None
                assert rec.last_stalled_scan_ts is not None
                is_surfaced = rec.stalled_scans_since_unresolved >= UNRESOLVED_SURFACE_THRESHOLD_SCANS
                diag = UnresolvedEpisodeDiagnostic(
                    episode_key=rec.episode_key,
                    shard_id=rec.shard_id,
                    board_identity=rec.board_identity,
                    tenant=rec.tenant,
                    task_id=rec.task_id,
                    run_id=rec.run_id,
                    run_started_at=rec.run_started_at,
                    owner=rec.owner,
                    last_novel_progress_comment_id=rec.last_novel_progress_comment_id,
                    state=rec.state,
                    reason=rec.outcome_reason,
                    send_nonce=rec.send_nonce,
                    retry_count=rec.retry_count,
                    unresolved_since_ts=rec.unresolved_since_ts,
                    last_stalled_scan_ts=rec.last_stalled_scan_ts,
                    stalled_scans_since_unresolved=rec.stalled_scans_since_unresolved,
                    surfaced=is_surfaced,
                )
                all_unresolved.append(diag)
                if is_surfaced:
                    surfaced_unresolved.append(diag)

        return LedgerDiagnostics(
            disabled=disabled,
            disabled_reason=disabled_reason,
            disabled_at=disabled_at,
            shards=shards,
            all_unresolved=tuple(all_unresolved),
            surfaced_unresolved=tuple(surfaced_unresolved),
        )


class EpisodeLedger:
    """Durable offline episode deduplication and fencing ledger over a caller-owned SQLite connection."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        scan_interval_seconds: float = DEFAULT_SCAN_INTERVAL_SECONDS,
        pre_send_lease_seconds: float = DEFAULT_PRE_SEND_LEASE_SECONDS,
        scanner_lease_seconds: float = DEFAULT_SCANNER_LEASE_SECONDS,
        initialize: bool = True,
    ) -> None:
        self._conn = _validate_connection_ready(conn)
        self._scan_interval_seconds = _validate_positive_number(
            scan_interval_seconds, "scan_interval_seconds"
        )
        self._pre_send_lease_seconds = _validate_positive_number(
            pre_send_lease_seconds, "pre_send_lease_seconds"
        )
        self._scanner_lease_seconds = _validate_positive_number(
            scanner_lease_seconds, "scanner_lease_seconds"
        )
        if initialize:
            self.initialize()

    def initialize(self) -> None:
        with _write_transaction(self._conn) as cur:
            table_rows = cur.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
            existing_tables = {row[0] for row in table_rows}
            present_ledger_tables = existing_tables & _REQUIRED_TABLES

            # Only bootstrap tables and initial singleton on a pristine DB; partial schema or
            # missing control rows on an existing ledger must fail closed instead of self-healing.
            if present_ledger_tables:
                if present_ledger_tables != _REQUIRED_TABLES:
                    missing = sorted(_REQUIRED_TABLES - present_ledger_tables)
                    raise LedgerInconsistentError(
                        f"Ledger schema incomplete; missing tables: {missing}"
                    )
                _verify_schema_and_control(cur)
                # Confirm write capability on an existing DB without altering rows or firing triggers;
                # SQLite allows BEGIN IMMEDIATE + SELECT + COMMIT on mode=ro connections until a write executes.
                cur.execute("DELETE FROM ledger_control WHERE singleton_id = 0")
                return

            cur.execute(
                """
                CREATE TABLE ledger_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE ledger_control (
                    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                    disabled INTEGER NOT NULL CHECK (disabled IN (0, 1)),
                    disabled_reason TEXT,
                    disabled_at REAL,
                    repaired_by TEXT,
                    repaired_note TEXT,
                    repaired_at REAL,
                    updated_at REAL NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE shards (
                    shard_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL CHECK (state IN ('active', 'quiescing', 'quiesced')),
                    scanner_id TEXT,
                    generation INTEGER NOT NULL CHECK (generation >= 1),
                    lease_expires_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE episodes (
                    episode_key TEXT PRIMARY KEY,
                    shard_id TEXT NOT NULL,
                    board_identity TEXT NOT NULL,
                    tenant TEXT,
                    task_id TEXT NOT NULL,
                    run_id INTEGER NOT NULL,
                    run_started_at INTEGER NOT NULL,
                    owner TEXT NOT NULL,
                    last_novel_progress_comment_id INTEGER NOT NULL,
                    state TEXT NOT NULL CHECK (
                        state IN (
                            'pending',
                            'sending',
                            'accepted',
                            'retry_wait',
                            'latched',
                            'unknown',
                            'deferred_disabled',
                            'reconciled_suppressed'
                        )
                    ),
                    scanner_id TEXT,
                    scanner_generation INTEGER,
                    reservation_token TEXT,
                    reserved_at REAL,
                    pending_lease_expires_at REAL,
                    send_nonce TEXT UNIQUE,
                    sending_committed_at REAL,
                    receipt_id TEXT,
                    outcome_reason TEXT,
                    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
                    next_retry_at REAL,
                    backoff_intervals INTEGER,
                    unresolved_since_ts REAL,
                    last_stalled_scan_ts REAL,
                    stalled_scans_since_unresolved INTEGER NOT NULL DEFAULT 0
                        CHECK (stalled_scans_since_unresolved >= 0),
                    reconciled_by TEXT,
                    reconciled_note TEXT,
                    resolved_at REAL,
                    updated_at REAL NOT NULL
                )
                """
            )
            cur.execute(
                "CREATE INDEX idx_episodes_shard_state ON episodes (shard_id, state)"
            )
            cur.execute(
                "INSERT INTO ledger_meta (key, value) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            cur.execute(
                """
                INSERT INTO ledger_control (singleton_id, disabled, updated_at)
                VALUES (1, 0, 0.0)
                """
            )
            _verify_schema_and_control(cur)

    def acquire_scanner(
        self,
        shard_id: str,
        scanner_id: str,
        *,
        now_ts: int | float,
        lease_duration_seconds: Optional[float] = None,
    ) -> ScannerAcquireResult:
        shard_id = _validate_non_empty_str(shard_id, "shard_id")
        scanner_id = _validate_non_empty_str(scanner_id, "scanner_id")
        now_f = _validate_positive_number(now_ts, "now_ts")
        duration = (
            self._scanner_lease_seconds
            if lease_duration_seconds is None
            else _validate_positive_number(lease_duration_seconds, "lease_duration_seconds")
        )

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            row = cur.execute(
                "SELECT shard_id, state, scanner_id, generation, lease_expires_at, updated_at "
                "FROM shards WHERE shard_id = ?",
                (shard_id,),
            ).fetchone()

            if row is None:
                exp = now_f + duration
                cur.execute(
                    """
                    INSERT INTO shards (shard_id, state, scanner_id, generation, lease_expires_at, updated_at)
                    VALUES (?, 'active', ?, 1, ?, ?)
                    """,
                    (shard_id, scanner_id, exp, now_f),
                )
                lease = ScannerLease(shard_id=shard_id, scanner_id=scanner_id, generation=1, lease_expires_at=exp)
                return ScannerAcquireResult(
                    acquired=True,
                    reason="acquired",
                    lease=lease,
                    active_scanner_id=scanner_id,
                    active_generation=1,
                )

            shard = _validate_shard_row(row)
            if shard.state == "quiesced":
                new_gen = shard.generation + 1
                exp = now_f + duration
                cur.execute(
                    """
                    UPDATE shards
                    SET state = 'active', scanner_id = ?, generation = ?, lease_expires_at = ?, updated_at = ?
                    WHERE shard_id = ?
                    """,
                    (scanner_id, new_gen, exp, now_f, shard_id),
                )
                lease = ScannerLease(
                    shard_id=shard_id, scanner_id=scanner_id, generation=new_gen, lease_expires_at=exp
                )
                return ScannerAcquireResult(
                    acquired=True,
                    reason="acquired",
                    lease=lease,
                    active_scanner_id=scanner_id,
                    active_generation=new_gen,
                )

            if shard.state == "quiescing":
                return ScannerAcquireResult(
                    acquired=False,
                    reason="quiesce_and_reconcile_required",
                    lease=None,
                    active_scanner_id=shard.scanner_id,
                    active_generation=shard.generation,
                )

            # shard.state == 'active'
            if now_f < shard.lease_expires_at:
                if shard.scanner_id == scanner_id:
                    exp = max(shard.lease_expires_at, now_f + duration)
                    cur.execute(
                        "UPDATE shards SET lease_expires_at = ?, updated_at = ? WHERE shard_id = ?",
                        (exp, now_f, shard_id),
                    )
                    lease = ScannerLease(
                        shard_id=shard_id,
                        scanner_id=scanner_id,
                        generation=shard.generation,
                        lease_expires_at=exp,
                    )
                    return ScannerAcquireResult(
                        acquired=True,
                        reason="renewed",
                        lease=lease,
                        active_scanner_id=scanner_id,
                        active_generation=shard.generation,
                    )
                return ScannerAcquireResult(
                    acquired=False,
                    reason="shard_busy",
                    lease=None,
                    active_scanner_id=shard.scanner_id,
                    active_generation=shard.generation,
                )

            # Active lease expired: any scanner switch or any in-flight pending/sending requires reconciliation.
            if shard.scanner_id != scanner_id:
                return ScannerAcquireResult(
                    acquired=False,
                    reason="quiesce_and_reconcile_required",
                    lease=None,
                    active_scanner_id=shard.scanner_id,
                    active_generation=shard.generation,
                )

            in_flight = cur.execute(
                "SELECT 1 FROM episodes WHERE shard_id = ? AND state IN ('pending', 'sending') LIMIT 1",
                (shard_id,),
            ).fetchone()
            if in_flight is not None:
                return ScannerAcquireResult(
                    acquired=False,
                    reason="quiesce_and_reconcile_required",
                    lease=None,
                    active_scanner_id=shard.scanner_id,
                    active_generation=shard.generation,
                )

            # Clean idle shard between periodic scans for the same scanner: bump generation to fence zombies.
            new_gen = shard.generation + 1
            exp = now_f + duration
            cur.execute(
                """
                UPDATE shards
                SET state = 'active', scanner_id = ?, generation = ?, lease_expires_at = ?, updated_at = ?
                WHERE shard_id = ?
                """,
                (scanner_id, new_gen, exp, now_f, shard_id),
            )
            lease = ScannerLease(
                shard_id=shard_id, scanner_id=scanner_id, generation=new_gen, lease_expires_at=exp
            )
            return ScannerAcquireResult(
                acquired=True,
                reason="acquired",
                lease=lease,
                active_scanner_id=scanner_id,
                active_generation=new_gen,
            )

    def renew_scanner(
        self,
        lease: ScannerLease,
        *,
        now_ts: int | float,
        lease_duration_seconds: Optional[float] = None,
    ) -> ScannerAcquireResult:
        if not isinstance(lease, ScannerLease):
            raise LedgerInconsistentError("lease must be a ScannerLease")
        _validate_non_empty_str(lease.shard_id, "lease.shard_id")
        _validate_non_empty_str(lease.scanner_id, "lease.scanner_id")
        now_f = _validate_positive_number(now_ts, "now_ts")
        duration = (
            self._scanner_lease_seconds
            if lease_duration_seconds is None
            else _validate_positive_number(lease_duration_seconds, "lease_duration_seconds")
        )

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            row = cur.execute(
                "SELECT shard_id, state, scanner_id, generation, lease_expires_at, updated_at "
                "FROM shards WHERE shard_id = ?",
                (lease.shard_id,),
            ).fetchone()
            if row is None:
                return ScannerAcquireResult(acquired=False, reason="shard_not_found")
            shard = _validate_shard_row(row)
            if shard.generation != lease.generation or shard.scanner_id != lease.scanner_id:
                return ScannerAcquireResult(
                    acquired=False,
                    reason="stale_generation",
                    active_scanner_id=shard.scanner_id,
                    active_generation=shard.generation,
                )
            if shard.state != "active":
                return ScannerAcquireResult(
                    acquired=False,
                    reason="shard_not_active",
                    active_scanner_id=shard.scanner_id,
                    active_generation=shard.generation,
                )
            if now_f >= shard.lease_expires_at:
                return ScannerAcquireResult(
                    acquired=False,
                    reason="lease_expired",
                    active_scanner_id=shard.scanner_id,
                    active_generation=shard.generation,
                )

            exp = now_f + duration
            cur.execute(
                "UPDATE shards SET lease_expires_at = ?, updated_at = ? WHERE shard_id = ?",
                (exp, now_f, lease.shard_id),
            )
            renewed = ScannerLease(
                shard_id=lease.shard_id,
                scanner_id=lease.scanner_id,
                generation=shard.generation,
                lease_expires_at=exp,
            )
            return ScannerAcquireResult(
                acquired=True,
                reason="renewed",
                lease=renewed,
                active_scanner_id=lease.scanner_id,
                active_generation=shard.generation,
            )

    def quiesce_scanner(
        self,
        lease: ScannerLease,
        *,
        now_ts: int | float,
    ) -> bool:
        if not isinstance(lease, ScannerLease):
            raise LedgerInconsistentError("lease must be a ScannerLease")
        _validate_non_empty_str(lease.shard_id, "lease.shard_id")
        _validate_non_empty_str(lease.scanner_id, "lease.scanner_id")
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            row = cur.execute(
                "SELECT shard_id, state, scanner_id, generation, lease_expires_at, updated_at "
                "FROM shards WHERE shard_id = ?",
                (lease.shard_id,),
            ).fetchone()
            if row is None:
                return False
            shard = _validate_shard_row(row)
            if shard.generation != lease.generation or shard.scanner_id != lease.scanner_id:
                return False
            if shard.state == "quiesced":
                return False
            if shard.state == "quiescing":
                return True
            cur.execute(
                "UPDATE shards SET state = 'quiescing', updated_at = ? WHERE shard_id = ?",
                (now_f, lease.shard_id),
            )
            return True

    def reconcile_shard(
        self,
        shard_id: str,
        *,
        now_ts: int | float,
    ) -> ShardReconcileResult:
        shard_id = _validate_non_empty_str(shard_id, "shard_id")
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            row = cur.execute(
                "SELECT shard_id, state, scanner_id, generation, lease_expires_at, updated_at "
                "FROM shards WHERE shard_id = ?",
                (shard_id,),
            ).fetchone()
            if row is None:
                return ShardReconcileResult(
                    shard_id=shard_id,
                    quiesced=True,
                    reason="shard_uninitialized",
                )
            shard = _validate_shard_row(row)
            if shard.state == "quiesced":
                return ShardReconcileResult(
                    shard_id=shard_id,
                    quiesced=True,
                    reason="quiesced",
                )

            lease_unexpired = now_f < shard.lease_expires_at
            if shard.state == "active" and lease_unexpired:
                return ShardReconcileResult(
                    shard_id=shard_id,
                    quiesced=False,
                    reason="scanner_still_active",
                )

            ep_rows = cur.execute(
                f"SELECT {_EPISODE_COLUMNS} FROM episodes "
                "WHERE shard_id = ? AND state IN ('pending', 'sending') ORDER BY episode_key",
                (shard_id,),
            ).fetchall()
            records = [_validate_episode_row(r) for r in ep_rows]
            pending_recs = [r for r in records if r.state == "pending"]
            sending_recs = [r for r in records if r.state == "sending"]

            # While a quiescing scanner still holds an unexpired lease, wait for in-flight sends to settle.
            if shard.state == "quiescing" and lease_unexpired and sending_recs:
                return ShardReconcileResult(
                    shard_id=shard_id,
                    quiesced=False,
                    reason="in_flight_sending_active",
                )

            discarded_pending: list[str] = []
            for rec in pending_recs:
                _discard_pending_record(cur, rec, now_f)
                discarded_pending.append(rec.episode_key)

            orphaned_sending: list[str] = []
            for rec in sending_recs:
                # An expired scanner crashed mid-send; fail closed to unknown so it is never blindly replayed.
                scan_ts = rec.reserved_at if rec.reserved_at is not None else rec.sending_committed_at
                assert scan_ts is not None
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'unknown',
                        outcome_reason = 'scanner_crash_orphaned_sending',
                        unresolved_since_ts = ?,
                        last_stalled_scan_ts = ?,
                        stalled_scans_since_unresolved = 0,
                        reservation_token = NULL,
                        pending_lease_expires_at = NULL,
                        updated_at = ?
                    WHERE episode_key = ? AND state = 'sending'
                    """,
                    (now_f, scan_ts, now_f, rec.episode_key),
                )
                orphaned_sending.append(rec.episode_key)

            cur.execute(
                "UPDATE shards SET state = 'quiesced', scanner_id = NULL, updated_at = ? WHERE shard_id = ?",
                (now_f, shard_id),
            )
            return ShardReconcileResult(
                shard_id=shard_id,
                quiesced=True,
                reason="quiesced",
                discarded_pending_keys=tuple(discarded_pending),
                orphaned_sending_marked_unknown=tuple(orphaned_sending),
            )

    def reserve(
        self,
        lease: ScannerLease,
        decision: CardDecision,
        *,
        now_ts: int | float,
        pre_send_lease_seconds: Optional[float] = None,
    ) -> ReserveResult:
        if not isinstance(decision, CardDecision):
            raise LedgerInconsistentError("decision must be a CardDecision")
        now_f = _validate_positive_number(now_ts, "now_ts")
        lease_secs = (
            self._pre_send_lease_seconds
            if pre_send_lease_seconds is None
            else _validate_positive_number(pre_send_lease_seconds, "pre_send_lease_seconds")
        )

        with _write_transaction(self._conn) as cur:
            disabled, _, _ = _verify_schema_and_control(cur)
            fence_err = _check_active_scanner_lease(cur, lease, now_f)
            if fence_err is not None:
                return ReserveResult(reserved=False, status=fence_err)

            if not decision.eligible or decision.episode is None:
                return ReserveResult(reserved=False, status="ineligible")

            ep = decision.episode
            if not isinstance(ep, EpisodeIdentity):
                raise LedgerInconsistentError("decision.episode must be an EpisodeIdentity")
            ep_key = ep.key
            existing = _fetch_episode(cur, ep_key)

            if disabled:
                if existing is not None and existing.state in _UNRESOLVED_DIAGNOSTIC_STATES:
                    # Keep advancing stalled-scan cadence while disabled so unresolved episodes still surface.
                    stalled_count = _advance_unresolved_stalled_scan(
                        cur, existing, now_f, self._scan_interval_seconds
                    )
                    return ReserveResult(
                        reserved=False,
                        status="disabled_missing_config",
                        stalled_scans_since_unresolved=stalled_count,
                    )
                return ReserveResult(reserved=False, status="disabled_missing_config")

            if existing is not None:
                if existing.state == "accepted":
                    return ReserveResult(reserved=False, status="already_accepted")
                if existing.state == "reconciled_suppressed":
                    return ReserveResult(reserved=False, status="already_reconciled")
                if existing.state == "sending":
                    return ReserveResult(reserved=False, status="already_sending")
                if existing.state == "pending":
                    assert existing.pending_lease_expires_at is not None
                    if now_f < existing.pending_lease_expires_at:
                        return ReserveResult(reserved=False, status="already_pending")
                    # Expired pending lease: atomically replace while preserving accrued retry_count.
                    token = secrets.token_hex(16)
                    pending_exp = now_f + lease_secs
                    cur.execute(
                        """
                        UPDATE episodes
                        SET shard_id = ?,
                            scanner_id = ?,
                            scanner_generation = ?,
                            reservation_token = ?,
                            reserved_at = ?,
                            pending_lease_expires_at = ?,
                            updated_at = ?
                        WHERE episode_key = ? AND state = 'pending' AND pending_lease_expires_at <= ?
                        """,
                        (
                            lease.shard_id,
                            lease.scanner_id,
                            lease.generation,
                            token,
                            now_f,
                            pending_exp,
                            now_f,
                            ep_key,
                            now_f,
                        ),
                    )
                    if cur.rowcount != 1:
                        return ReserveResult(reserved=False, status="already_pending")
                    return ReserveResult(
                        reserved=True,
                        status="reserved",
                        reservation=Reservation(
                            episode_key=ep_key,
                            shard_id=lease.shard_id,
                            scanner_id=lease.scanner_id,
                            generation=lease.generation,
                            reservation_token=token,
                            reserved_at=now_f,
                            lease_expires_at=pending_exp,
                            retry_count=existing.retry_count,
                        ),
                    )
                if existing.state == "retry_wait":
                    assert existing.next_retry_at is not None
                    if now_f < existing.next_retry_at:
                        return ReserveResult(
                            reserved=False,
                            status="retry_backoff_active",
                            next_retry_at=existing.next_retry_at,
                        )
                    token = secrets.token_hex(16)
                    pending_exp = now_f + lease_secs
                    cur.execute(
                        """
                        UPDATE episodes
                        SET shard_id = ?,
                            state = 'pending',
                            scanner_id = ?,
                            scanner_generation = ?,
                            reservation_token = ?,
                            reserved_at = ?,
                            pending_lease_expires_at = ?,
                            updated_at = ?
                        WHERE episode_key = ? AND state = 'retry_wait'
                        """,
                        (
                            lease.shard_id,
                            lease.scanner_id,
                            lease.generation,
                            token,
                            now_f,
                            pending_exp,
                            now_f,
                            ep_key,
                        ),
                    )
                    if cur.rowcount != 1:
                        raise LedgerInconsistentError(f"Failed CAS transition from retry_wait for {ep_key!r}")
                    return ReserveResult(
                        reserved=True,
                        status="reserved",
                        reservation=Reservation(
                            episode_key=ep_key,
                            shard_id=lease.shard_id,
                            scanner_id=lease.scanner_id,
                            generation=lease.generation,
                            reservation_token=token,
                            reserved_at=now_f,
                            lease_expires_at=pending_exp,
                            retry_count=existing.retry_count,
                        ),
                    )
                if existing.state == "deferred_disabled":
                    # Retained retry_wait due times must already have elapsed before resuming from
                    # deferred_disabled; fail closed rather than issuing an early reservation.
                    if existing.next_retry_at is not None and now_f < existing.next_retry_at:
                        raise LedgerInconsistentError(
                            f"Corrupted pre-due deferred_disabled episode row {ep_key!r}"
                        )
                    token = secrets.token_hex(16)
                    pending_exp = now_f + lease_secs
                    cur.execute(
                        """
                        UPDATE episodes
                        SET shard_id = ?,
                            state = 'pending',
                            scanner_id = ?,
                            scanner_generation = ?,
                            reservation_token = ?,
                            reserved_at = ?,
                            pending_lease_expires_at = ?,
                            updated_at = ?
                        WHERE episode_key = ? AND state = 'deferred_disabled'
                        """,
                        (
                            lease.shard_id,
                            lease.scanner_id,
                            lease.generation,
                            token,
                            now_f,
                            pending_exp,
                            now_f,
                            ep_key,
                        ),
                    )
                    if cur.rowcount != 1:
                        raise LedgerInconsistentError(
                            f"Failed CAS transition from deferred_disabled for {ep_key!r}"
                        )
                    return ReserveResult(
                        reserved=True,
                        status="reserved",
                        reservation=Reservation(
                            episode_key=ep_key,
                            shard_id=lease.shard_id,
                            scanner_id=lease.scanner_id,
                            generation=lease.generation,
                            reservation_token=token,
                            reserved_at=now_f,
                            lease_expires_at=pending_exp,
                            retry_count=existing.retry_count,
                        ),
                    )
                if existing.state in _UNRESOLVED_DIAGNOSTIC_STATES:
                    stalled_count = _advance_unresolved_stalled_scan(
                        cur, existing, now_f, self._scan_interval_seconds
                    )
                    return ReserveResult(
                        reserved=False,
                        status=f"unresolved_{existing.state}",
                        stalled_scans_since_unresolved=stalled_count,
                    )
                raise LedgerInconsistentError(f"Unhandled episode state {existing.state!r}")

            # New episode: transactional CAS insert into pending.
            token = secrets.token_hex(16)
            pending_exp = now_f + lease_secs
            cur.execute(
                """
                INSERT INTO episodes (
                    episode_key, shard_id, board_identity, tenant, task_id, run_id, run_started_at,
                    owner, last_novel_progress_comment_id, state, scanner_id, scanner_generation,
                    reservation_token, reserved_at, pending_lease_expires_at, retry_count,
                    stalled_scans_since_unresolved, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, 0, 0, ?)
                """,
                (
                    ep_key,
                    lease.shard_id,
                    ep.board_identity,
                    ep.tenant,
                    ep.task_id,
                    ep.run_id,
                    ep.run_started_at,
                    ep.owner,
                    ep.last_novel_progress_comment_id,
                    lease.scanner_id,
                    lease.generation,
                    token,
                    now_f,
                    pending_exp,
                    now_f,
                ),
            )
            return ReserveResult(
                reserved=True,
                status="reserved",
                reservation=Reservation(
                    episode_key=ep_key,
                    shard_id=lease.shard_id,
                    scanner_id=lease.scanner_id,
                    generation=lease.generation,
                    reservation_token=token,
                    reserved_at=now_f,
                    lease_expires_at=pending_exp,
                    retry_count=0,
                ),
            )

    def commit_sending(
        self,
        lease: ScannerLease,
        reservation: Reservation,
        fresh_decision: CardDecision,
        *,
        now_ts: int | float,
    ) -> CommitSendResult:
        if not isinstance(reservation, Reservation):
            raise LedgerInconsistentError("reservation must be a Reservation")
        if not isinstance(fresh_decision, CardDecision):
            raise LedgerInconsistentError("fresh_decision must be a CardDecision")
        now_f = _validate_positive_number(now_ts, "now_ts")
        if now_f < reservation.reserved_at:
            raise LedgerInconsistentError("Clock regression between reserve and commit_sending")

        with _write_transaction(self._conn) as cur:
            disabled, _, _ = _verify_schema_and_control(cur)
            fence_err = _check_active_scanner_lease(cur, lease, now_f)
            if fence_err is not None:
                return CommitSendResult(committed=False, status=fence_err)
            if (
                reservation.shard_id != lease.shard_id
                or reservation.scanner_id != lease.scanner_id
                or reservation.generation != lease.generation
            ):
                return CommitSendResult(committed=False, status="stale_generation")

            existing = _fetch_episode(cur, reservation.episode_key)
            if existing is None:
                return CommitSendResult(committed=False, status="reservation_mismatch")
            if existing.reserved_at is not None and now_f < existing.reserved_at:
                raise LedgerInconsistentError("Clock regression against stored reserved_at")
            if (
                existing.state != "pending"
                or existing.reservation_token != reservation.reservation_token
                or existing.scanner_id != lease.scanner_id
                or existing.scanner_generation != lease.generation
            ):
                return CommitSendResult(committed=False, status="reservation_mismatch")

            if disabled:
                _discard_pending_record(cur, existing, now_f)
                return CommitSendResult(committed=False, status="disabled_missing_config")

            assert existing.pending_lease_expires_at is not None
            if now_f >= existing.pending_lease_expires_at:
                _discard_pending_record(cur, existing, now_f)
                return CommitSendResult(committed=False, status="discarded_stale_lease")

            if (
                not fresh_decision.eligible
                or fresh_decision.episode is None
                or fresh_decision.episode.key != reservation.episode_key
            ):
                _discard_pending_record(cur, existing, now_f)
                return CommitSendResult(committed=False, status="discarded_stale_decision")

            # Commit durable sending state with unique nonce before releasing transaction for any I/O.
            send_nonce = secrets.token_hex(16)
            cur.execute(
                """
                UPDATE episodes
                SET state = 'sending',
                    send_nonce = ?,
                    sending_committed_at = ?,
                    reservation_token = NULL,
                    pending_lease_expires_at = NULL,
                    updated_at = ?
                WHERE episode_key = ?
                  AND state = 'pending'
                  AND reservation_token = ?
                  AND scanner_generation = ?
                """,
                (
                    send_nonce,
                    now_f,
                    now_f,
                    reservation.episode_key,
                    reservation.reservation_token,
                    lease.generation,
                ),
            )
            if cur.rowcount != 1:
                return CommitSendResult(committed=False, status="reservation_mismatch")

            ticket = SendTicket(
                episode_key=reservation.episode_key,
                shard_id=lease.shard_id,
                scanner_id=lease.scanner_id,
                generation=lease.generation,
                send_nonce=send_nonce,
                committed_at=now_f,
                retry_count=existing.retry_count,
            )
            return CommitSendResult(
                committed=True,
                status="committed_sending",
                ticket=ticket,
            )

    def discard_pending(
        self,
        lease: ScannerLease,
        reservation: Reservation,
        *,
        now_ts: int | float,
    ) -> bool:
        if not isinstance(lease, ScannerLease):
            raise LedgerInconsistentError("lease must be a ScannerLease")
        if not isinstance(reservation, Reservation):
            raise LedgerInconsistentError("reservation must be a Reservation")
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            if (
                reservation.shard_id != lease.shard_id
                or reservation.scanner_id != lease.scanner_id
                or reservation.generation != lease.generation
            ):
                return False
            existing = _fetch_episode(cur, reservation.episode_key)
            if (
                existing is None
                or existing.state != "pending"
                or existing.reservation_token != reservation.reservation_token
                or existing.scanner_id != lease.scanner_id
                or existing.scanner_generation != lease.generation
            ):
                return False
            _discard_pending_record(cur, existing, now_f)
            return True

    def _load_matching_sending(
        self,
        cur: sqlite3.Cursor,
        ticket: SendTicket,
        now_f: float,
    ) -> EpisodeRecord:
        if not isinstance(ticket, SendTicket):
            raise LedgerInconsistentError("ticket must be a SendTicket")
        if now_f < ticket.committed_at:
            raise LedgerInconsistentError("Clock regression against ticket.committed_at")
        existing = _fetch_episode(cur, ticket.episode_key)
        if existing is None:
            raise LedgerInconsistentError(f"Episode not found for SendTicket {ticket.episode_key!r}")
        if (
            existing.state != "sending"
            or existing.send_nonce != ticket.send_nonce
            or existing.scanner_generation != ticket.generation
            or existing.scanner_id != ticket.scanner_id
        ):
            raise LedgerInconsistentError(
                f"Episode {ticket.episode_key!r} is not in matching sending state for ticket"
            )
        if existing.sending_committed_at is not None and now_f < existing.sending_committed_at:
            raise LedgerInconsistentError("Clock regression against stored sending_committed_at")
        return existing

    def record_send_accepted(
        self,
        ticket: SendTicket,
        receipt: Optional[SendReceipt],
        *,
        now_ts: int | float,
    ) -> OutcomeResult:
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            existing = self._load_matching_sending(cur, ticket, now_f)

            invalid_reason: Optional[str] = None
            if receipt is None:
                invalid_reason = "absent_receipt"
            elif not isinstance(receipt, SendReceipt) or receipt.malformed:
                invalid_reason = "malformed_receipt"
            elif not isinstance(receipt.send_nonce, str) or receipt.send_nonce != ticket.send_nonce:
                invalid_reason = "receipt_nonce_mismatch"
            elif not isinstance(receipt.receipt_id, str) or not receipt.receipt_id.strip():
                invalid_reason = "malformed_receipt"

            if invalid_reason is not None:
                # Absent, malformed, or mismatched receipt fails closed to unknown (no blind replay).
                scan_ts = existing.reserved_at if existing.reserved_at is not None else existing.sending_committed_at
                assert scan_ts is not None
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'unknown',
                        outcome_reason = ?,
                        unresolved_since_ts = ?,
                        last_stalled_scan_ts = ?,
                        stalled_scans_since_unresolved = 0,
                        updated_at = ?
                    WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                    """,
                    (invalid_reason, now_f, scan_ts, now_f, ticket.episode_key, ticket.send_nonce),
                )
                return OutcomeResult(
                    episode_key=ticket.episode_key,
                    state="unknown",
                    reason=invalid_reason,
                    retry_count=existing.retry_count,
                )

            assert receipt is not None and receipt.receipt_id is not None
            clean_receipt_id = receipt.receipt_id.strip()
            cur.execute(
                """
                UPDATE episodes
                SET state = 'accepted',
                    receipt_id = ?,
                    outcome_reason = 'accepted',
                    resolved_at = ?,
                    next_retry_at = NULL,
                    backoff_intervals = NULL,
                    unresolved_since_ts = NULL,
                    last_stalled_scan_ts = NULL,
                    stalled_scans_since_unresolved = 0,
                    updated_at = ?
                WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                """,
                (clean_receipt_id, now_f, now_f, ticket.episode_key, ticket.send_nonce),
            )
            return OutcomeResult(
                episode_key=ticket.episode_key,
                state="accepted",
                reason="accepted",
                retry_count=existing.retry_count,
            )

    def record_transient_non_send(
        self,
        ticket: SendTicket,
        *,
        reason: str,
        proven_non_send: bool,
        now_ts: int | float,
    ) -> OutcomeResult:
        clean_reason = _validate_non_empty_str(reason, "reason")
        if not isinstance(proven_non_send, bool):
            raise LedgerInconsistentError("proven_non_send must be a bool")
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            existing = self._load_matching_sending(cur, ticket, now_f)

            if not proven_non_send:
                # Without proof that no send occurred, fail closed to unknown without retrying.
                scan_ts = existing.reserved_at if existing.reserved_at is not None else existing.sending_committed_at
                assert scan_ts is not None
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'unknown',
                        outcome_reason = ?,
                        unresolved_since_ts = ?,
                        last_stalled_scan_ts = ?,
                        stalled_scans_since_unresolved = 0,
                        updated_at = ?
                    WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                    """,
                    (clean_reason, now_f, scan_ts, now_f, ticket.episode_key, ticket.send_nonce),
                )
                return OutcomeResult(
                    episode_key=ticket.episode_key,
                    state="unknown",
                    reason=clean_reason,
                    retry_count=existing.retry_count,
                )

            new_retry_count = existing.retry_count + 1
            if new_retry_count <= len(TRANSIENT_RETRY_BACKOFF_INTERVALS):
                intervals = TRANSIENT_RETRY_BACKOFF_INTERVALS[new_retry_count - 1]
                next_retry_at = now_f + intervals * self._scan_interval_seconds
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'retry_wait',
                        outcome_reason = ?,
                        retry_count = ?,
                        next_retry_at = ?,
                        backoff_intervals = ?,
                        send_nonce = NULL,
                        sending_committed_at = NULL,
                        scanner_id = NULL,
                        scanner_generation = NULL,
                        reserved_at = NULL,
                        updated_at = ?
                    WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                    """,
                    (
                        clean_reason,
                        new_retry_count,
                        next_retry_at,
                        intervals,
                        now_f,
                        ticket.episode_key,
                        ticket.send_nonce,
                    ),
                )
                return OutcomeResult(
                    episode_key=ticket.episode_key,
                    state="retry_wait",
                    reason=clean_reason,
                    retry_count=new_retry_count,
                    next_retry_at=next_retry_at,
                    backoff_intervals=intervals,
                )

            # Exhausted 1, 2, 4 scan-interval retries -> latch permanently as unresolved.
            scan_ts = existing.reserved_at if existing.reserved_at is not None else existing.sending_committed_at
            assert scan_ts is not None
            cur.execute(
                """
                UPDATE episodes
                SET state = 'latched',
                    outcome_reason = ?,
                    retry_count = ?,
                    next_retry_at = NULL,
                    backoff_intervals = NULL,
                    unresolved_since_ts = ?,
                    last_stalled_scan_ts = ?,
                    stalled_scans_since_unresolved = 0,
                    updated_at = ?
                WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                """,
                (clean_reason, new_retry_count, now_f, scan_ts, now_f, ticket.episode_key, ticket.send_nonce),
            )
            return OutcomeResult(
                episode_key=ticket.episode_key,
                state="latched",
                reason=clean_reason,
                retry_count=new_retry_count,
            )

    def record_send_unknown(
        self,
        ticket: SendTicket,
        *,
        reason: str,
        now_ts: int | float,
    ) -> OutcomeResult:
        clean_reason = _validate_non_empty_str(reason, "reason")
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            existing = self._load_matching_sending(cur, ticket, now_f)
            # Anchor stalled-scan cadence on Scan 0's reservation time so timeouts after scan start
            # still advance cleanly on the next scan interval.
            scan_ts = existing.reserved_at if existing.reserved_at is not None else existing.sending_committed_at
            assert scan_ts is not None
            cur.execute(
                """
                UPDATE episodes
                SET state = 'unknown',
                    outcome_reason = ?,
                    unresolved_since_ts = ?,
                    last_stalled_scan_ts = ?,
                    stalled_scans_since_unresolved = 0,
                    updated_at = ?
                WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                """,
                (clean_reason, now_f, scan_ts, now_f, ticket.episode_key, ticket.send_nonce),
            )
            return OutcomeResult(
                episode_key=ticket.episode_key,
                state="unknown",
                reason=clean_reason,
                retry_count=existing.retry_count,
            )

    def record_missing_auth_or_config(
        self,
        ticket: Optional[SendTicket],
        *,
        reason: str,
        now_ts: int | float,
        proven_non_send: bool = True,
    ) -> Optional[OutcomeResult]:
        clean_reason = _validate_non_empty_str(reason, "reason")
        if not isinstance(proven_non_send, bool):
            raise LedgerInconsistentError("proven_non_send must be a bool")
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            cur.execute(
                """
                UPDATE ledger_control
                SET disabled = 1,
                    disabled_reason = ?,
                    disabled_at = ?,
                    updated_at = ?
                WHERE singleton_id = 1
                """,
                (clean_reason, now_f, now_f),
            )
            if ticket is None:
                return None

            existing = self._load_matching_sending(cur, ticket, now_f)
            if proven_non_send:
                # Defer without burning retry budget until an operator repairs configuration.
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'deferred_disabled',
                        outcome_reason = ?,
                        send_nonce = NULL,
                        sending_committed_at = NULL,
                        scanner_id = NULL,
                        scanner_generation = NULL,
                        reserved_at = NULL,
                        updated_at = ?
                    WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                    """,
                    (clean_reason, now_f, ticket.episode_key, ticket.send_nonce),
                )
                return OutcomeResult(
                    episode_key=ticket.episode_key,
                    state="deferred_disabled",
                    reason=clean_reason,
                    retry_count=existing.retry_count,
                )

            scan_ts = existing.reserved_at if existing.reserved_at is not None else existing.sending_committed_at
            assert scan_ts is not None
            cur.execute(
                """
                UPDATE episodes
                SET state = 'unknown',
                    outcome_reason = ?,
                    unresolved_since_ts = ?,
                    last_stalled_scan_ts = ?,
                    stalled_scans_since_unresolved = 0,
                    updated_at = ?
                WHERE episode_key = ? AND state = 'sending' AND send_nonce = ?
                """,
                (clean_reason, now_f, scan_ts, now_f, ticket.episode_key, ticket.send_nonce),
            )
            return OutcomeResult(
                episode_key=ticket.episode_key,
                state="unknown",
                reason=clean_reason,
                retry_count=existing.retry_count,
            )

    def repair_config(
        self,
        *,
        operator: str,
        note: str,
        now_ts: int | float,
    ) -> bool:
        clean_operator = _validate_non_empty_str(operator, "operator")
        if not isinstance(note, str):
            raise LedgerInconsistentError("note must be a string")
        now_f = _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            disabled, _, _ = _verify_schema_and_control(cur)
            if not disabled:
                return False
            cur.execute(
                """
                UPDATE ledger_control
                SET disabled = 0,
                    disabled_reason = NULL,
                    disabled_at = NULL,
                    repaired_by = ?,
                    repaired_note = ?,
                    repaired_at = ?,
                    updated_at = ?
                WHERE singleton_id = 1
                """,
                (clean_operator, note, now_f, now_f),
            )
            return True

    def reconcile_episode_manually(
        self,
        episode_key: str,
        *,
        resolution: str,
        operator: str,
        note: str,
        now_ts: int | float,
        receipt_id: Optional[str] = None,
    ) -> ReconcileEpisodeResult:
        clean_key = _validate_non_empty_str(episode_key, "episode_key")
        clean_operator = _validate_non_empty_str(operator, "operator")
        if not isinstance(note, str):
            raise LedgerInconsistentError("note must be a string")
        now_f = _validate_positive_number(now_ts, "now_ts")
        if resolution not in ("accepted", "suppressed", "allow_retry"):
            raise LedgerInconsistentError(f"Unsupported manual resolution: {resolution!r}")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            existing = _fetch_episode(cur, clean_key)
            if existing is None:
                return ReconcileEpisodeResult(
                    reconciled=False,
                    episode_key=clean_key,
                    previous_state=None,
                    new_state=None,
                    reason="not_found",
                )
            if existing.state not in _UNRESOLVED_DIAGNOSTIC_STATES:
                return ReconcileEpisodeResult(
                    reconciled=False,
                    episode_key=clean_key,
                    previous_state=existing.state,
                    new_state=existing.state,
                    reason=f"not_reconcilable_state:{existing.state}",
                )

            if resolution == "accepted":
                eff_receipt = (
                    receipt_id.strip()
                    if isinstance(receipt_id, str) and receipt_id.strip()
                    else f"manual:{clean_operator}:{int(now_f)}"
                )
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'accepted',
                        receipt_id = ?,
                        outcome_reason = 'manually_reconciled_accepted',
                        reconciled_by = ?,
                        reconciled_note = ?,
                        resolved_at = ?,
                        unresolved_since_ts = NULL,
                        last_stalled_scan_ts = NULL,
                        stalled_scans_since_unresolved = 0,
                        updated_at = ?
                    WHERE episode_key = ? AND state = ?
                    """,
                    (eff_receipt, clean_operator, note, now_f, now_f, clean_key, existing.state),
                )
                return ReconcileEpisodeResult(
                    reconciled=True,
                    episode_key=clean_key,
                    previous_state=existing.state,
                    new_state="accepted",
                    reason="reconciled_accepted",
                )

            if resolution == "suppressed":
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'reconciled_suppressed',
                        outcome_reason = 'manually_reconciled_suppressed',
                        reconciled_by = ?,
                        reconciled_note = ?,
                        resolved_at = ?,
                        unresolved_since_ts = NULL,
                        last_stalled_scan_ts = NULL,
                        stalled_scans_since_unresolved = 0,
                        updated_at = ?
                    WHERE episode_key = ? AND state = ?
                    """,
                    (clean_operator, note, now_f, now_f, clean_key, existing.state),
                )
                return ReconcileEpisodeResult(
                    reconciled=True,
                    episode_key=clean_key,
                    previous_state=existing.state,
                    new_state="reconciled_suppressed",
                    reason="reconciled_suppressed",
                )

            # resolution == 'allow_retry': never clear an exhausted latch or reset spent retry budget.
            if existing.state == "latched" or existing.retry_count > len(TRANSIENT_RETRY_BACKOFF_INTERVALS):
                return ReconcileEpisodeResult(
                    reconciled=False,
                    episode_key=clean_key,
                    previous_state=existing.state,
                    new_state=existing.state,
                    reason="retry_budget_exhausted",
                )

            if existing.retry_count > 0:
                # Retain spent retry_count in retry_wait so operator-authorized retry cannot restart 1/2/4 delays.
                eff_next_retry_at = (
                    min(existing.next_retry_at, now_f)
                    if existing.next_retry_at is not None
                    else now_f
                )
                eff_backoff = TRANSIENT_RETRY_BACKOFF_INTERVALS[existing.retry_count - 1]
                cur.execute(
                    """
                    UPDATE episodes
                    SET state = 'retry_wait',
                        outcome_reason = 'manually_reconciled_allow_retry',
                        next_retry_at = ?,
                        backoff_intervals = ?,
                        scanner_id = NULL,
                        scanner_generation = NULL,
                        reservation_token = NULL,
                        reserved_at = NULL,
                        pending_lease_expires_at = NULL,
                        send_nonce = NULL,
                        sending_committed_at = NULL,
                        unresolved_since_ts = NULL,
                        last_stalled_scan_ts = NULL,
                        stalled_scans_since_unresolved = 0,
                        reconciled_by = ?,
                        reconciled_note = ?,
                        updated_at = ?
                    WHERE episode_key = ? AND state = ?
                    """,
                    (
                        eff_next_retry_at,
                        eff_backoff,
                        clean_operator,
                        note,
                        now_f,
                        clean_key,
                        existing.state,
                    ),
                )
                return ReconcileEpisodeResult(
                    reconciled=True,
                    episode_key=clean_key,
                    previous_state=existing.state,
                    new_state="retry_wait",
                    reason="reconciled_allow_retry",
                )

            # Fresh ambiguity (retry_count == 0): operator proved non-delivery; remove row for clean reserve.
            cur.execute(
                "DELETE FROM episodes WHERE episode_key = ? AND state = ?",
                (clean_key, existing.state),
            )
            return ReconcileEpisodeResult(
                reconciled=True,
                episode_key=clean_key,
                previous_state=existing.state,
                new_state=None,
                reason="reconciled_allow_retry",
            )

    def prune_resolved(
        self,
        *,
        older_than_ts: int | float,
        now_ts: int | float,
    ) -> PruneResult:
        _validate_positive_number(older_than_ts, "older_than_ts")
        _validate_positive_number(now_ts, "now_ts")

        with _write_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            ep_rows = cur.execute(
                f"SELECT {_EPISODE_COLUMNS} FROM episodes ORDER BY episode_key"
            ).fetchall()
            preserved_unresolved = 0
            for ep_row in ep_rows:
                rec = _validate_episode_row(ep_row)
                if rec.state not in _TERMINAL_DEDUP_STATES:
                    preserved_unresolved += 1

            # Age-only deletion is intentionally disallowed: deleting accepted or reconciled_suppressed
            # rows would erase dedup memory and rearm long-stalled cards whose EpisodeIdentity.key
            # has not changed, and unresolved/in-flight rows must never be pruned.
            return PruneResult(
                pruned_count=0,
                preserved_unresolved_count=preserved_unresolved,
            )

    def inspect_episode(self, episode_key: str) -> Optional[EpisodeRecord]:
        clean_key = _validate_non_empty_str(episode_key, "episode_key")
        with _read_transaction(self._conn) as cur:
            _verify_schema_and_control(cur)
            return _fetch_episode(cur, clean_key)

    def diagnostics(self, *, shard_id: Optional[str] = None) -> LedgerDiagnostics:
        return read_diagnostics(self._conn, shard_id=shard_id)
