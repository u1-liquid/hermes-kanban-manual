"""Pure manual-run card staleness predicate over trusted board snapshot rows.

Design goals:
- Pure, deterministic, side-effect-free decision on caller-supplied consistent
  trusted snapshot rows and an explicit clock (`now_ts`), reusable by future
  scanner or receiver components without session binding, source metadata, or
  an in-memory claim comment watermark.
- Strict fail-closed validation on malformed/ambiguous snapshot data, ordering,
  approval scope, or clock skew.
- Cold-restart state reconstruction solely from ordered `task_comments`.

Opaque Progress Payload Contract (`normalize_progress_evidence`):
- A progress comment counts as owner progress only when:
  1. Authored by exact card owner (`comment.author == task.assignee`).
  2. Anchored at the start of the stripped body:
     `[manual-progress run=<active_run_id>] <payload>`. Ordinary comments and
     heartbeat/reminder markers never earn progress credit.
  3. Proven post-start: `comment.created_at > run.started_at`, or same-second
     with verified sub-second proof (`comment.created_at_ns > run.started_at_ns`),
     or strictly after an earlier proven post-start comment. Pre-start comments
     are ignored; unproved same-start-second progress/release cannot reset.
  4. Payload is treated as opaque (no prose, language, date, artifact,
     negation, or outcome inference): it must be non-blank, contain no NUL or
     non-printable control characters (other than CR/LF/TAB), and contain no
     nested `[manual-*` control marker anywhere after Unicode NFKC + casefold
     normalization (mixed control markers are rejected without granting wait
     or release control authority).
  5. Canonical deduplication key is the whole normalized payload after Unicode
     NFKC + casefold + simple whitespace collapse (`" ".join(normalized.split())`).
     Equivalent replays across the active run do not refresh the quiet clock,
     while any changed safe payload earns credit and rearms the episode.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import json
import math
import re
from typing import Any, Optional
import unicodedata

STALE_THRESHOLD_SECONDS: int = 900

# Use \A...\Z (never $) so Python's regex engine cannot accept trailing LF bypasses.
_BOARD_IDENTITY_RE = re.compile(r"\A[a-z0-9][a-z0-9_-]*(?::[A-Za-z0-9._-]+)*\Z")
_OWNER_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
TASK_ID_RE = re.compile(r"\At_[a-f0-9]+\Z")

# Anchored owner/run marker patterns preserving existing numeric run spellings.
_PROGRESS_MARKER_RE = re.compile(r"\A\[manual-progress\s+run=(\d+)\]\s+(\S.*)\Z", re.DOTALL)
_WAIT_MARKER_RE = re.compile(r"\A\[manual-wait\s+run=(\d+)\s+(hold|approval)\](?:\s+.*)?\Z", re.DOTALL)
_WAIT_RUN_PREFIX_RE = re.compile(r"\A\[manual-wait\s+run=(\d+)(?:\s|\])")
_RELEASE_MARKER_RE = re.compile(r"\A\[manual-release\s+run=(\d+)\](?:\s+(.*))?\Z", re.DOTALL)

_NESTED_CONTROL_PREFIXES = (
    "[manual-heartbeat",
    "[manual-reminder",
    "[manual-release",
    "[manual-wait",
    "[manual-progress",
)


@dataclass(frozen=True)
class ApprovedBoardScope:
    board_identity: str
    tenant: Optional[str] = None


@dataclass(frozen=True)
class TaskRow:
    id: str
    status: str
    assignee: Optional[str]
    tenant: Optional[str]
    current_run_id: Optional[int]
    claim_lock: Optional[str]
    worker_pid: Optional[int] = None
    scheduled_until: Optional[int] = None
    goal_mode: Any = False
    workflow_template_id: Optional[str] = None
    claim_expires_at: Optional[int] = None
    source: Optional[str] = None


@dataclass(frozen=True)
class RunRow:
    id: int
    task_id: str
    status: str
    profile: Optional[str]
    claim_lock: Optional[str]
    started_at: Optional[int]
    ended_at: Optional[int] = None
    outcome: Optional[str] = None
    worker_pid: Optional[int] = None
    started_at_ns: Optional[int] = None
    source: Optional[str] = None


@dataclass(frozen=True)
class CommentRow:
    id: int
    task_id: str
    author: str
    body: str
    created_at: int
    created_at_ns: Optional[int] = None


@dataclass(frozen=True)
class CardSnapshot:
    board_identity: str
    tenant: Optional[str]
    task: TaskRow
    runs: tuple[RunRow, ...]
    comments: tuple[CommentRow, ...] = ()
    unsatisfied_parents: tuple[str, ...] = ()
    board_archived: bool = False


@dataclass(frozen=True)
class EpisodeIdentity:
    board_identity: str
    tenant: Optional[str]
    task_id: str
    run_id: int
    run_started_at: int
    owner: str
    last_novel_progress_comment_id: int

    @property
    def key(self) -> str:
        # JSON array serialization avoids delimiter collisions and distinguishes None vs "".
        return json.dumps(
            [
                self.board_identity,
                self.tenant,
                self.task_id,
                self.run_id,
                self.run_started_at,
                self.owner,
                self.last_novel_progress_comment_id,
            ],
            separators=(",", ":"),
            ensure_ascii=False,
        )


@dataclass(frozen=True)
class CardDecision:
    eligible: bool
    reason: str
    episode: Optional[EpisodeIdentity] = None
    anchor_ts: Optional[int] = None
    quiet_seconds: Optional[float] = None
    wait_kind: Optional[str] = None


def _ineligible(
    reason: str,
    *,
    anchor_ts: Optional[int] = None,
    quiet_seconds: Optional[float] = None,
    wait_kind: Optional[str] = None,
) -> CardDecision:
    return CardDecision(
        eligible=False,
        reason=reason,
        episode=None,
        anchor_ts=anchor_ts,
        quiet_seconds=quiet_seconds,
        wait_kind=wait_kind,
    )


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    # Guard float conversion inside math.isfinite against huge ints (e.g. 10**400 -> OverflowError).
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def _is_safe_int_for_str(value: int) -> bool:
    # Guard against integers exceeding Python's int_max_str_digits limit without mutating global limits.
    try:
        str(value)
    except ValueError:
        return False
    return True


def _parse_run_marker_id(digits: str) -> Optional[int]:
    # Preserve existing int() parsing for numeric run spellings while failing closed on oversized markers.
    try:
        return int(digits)
    except ValueError:
        return None


def _has_disallowed_control_chars(text: str) -> bool:
    return any(ch == "\x00" or (not ch.isprintable() and ch not in "\r\n\t") for ch in text)


def _is_valid_clock(value: Any) -> bool:
    return _is_finite_number(value) and value > 0


def _is_valid_board_identity(value: Any) -> bool:
    return isinstance(value, str) and bool(_BOARD_IDENTITY_RE.match(value))


def _is_valid_tenant(value: Any) -> bool:
    if value is None:
        return True
    if not isinstance(value, str) or not value or value != value.strip():
        return False
    return not any(ch == "\x00" or not ch.isprintable() for ch in value)


def _is_valid_owner(value: Any) -> bool:
    return isinstance(value, str) and bool(_OWNER_RE.match(value))


def _is_valid_task_id(value: Any) -> bool:
    return isinstance(value, str) and bool(TASK_ID_RE.match(value))


def _parse_bool_flag(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if _is_strict_int(value) and value in (0, 1):
        return bool(value)
    return None


def _is_valid_ns_for_sec(ns: Any, sec: int) -> bool:
    if ns is None:
        return True
    return _is_strict_int(ns) and ns > 0 and (ns // 1_000_000_000) == sec


def _is_non_string_sequence(value: Any) -> bool:
    return isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray))


def normalize_progress_evidence(text: str) -> Optional[str]:
    """Return canonical NFKC/casefold whitespace-collapsed key for a safe non-blank payload, else None."""
    if not isinstance(text, str):
        return None
    if _has_disallowed_control_chars(text):
        return None
    normalized = unicodedata.normalize("NFKC", text).casefold()
    # Reject progress payloads mixing any control marker anywhere without granting control authority.
    if any(prefix in normalized for prefix in _NESTED_CONTROL_PREFIXES):
        return None
    collapsed = " ".join(normalized.split())
    if not collapsed:
        return None
    return collapsed


def _validate_approved_scopes(
    approved_scopes: Iterable[ApprovedBoardScope],
) -> Optional[frozenset[ApprovedBoardScope]]:
    if (
        approved_scopes is None
        or isinstance(approved_scopes, (str, bytes, bytearray, Mapping))
        or not isinstance(approved_scopes, Iterable)
    ):
        return None
    validated: set[ApprovedBoardScope] = set()
    for scope in approved_scopes:
        if not isinstance(scope, ApprovedBoardScope):
            return None
        if not _is_valid_board_identity(scope.board_identity):
            return None
        if not _is_valid_tenant(scope.tenant):
            return None
        validated.add(scope)
    if not validated:
        return None
    return frozenset(validated)


def _validate_snapshot_structure(snapshot: Any) -> Optional[str]:
    if not isinstance(snapshot, CardSnapshot):
        return "malformed_snapshot"
    if not _is_valid_board_identity(snapshot.board_identity):
        return "malformed_snapshot"
    if not _is_valid_tenant(snapshot.tenant):
        return "malformed_snapshot"
    if not isinstance(snapshot.board_archived, bool):
        return "malformed_snapshot"

    task = snapshot.task
    if not isinstance(task, TaskRow):
        return "malformed_snapshot"
    if not _is_valid_task_id(task.id):
        return "malformed_snapshot"
    if not isinstance(task.status, str) or not task.status:
        return "malformed_snapshot"
    if not _is_valid_owner(task.assignee):
        return "malformed_snapshot"
    if not _is_valid_tenant(task.tenant):
        return "malformed_snapshot"
    if (
        not _is_strict_int(task.current_run_id)
        or task.current_run_id <= 0
        or not _is_safe_int_for_str(task.current_run_id)
    ):
        return "malformed_snapshot"
    if task.claim_lock is not None and not isinstance(task.claim_lock, str):
        return "malformed_snapshot"
    if task.worker_pid is not None and (not _is_strict_int(task.worker_pid) or task.worker_pid <= 0):
        return "malformed_snapshot"
    if task.scheduled_until is not None and (
        not _is_strict_int(task.scheduled_until)
        or task.scheduled_until <= 0
        or not _is_finite_number(task.scheduled_until)
    ):
        return "malformed_snapshot"
    if _parse_bool_flag(task.goal_mode) is None:
        return "malformed_snapshot"
    if task.workflow_template_id is not None and (
        not isinstance(task.workflow_template_id, str) or not task.workflow_template_id.strip()
    ):
        return "malformed_snapshot"
    if task.claim_expires_at is not None and not _is_finite_number(task.claim_expires_at):
        return "malformed_snapshot"
    if task.source is not None and not isinstance(task.source, str):
        return "malformed_snapshot"

    if not _is_non_string_sequence(snapshot.unsatisfied_parents):
        return "malformed_snapshot"
    for parent_id in snapshot.unsatisfied_parents:
        if not _is_valid_task_id(parent_id):
            return "malformed_snapshot"

    if not _is_non_string_sequence(snapshot.runs) or len(snapshot.runs) == 0:
        return "malformed_snapshot"
    seen_run_ids: set[int] = set()
    for run in snapshot.runs:
        if not isinstance(run, RunRow):
            return "malformed_snapshot"
        if (
            not _is_strict_int(run.id)
            or run.id <= 0
            or not _is_safe_int_for_str(run.id)
            or run.id in seen_run_ids
        ):
            return "malformed_snapshot"
        seen_run_ids.add(run.id)
        if run.task_id != task.id:
            return "malformed_snapshot"
        if not isinstance(run.status, str) or not run.status:
            return "malformed_snapshot"
        if run.profile is not None and not _is_valid_owner(run.profile):
            return "malformed_snapshot"
        if run.claim_lock is not None and not isinstance(run.claim_lock, str):
            return "malformed_snapshot"
        if (
            not _is_strict_int(run.started_at)
            or run.started_at <= 0
            or not _is_finite_number(run.started_at)
        ):
            return "malformed_snapshot"
        if not _is_valid_ns_for_sec(run.started_at_ns, run.started_at):
            return "malformed_snapshot"
        if run.ended_at is not None:
            if (
                not _is_strict_int(run.ended_at)
                or run.ended_at <= 0
                or not _is_finite_number(run.ended_at)
                or run.ended_at < run.started_at
            ):
                return "malformed_snapshot"
        if run.outcome is not None and (not isinstance(run.outcome, str) or not run.outcome.strip()):
            return "malformed_snapshot"
        if run.worker_pid is not None and (not _is_strict_int(run.worker_pid) or run.worker_pid <= 0):
            return "malformed_snapshot"
        if run.source is not None and not isinstance(run.source, str):
            return "malformed_snapshot"

    if not _is_non_string_sequence(snapshot.comments):
        return "malformed_snapshot"
    for comment in snapshot.comments:
        if not isinstance(comment, CommentRow):
            return "malformed_snapshot"
        if (
            not _is_strict_int(comment.id)
            or comment.id <= 0
            or not _is_safe_int_for_str(comment.id)
        ):
            return "malformed_snapshot"
        if comment.task_id != task.id:
            return "malformed_snapshot"
        if not isinstance(comment.author, str) or not isinstance(comment.body, str):
            return "malformed_snapshot"
        if (
            not _is_strict_int(comment.created_at)
            or comment.created_at <= 0
            or not _is_finite_number(comment.created_at)
        ):
            return "malformed_snapshot"
        if not _is_valid_ns_for_sec(comment.created_at_ns, comment.created_at):
            return "malformed_snapshot"

    return None


def _classify_comment_timing(
    comment: CommentRow,
    *,
    run_started_at: int,
    run_started_at_ns: Optional[int],
    proven_post_start_seen: bool,
) -> str:
    if comment.created_at < run_started_at:
        return "pre_start"
    if comment.created_at > run_started_at:
        return "post_start"
    # Same-start-second boundary: require explicit ordering proof to treat as post-start.
    if run_started_at_ns is not None and comment.created_at_ns is not None:
        if comment.created_at_ns < run_started_at_ns:
            return "pre_start"
        if comment.created_at_ns > run_started_at_ns:
            return "post_start"
    if proven_post_start_seen:
        return "post_start"
    return "same_start_ambiguous"


def evaluate_card_predicate(
    snapshot: CardSnapshot,
    *,
    now_ts: int | float,
    approved_scopes: Iterable[ApprovedBoardScope],
) -> CardDecision:
    """Evaluate pure manual-run staleness eligibility from trusted snapshot rows and explicit clock."""
    if not _is_valid_clock(now_ts):
        return _ineligible("invalid_clock")

    valid_scopes = _validate_approved_scopes(approved_scopes)
    if valid_scopes is None:
        return _ineligible("malformed_approved_scopes")

    structural_error = _validate_snapshot_structure(snapshot)
    if structural_error is not None:
        return _ineligible(structural_error)

    if snapshot.board_archived:
        return _ineligible("board_archived")

    if ApprovedBoardScope(snapshot.board_identity, snapshot.tenant) not in valid_scopes:
        return _ineligible("unapproved_board_or_tenant")

    task = snapshot.task
    if task.tenant != snapshot.tenant:
        return _ineligible("tenant_mismatch")

    owner = task.assignee
    assert owner is not None
    expected_lock = f"manual:{owner}"

    if task.status != "running":
        return _ineligible("task_not_running")
    if task.claim_lock != expected_lock:
        return _ineligible("claim_lock_mismatch")
    if task.worker_pid is not None:
        return _ineligible("worker_pid_present")
    if task.scheduled_until is not None:
        return _ineligible("task_scheduled")
    if _parse_bool_flag(task.goal_mode):
        return _ineligible("goal_mode_enabled")
    if task.workflow_template_id is not None:
        return _ineligible("workflow_managed")
    if len(snapshot.unsatisfied_parents) > 0:
        return _ineligible("unsatisfied_parents")

    # Enforce sole open matching running run; cleanly closed historical runs are permitted.
    open_runs = [
        run
        for run in snapshot.runs
        if run.status == "running" or run.ended_at is None or run.outcome is None
    ]
    if len(open_runs) > 1:
        return _ineligible("multiple_open_runs")
    if len(open_runs) == 0:
        if any(run.id == task.current_run_id for run in snapshot.runs):
            return _ineligible("run_ended_or_outcome")
        return _ineligible("current_run_mismatch")

    run = open_runs[0]
    if run.id != task.current_run_id:
        return _ineligible("current_run_mismatch")
    if run.ended_at is not None or run.outcome is not None:
        return _ineligible("run_ended_or_outcome")
    if run.status != "running":
        return _ineligible("run_not_running")
    if run.worker_pid is not None:
        return _ineligible("worker_pid_present")
    if run.profile != owner:
        return _ineligible("run_profile_mismatch")
    if run.claim_lock != expected_lock:
        return _ineligible("claim_lock_mismatch")

    assert run.started_at is not None
    if run.started_at > now_ts:
        return _ineligible("clock_before_run_start")

    # Verify comment ordering and clock consistency, then reconstruct run state without a watermark.
    prev_id: Optional[int] = None
    prev_ts: Optional[int] = None
    prev_ns: Optional[int] = None
    proven_post_start_seen = False

    latest_progress_at = 0
    last_novel_progress_comment_id = 0
    waiting = False
    wait_kind: Optional[str] = None
    seen_evidence: set[str] = set()

    for comment in snapshot.comments:
        if prev_id is not None and comment.id <= prev_id:
            return _ineligible("comments_not_ordered")
        if prev_ts is not None and comment.created_at < prev_ts:
            return _ineligible("comments_timestamp_out_of_order")
        if prev_ns is not None and comment.created_at_ns is not None and comment.created_at_ns < prev_ns:
            return _ineligible("comments_timestamp_out_of_order")
        if comment.created_at > now_ts:
            return _ineligible("clock_before_comment")

        prev_id = comment.id
        prev_ts = comment.created_at
        if comment.created_at_ns is not None:
            prev_ns = comment.created_at_ns

        timing = _classify_comment_timing(
            comment,
            run_started_at=run.started_at,
            run_started_at_ns=run.started_at_ns,
            proven_post_start_seen=proven_post_start_seen,
        )
        if timing == "post_start":
            proven_post_start_seen = True
        elif timing == "pre_start":
            continue

        if comment.author != owner:
            continue

        body = comment.body.strip()
        if not body:
            continue

        wait_match = _WAIT_MARKER_RE.match(body)
        if wait_match is not None:
            marker_run_id = _parse_run_marker_id(wait_match.group(1))
            if marker_run_id is None:
                return _ineligible("malformed_run_marker")
            if marker_run_id == run.id:
                waiting = True
                wait_kind = wait_match.group(2) if timing == "post_start" else "ambiguous_hold"
            continue

        if body.casefold().startswith("[manual-wait"):
            prefix_match = _WAIT_RUN_PREFIX_RE.match(body)
            if prefix_match is None:
                waiting = True
                wait_kind = "ambiguous_hold"
            else:
                marker_run_id = _parse_run_marker_id(prefix_match.group(1))
                if marker_run_id is None:
                    return _ineligible("malformed_run_marker")
                # Suppress conservatively unless explicitly scoped to a different run ID.
                if marker_run_id == run.id:
                    waiting = True
                    wait_kind = "ambiguous_hold"
            continue

        release_match = _RELEASE_MARKER_RE.match(body)
        if release_match is not None:
            marker_run_id = _parse_run_marker_id(release_match.group(1))
            if marker_run_id is None:
                return _ineligible("malformed_run_marker")
            if marker_run_id == run.id:
                note = release_match.group(2) or ""
                if _has_disallowed_control_chars(comment.body):
                    # Reject control-character releases so corrupted comments cannot clear a wait.
                    continue
                if "[manual-wait" in unicodedata.normalize("NFKC", note).casefold():
                    # Conflicting nested wait in a release never clears wait and fails closed.
                    waiting = True
                    wait_kind = wait_kind or "ambiguous_hold"
                    continue
                # Release never counts as progress/rearm; unproved same-second release cannot clear wait.
                if timing == "post_start":
                    waiting = False
                    wait_kind = None
            continue

        progress_match = _PROGRESS_MARKER_RE.match(body)
        if progress_match is not None:
            marker_run_id = _parse_run_marker_id(progress_match.group(1))
            if marker_run_id is None:
                return _ineligible("malformed_run_marker")
            if marker_run_id == run.id and timing == "post_start":
                evidence_key = normalize_progress_evidence(progress_match.group(2))
                if evidence_key is not None and evidence_key not in seen_evidence:
                    seen_evidence.add(evidence_key)
                    if comment.created_at > latest_progress_at:
                        latest_progress_at = comment.created_at
                    last_novel_progress_comment_id = comment.id
            continue

    anchor_ts = max(run.started_at, latest_progress_at)
    try:
        quiet_seconds = float(now_ts - anchor_ts)
    except OverflowError:
        return _ineligible("invalid_clock")
    if not math.isfinite(quiet_seconds):
        return _ineligible("invalid_clock")

    if waiting:
        effective_wait = wait_kind or "ambiguous_hold"
        return _ineligible(
            f"waiting_{effective_wait}",
            anchor_ts=anchor_ts,
            quiet_seconds=quiet_seconds,
            wait_kind=effective_wait,
        )

    if quiet_seconds < STALE_THRESHOLD_SECONDS:
        return _ineligible(
            "healthy_within_threshold",
            anchor_ts=anchor_ts,
            quiet_seconds=quiet_seconds,
            wait_kind=None,
        )

    episode = EpisodeIdentity(
        board_identity=snapshot.board_identity,
        tenant=snapshot.tenant,
        task_id=task.id,
        run_id=run.id,
        run_started_at=run.started_at,
        owner=owner,
        last_novel_progress_comment_id=last_novel_progress_comment_id,
    )
    return CardDecision(
        eligible=True,
        reason="eligible_stale",
        episode=episode,
        anchor_ts=anchor_ts,
        quiet_seconds=quiet_seconds,
        wait_kind=None,
    )
