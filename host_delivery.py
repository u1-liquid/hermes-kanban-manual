"""Host-adapter in-process delivery route, wire codec v2, local guard, and receipt observer.

Key contracts:
- Per-instance route resolver: returns
  `VerifiedAssigneeRoute(assignee_id=expected, route_id="self", channel="inject", authority_verified=True)`
  with no config read and no routing decision so all authority checks run in the sink with
  unified fail-closed classification.
- Target decision:
  * stale_card -> only the current manual claimant's bound Gateway session.
    Board configuration must be valid but the observer is not a fallback recipient.
  * h1_reminder -> target = `request.recipient_id`, which must equal owner, else
    `route_unavailable` (`target_not_owner`), proven_non_send=True, zero inject calls.
- Pre-check order:
  1. `instance_stopped` (read-only engine `_stopped` predicate; no new lock)
  2. `scope_ok()` (1)-(4) with the real `read_runtime_status` reader
  3. H1 only: `self_delivery_*` (`unconfigured` / `origin_invalid` / `origin_foreign`)
  4. `gateway_injection_not_consented` (`ctx._gateway_injection_allowed()`)
  5. `gateway_injection_unavailable` (`ctx.process_role() == "gateway"`)
  6. revalidate recipient and current claim for stale checks
- Wire codec v2: canonical stale `EpisodeIdentity.key` or H1 JSON tuple; target-bound
  `loc` (32 hex) and `receipt` (64 hex); never sends `request.prompt`.
- Sink: registers self-pending table entry, calls `ctx.inject_message` with session key or H1 origin,
  treats `False` and exceptions as unknown, and on `True` waits up to 240 s for a local
  receipt (else `unknown`/`local_receipt_timeout`), removing the table entry in `finally`.
- Local guard (`pre_llm_call`) & receipt observer (`post_llm_call`): exact-line match,
  fresh read-only snapshot + `evaluate_card_with_activity` / H1 replay finding exactly one matching
  `loc`, single-use `<leaf>/receiver.db` insert (900 s expiry), heartbeat inspection slot
  minted ONLY when card assignee == owner. H1 requires an exact `KMW-RECEIPT/2` response;
  stale checks are receipted on validated inspection in the owner's pre-LLM hook.
- Target record: logs and buffers per-board `deliveries` records with
  `kind, board, task, run, episode_key | handoff_id+attempt_number, target, source (stale only),
  status, reason` (and optional `detail`), with strictly NO nonce, `loc`, or receipt.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import hashlib
import hmac
import inspect
import json
import logging
import math
import re
import sqlite3
import threading
import time
from typing import Any

from agent import redact as _agent_redact
from gateway import session_context as _gateway_session_context
from hermes_cli import plugins as _hermes_plugins

from . import card_predicate, handoff, host_board, host_policy, host_store, watchdog


logger = logging.getLogger(__name__)

CODEC_VERSION = 2
PAYLOAD_PREFIX = "KMW-CHECK/2"
RECEIPT_PREFIX = "KMW-RECEIPT/2"
LOC_DOMAIN = "kmw-loc/2"
RECEIPT_DOMAIN = "kmw-receipt/2"

DEFAULT_WAIT_TIMEOUT_SECONDS: float = 240.0
RECEIVER_NONCE_TTL_SECONDS: int = 900
HEARTBEAT_INSPECTION_TTL_SECONDS: float = 900.0
MAX_BOARD_DELIVERY_RECORDS: int = 256

SESSION_ID_ENV = "HERMES_SESSION_ID"

_HEX32_RE = re.compile(r"\A[0-9a-f]{32}\Z")
_HEX64_RE = re.compile(r"\A[0-9a-f]{64}\Z")
_STALE_PAYLOAD_RE = re.compile(
    r"\AKMW-CHECK/2 kind=stale nonce=([0-9a-f]{32}) loc=([0-9a-f]{32})\Z"
)
_H1_PAYLOAD_RE = re.compile(
    r"\AKMW-CHECK/2 kind=h1 nonce=([0-9a-f]{32}) loc=([0-9a-f]{32})\Z"
)
_RECEIPT_EXACT_RE = re.compile(r"\AKMW-RECEIPT/2 ([0-9a-f]{64})\Z")


@dataclass(frozen=True)
class ParsedCheckPayload:
    kind: str  # "stale" | "h1"
    nonce: str
    loc: str
    orch: str | None = None
    src: str | None = None


@dataclass
class _PendingDelivery:
    nonce: str
    kind: str  # "stale" | "h1"
    request_kind: str  # "stale_card" | "h1_reminder"
    board: str
    tenant: str | None
    task_id: str
    run_id: int
    canonical: str
    target: str
    card_assignee: str | None
    handoff_id: str | None
    attempt_number: int | None
    orch: str | None
    src: str | None
    payload: str
    loc: str
    expected_receipt: str
    event: threading.Event
    session: tuple[str, str, str] | None = None
    armed: bool = False
    armed_session_id: str | None = None
    armed_turn_id: str | None = None
    outcome: watchdog.DeliveryOutcome | None = None


@dataclass(frozen=True)
class _InspectionSlot:
    inspection: handoff.SyntheticInspection
    expires_at: float


class _ClockAdapter:
    """Adapter exposing a callable clock as .now() -> int for OfflineHandoffService."""

    def __init__(self, clock_fn: Callable[[], int | float]) -> None:
        self._clock_fn = clock_fn

    def now(self) -> int:
        val = self._clock_fn()
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)) or float(val) <= 0.0:
            raise ValueError(f"Clock returned invalid timestamp: {val!r}")
        return int(val)


def _is_positive_finite(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        numeric = float(value)
    except OverflowError:
        return False
    return math.isfinite(numeric) and numeric > 0.0


def _has_control_or_nul(text: str) -> bool:
    return any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in text)


def _require_hex32(value: Any, name: str) -> str:
    if type(value) is not str or not _HEX32_RE.fullmatch(value):
        raise ValueError(f"{name} must be 32 lowercase hex characters")
    return value


def _require_hex64(value: Any, name: str) -> str:
    if type(value) is not str or not _HEX64_RE.fullmatch(value):
        raise ValueError(f"{name} must be 64 lowercase hex characters")
    return value


def _require_canonical(value: Any) -> str:
    if type(value) is not str or not value or "\0" in value or _has_control_or_nul(value):
        raise ValueError("canonical must be a non-empty string without control characters")
    return value


def _require_target(value: Any) -> str:
    norm = host_policy._validate_profile_id(value)
    if norm is None or norm != value:
        raise ValueError(f"target must be a canonical profile id, got {value!r}")
    return norm


# ── Wire codec v2 ───────────────────────────────────────────────────────────


def canonical_stale(episode_key: str) -> str:
    """Return canonical stale-check identity string (EpisodeIdentity.key)."""
    return _require_canonical(episode_key)


def canonical_h1(
    *,
    board: str,
    tenant: str | None,
    task: str,
    run: int,
    handoff_id: str,
    attempt_number: int,
) -> str:
    """Return canonical H1 JSON tuple [board, tenant, task, run, handoff_id, attempt_number]."""
    if type(board) is not str or not board or _has_control_or_nul(board):
        raise ValueError("board must be a non-empty string")
    if tenant is not None and (type(tenant) is not str or not tenant or _has_control_or_nul(tenant)):
        raise ValueError("tenant must be None or a non-empty string")
    if type(task) is not str or not task or _has_control_or_nul(task):
        raise ValueError("task must be a non-empty string")
    if type(run) is not int or run <= 0:
        raise ValueError("run must be a positive integer")
    if type(handoff_id) is not str or not handoff_id or _has_control_or_nul(handoff_id):
        raise ValueError("handoff_id must be a non-empty string")
    if type(attempt_number) is not int or attempt_number <= 0:
        raise ValueError("attempt_number must be a positive integer")
    return json.dumps(
        [board, tenant, task, run, handoff_id, attempt_number],
        separators=(",", ":"),
        ensure_ascii=True,
    )


def compute_loc(*, canonical: str, target: str, nonce: str) -> str:
    """Compute target-bound 32-hex v2 locator digest."""
    clean_can = _require_canonical(canonical)
    clean_target = _require_target(target)
    clean_nonce = _require_hex32(nonce, "nonce")
    raw = f"{LOC_DOMAIN}\0{clean_can}\0{clean_target}\0{clean_nonce}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:32]


def compute_receipt(*, canonical: str, target: str, nonce: str) -> str:
    """Compute target-bound 64-hex v2 receipt digest."""
    clean_can = _require_canonical(canonical)
    clean_target = _require_target(target)
    clean_nonce = _require_hex32(nonce, "nonce")
    raw = f"{RECEIPT_DOMAIN}\0{clean_can}\0{clean_target}\0{clean_nonce}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def format_check_payload(
    *,
    kind: str,
    nonce: str,
    loc: str,
    orch: str | None = None,
    src: str | None = None,
) -> str:
    """Format the single-line v2 KMW-CHECK payload."""
    clean_nonce = _require_hex32(nonce, "nonce")
    clean_loc = _require_hex32(loc, "loc")
    if kind == "stale":
        if orch is not None or src is not None:
            raise ValueError('stale payload must not specify an observer')
        line = f"{PAYLOAD_PREFIX} kind=stale nonce={clean_nonce} loc={clean_loc}"
    elif kind == "h1":
        if orch is not None or src is not None:
            raise ValueError("h1 payload must not carry orch or src")
        line = f"{PAYLOAD_PREFIX} kind=h1 nonce={clean_nonce} loc={clean_loc}"
    else:
        raise ValueError(f"unsupported payload kind: {kind!r}")
    return line


def parse_check_payload(line: Any) -> ParsedCheckPayload | None:
    """Strict exact-line parser for v2 KMW-CHECK payloads. Never loosens the match."""
    if type(line) is not str or not line:
        return None
    if "\n" in line or "\r" in line or "\0" in line:
        return None

    m_stale = _STALE_PAYLOAD_RE.fullmatch(line)
    if m_stale is not None:
        nonce, loc = m_stale.groups()
        return ParsedCheckPayload(kind="stale", nonce=nonce, loc=loc)

    m_h1 = _H1_PAYLOAD_RE.fullmatch(line)
    if m_h1 is not None:
        nonce, loc = m_h1.groups()
        expected = format_check_payload(kind="h1", nonce=nonce, loc=loc)
        if expected != line:
            return None
        return ParsedCheckPayload(kind="h1", nonce=nonce, loc=loc)

    return None


def format_receipt_line(receipt: str) -> str:
    """Format the exact KMW-RECEIPT/2 reply line."""
    clean = _require_hex64(receipt, "receipt")
    return f"{RECEIPT_PREFIX} {clean}"


def verify_receipt_response(
    assistant_response: Any,
    *,
    expected_receipt: str,
    nonce: str,
) -> watchdog.DeliveryOutcome:
    """Verify post_llm_call assistant_response contains exactly one matching KMW-RECEIPT/2 line."""
    clean_expected = _require_hex64(expected_receipt, "expected_receipt")
    clean_nonce = _require_hex32(nonce, "nonce")
    if type(assistant_response) is not str or not assistant_response:
        return watchdog.DeliveryOutcome(
            status="unknown",
            proven_non_send=False,
            reason="missing_receipt_line",
            malformed_receipt=False,
            live_receipt=False,
        )

    candidates = [
        ln
        for ln in assistant_response.splitlines()
        if ln.strip().startswith(RECEIPT_PREFIX)
    ]
    if len(candidates) == 0:
        return watchdog.DeliveryOutcome(
            status="unknown",
            proven_non_send=False,
            reason="missing_receipt_line",
            malformed_receipt=False,
            live_receipt=False,
        )
    if len(candidates) > 1:
        return watchdog.DeliveryOutcome(
            status="unknown",
            proven_non_send=False,
            reason="duplicate_receipt_line",
            malformed_receipt=True,
            live_receipt=False,
        )

    line = candidates[0]
    m = _RECEIPT_EXACT_RE.fullmatch(line)
    if m is None:
        return watchdog.DeliveryOutcome(
            status="unknown",
            proven_non_send=False,
            reason="malformed_receipt_line",
            malformed_receipt=True,
            live_receipt=False,
        )
    if not hmac.compare_digest(m.group(1), clean_expected):
        return watchdog.DeliveryOutcome(
            status="unknown",
            proven_non_send=False,
            reason="mismatched_receipt_line",
            malformed_receipt=True,
            live_receipt=False,
        )
    return watchdog.DeliveryOutcome(
        status="accepted",
        receipt_id=clean_expected,
        send_nonce=clean_nonce,
        proven_non_send=False,
        reason="ok",
        malformed_receipt=False,
        live_receipt=True,
    )


def _validate_self_delivery_runtime(
    raw_self_delivery: Any,
    *,
    owner: str,
) -> tuple[host_policy.SelfDeliveryConfig | None, str | None, str | None]:
    """Validate self_delivery config (SelfDeliveryConfig or raw mapping) at sink/guard time."""
    if raw_self_delivery is None:
        return (None, "self_delivery_unconfigured", "self_delivery_absent")
    if isinstance(raw_self_delivery, host_policy.SelfDeliveryConfig):
        origin_map: Any = raw_self_delivery.origin
        sd_payload: Any = {"origin": origin_map}
    elif isinstance(raw_self_delivery, Mapping):
        if "origin" not in raw_self_delivery or raw_self_delivery.get("origin") is None:
            return (None, "self_delivery_unconfigured", "self_delivery_origin_absent")
        sd_payload = raw_self_delivery
    else:
        return (None, "self_delivery_origin_invalid", "self_delivery_not_mapping")

    cfg, err_reason, err_detail = host_policy._validate_self_delivery(sd_payload, owner=owner)
    if err_reason is not None or cfg is None:
        return (None, err_reason or "self_delivery_origin_invalid", err_detail)
    return (cfg, None, None)


def persist_h1_producer_outcome(
    request: watchdog.DeliveryRequest,
    outcome: watchdog.DeliveryOutcome,
    *,
    now_ts: int | float | None,
    open_board_store: Callable[..., host_store.BoardStore],
    held_activity_accessor: Callable[[str], handoff.SQLiteHandoffStore | None] | None = None,
) -> None:
    """Persist attempt-bound H1 delivery outcome to activity.db before returning."""
    if (
        request.kind != "h1_reminder"
        or not isinstance(request.handoff_id, str)
        or not request.handoff_id
        or type(request.attempt_id) is not int
        or request.attempt_id <= 0
        or type(request.attempt_number) is not int
        or request.attempt_number <= 0
        or not isinstance(request.tenant, str)
        or not request.tenant
    ):
        return
    if (
        outcome.status == "accepted"
        and not outcome.malformed_receipt
        and type(outcome.send_nonce) is str
        and outcome.send_nonce == request.send_nonce
        and type(outcome.receipt_id) is str
        and bool(outcome.receipt_id.strip())
    ):
        persisted_outcome = "delivered_unacked"
        proven_non_send = False
    elif (
        outcome.status in ("route_unavailable", "transient_non_send", "missing_auth_or_config")
        and outcome.proven_non_send is True
    ):
        persisted_outcome = "failed"
        proven_non_send = True
    else:
        persisted_outcome = "unknown"
        proven_non_send = False

    if now_ts is None:
        return
    held_act = (
        held_activity_accessor(request.board_identity)
        if held_activity_accessor is not None
        else None
    )
    temp_store: host_store.BoardStore | None = None
    activity_store = held_act
    try:
        if activity_store is None:
            try:
                temp_store = open_board_store(
                    request.board_identity,
                    open_ledger=False,
                    open_activity=True,
                    open_receiver=False,
                )
                activity_store = temp_store.activity_store
            except Exception:
                return
        if activity_store is None:
            return
        persist_fn = getattr(activity_store, "record_producer_attempt_outcome", None)
        if not callable(persist_fn):
            return
        persist_fn(
            board_id=request.board_identity,
            tenant_id=request.tenant,
            task_id=request.task_id,
            manual_run_id=request.run_id,
            handoff_id=request.handoff_id,
            attempt_id=request.attempt_id,
            attempt_number=request.attempt_number,
            outcome=persisted_outcome,
            proven_non_send=proven_non_send,
            recorded_at=int(now_ts),
            detail=(outcome.reason or outcome.status)[: handoff.MAX_SUMMARY_LEN],
        )
    except Exception:
        return
    finally:
        if temp_store is not None:
            temp_store.close()


# ── Per-instance in-process delivery controller ───────────────────────────────


class HostDelivery:
    """Per-instance in-process delivery route, sink, local pre_llm_call guard, and post_llm_call observer.

    All state is strictly per instance (never module-global).
    """

    def __init__(
        self,
        *,
        scope: host_policy.PluginScope,
        self_delivery: host_policy.SelfDeliveryConfig | Mapping[str, Any] | None,
        orchestrator_resolver: Any | None = None,
        clock: Callable[[], int | float] | None = None,
        stop_predicate: Callable[[], bool] | None = None,
        scope_checker: Callable[..., host_policy.ScopeCheckResult] | None = None,
        policy_loader: Callable[[], host_policy.PolicyLoadResult] | None = None,
        snapshot_reader: Callable[[str], tuple[card_predicate.CardSnapshot, ...]] | None = None,
        open_board_store: Callable[..., host_store.BoardStore] | None = None,
        held_service_accessor: Callable[[str], handoff.OfflineHandoffService | None] | None = None,
        held_activity_accessor: Callable[[str], handoff.SQLiteHandoffStore | None] | None = None,
        get_session_env: Callable[[str, str], str] | None = None,
        wait_timeout_seconds: float = DEFAULT_WAIT_TIMEOUT_SECONDS,
    ) -> None:
        if not isinstance(scope, host_policy.PluginScope):
            raise TypeError("scope must be a host_policy.PluginScope")
        if stop_predicate is not None and not callable(stop_predicate):
            raise TypeError("stop_predicate must be callable or None")
        if not _is_positive_finite(wait_timeout_seconds):
            raise ValueError("wait_timeout_seconds must be positive and finite")

        self._scope = scope
        self._self_delivery = self_delivery
        self._adapters: dict[str, Any] | None = None
        self._orchestrator_resolver = (
            host_policy.build_root_orchestrator_resolver()
            if orchestrator_resolver is None
            else orchestrator_resolver
        )
        self._clock: Callable[[], int | float] = time.time if clock is None else clock
        self._stop_predicate = stop_predicate
        self._scope_checker = scope_checker
        self._policy_loader = policy_loader
        self._snapshot_reader = (
            host_board.read_board_snapshots if snapshot_reader is None else snapshot_reader
        )
        self._open_board_store = (
            host_store.open_board_store if open_board_store is None else open_board_store
        )
        self._held_service_accessor = held_service_accessor
        self._held_activity_accessor = held_activity_accessor
        self._get_session_env = (
            _gateway_session_context.get_session_env
            if get_session_env is None
            else get_session_env
        )
        self._wait_timeout_seconds = float(wait_timeout_seconds)

        self._lock = threading.Lock()
        self._pending: dict[str, _PendingDelivery] = {}
        self._armed_turns: dict[tuple[str, str], str] = {}
        self._inspection_slots: dict[tuple[str, str, str, str, str, int], _InspectionSlot] = {}
        self._board_deliveries: dict[str, list[dict[str, Any]]] = {}
        self._board_deliveries_dropped: dict[str, int] = {}

    @property
    def owner(self) -> str | None:
        return self._scope.owner

    def _is_stopped(self) -> bool:
        if self._stop_predicate is None:
            return False
        try:
            return bool(self._stop_predicate())
        except Exception:
            return True

    def _safe_now(self) -> float | None:
        try:
            raw = self._clock()
        except Exception:
            return None
        if not _is_positive_finite(raw):
            return None
        return float(raw)

    def _check_scope(self, *, check_session: bool) -> host_policy.ScopeCheckResult:
        if self._scope_checker is not None:
            try:
                return self._scope_checker(
                    self._scope,
                    at_register=False,
                    check_session=check_session,
                )
            except TypeError:
                return self._scope_checker(self._scope)
        return host_policy.scope_ok(
            self._scope,
            at_register=False,
            check_session=check_session,
        )

    def _load_policy(self) -> host_policy.PolicyLoadResult:
        if self._policy_loader is not None:
            return self._policy_loader()
        return host_policy.load_policy(
            self._scope,
            at_register=False,
            check_session=True,
        )

    def _is_board_held(self, board: str) -> bool:
        """Return True iff this instance currently holds `board` via its wired held accessors."""
        service_accessor = self._held_service_accessor
        activity_accessor = self._held_activity_accessor
        if service_accessor is None and activity_accessor is None:
            return False
        if service_accessor is not None:
            try:
                if service_accessor(board) is None:
                    return False
            except Exception:
                return False
        if activity_accessor is not None:
            try:
                if activity_accessor(board) is None:
                    return False
            except Exception:
                return False
        return True

    def _record_delivery_event(
        self,
        *,
        request: watchdog.DeliveryRequest,
        target: str | None,
        source: str | None,
        status: str,
        reason: str,
        detail: str | None = None,
    ) -> None:
        """Record target delivery metadata in log and per-board scan-status buffer.

        Strictly omits nonce, loc, and receipt from both logs and scan-status entries.
        """
        entry: dict[str, Any] = {
            "kind": request.kind,
            "board": request.board_identity,
            "task": request.task_id,
            "run": request.run_id,
            "target": target,
            "status": status,
            "reason": reason,
        }
        if request.kind == "stale_card":
            entry["episode_key"] = request.episode_key
            if source is not None:
                entry["source"] = source
        elif request.kind == "h1_reminder":
            entry["handoff_id"] = request.handoff_id
            entry["attempt_number"] = request.attempt_number
        if detail is not None:
            entry["detail"] = detail

        is_held = self._is_board_held(request.board_identity)
        dropped_total = 0
        with self._lock:
            buf = self._board_deliveries.setdefault(request.board_identity, [])
            buf.append(entry)
            if is_held:
                self._board_deliveries_dropped.pop(request.board_identity, None)
            else:
                overflow = len(buf) - MAX_BOARD_DELIVERY_RECORDS
                if overflow > 0:
                    del buf[:overflow]
                    dropped_total = (
                        self._board_deliveries_dropped.get(request.board_identity, 0)
                        + overflow
                    )
                    self._board_deliveries_dropped[request.board_identity] = dropped_total
        if dropped_total > 0:
            logger.warning(
                "host_delivery board_deliveries cap reached: board=%s cap=%d dropped=%d",
                request.board_identity,
                MAX_BOARD_DELIVERY_RECORDS,
                dropped_total,
            )

        if request.kind == "stale_card":
            logger.info(
                "host_delivery kind=%s board=%s task=%s run=%s episode_key=%s target=%s source=%s status=%s reason=%s detail=%s",
                request.kind,
                request.board_identity,
                request.task_id,
                request.run_id,
                request.episode_key,
                target,
                source,
                status,
                reason,
                detail,
            )
        else:
            logger.info(
                "host_delivery kind=%s board=%s task=%s run=%s handoff_id=%s attempt_number=%s target=%s status=%s reason=%s detail=%s",
                request.kind,
                request.board_identity,
                request.task_id,
                request.run_id,
                request.handoff_id,
                request.attempt_number,
                target,
                status,
                reason,
                detail,
            )

    def drain_board_deliveries(self, board: str) -> list[dict[str, Any]]:
        """Pop and return buffered delivery records for `board` (written to scan-status.json by driver)."""
        with self._lock:
            items = self._board_deliveries.pop(board, [])
            self._board_deliveries_dropped.pop(board, None)
        return [dict(item) for item in items]

    def peek_board_deliveries(self, board: str) -> list[dict[str, Any]]:
        """Read-only copy of buffered delivery records for `board`."""
        with self._lock:
            items = self._board_deliveries.get(board, [])
            return [dict(item) for item in items]

    # ── Route resolver ──────────────────────────────────────────────────────

    def resolve_route(
        self,
        expected_assignee: str,
        board_identity: str,
        tenant: str | None,
        task_id: str,
        run_id: int,
    ) -> watchdog.VerifiedAssigneeRoute:
        """Per-instance route resolver: reads no config and makes no routing decision."""
        del board_identity, tenant, task_id, run_id
        return watchdog.VerifiedAssigneeRoute(
            assignee_id=expected_assignee,
            route_id="self",
            channel="inject",
            authority_verified=True,
        )

    def _claim_session(self, board, tenant, task, run, owner, *, expected_expiry=None):
        from gateway.session import parse_session_key
        from session_keys import profile_from_session_key

        if tenant is None or self._orchestrator_resolver.resolve(board).status != 'mapped':
            return None
        with host_board.open_readonly_board_connection(board) as conn:
            row = conn.execute(
                "SELECT r.metadata, r.claim_expires FROM tasks t JOIN task_runs r ON r.id=t.current_run_id "
                "WHERE t.id=? AND r.task_id=t.id AND r.id=? AND t.tenant=? "
                "AND t.assignee=? AND r.profile=t.assignee AND t.claim_lock=? AND r.claim_lock=t.claim_lock "
                "AND t.status='running' AND r.status='running' AND r.ended_at IS NULL "
                "AND t.worker_pid IS NULL AND r.worker_pid IS NULL "
                "AND typeof(t.claim_expires)='integer' AND t.claim_expires=r.claim_expires "
                "AND r.claim_expires>r.started_at AND r.started_at>0",
                (task, run, tenant, owner, 'manual:' + owner),
            ).fetchone()
        if not row or not row[0] or (expected_expiry is not None and row[1] != expected_expiry):
            return None
        try:
            metadata = json.loads(row[0])
        except (TypeError, ValueError):
            return None
        binding = metadata.get('manual_session') if isinstance(metadata, dict) else None
        if (isinstance(binding, list) and len(binding) == 3
                and all(type(v) is str and v and v == v.strip() and v.isprintable() for v in binding)
                and profile_from_session_key(binding[0]) == owner
                and (parse_session_key(binding[0]) or {}).get('platform') == binding[2]):
            return tuple(binding)
        return None

    # ── Delivery sink ───────────────────────────────────────────────────────

    def deliver(self, request: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
        """In-process delivery sink with strict pre-check order, target binding, and 240 s receipt wait."""
        if not isinstance(request, watchdog.DeliveryRequest):
            return watchdog.DeliveryOutcome(
                status="route_unavailable",
                proven_non_send=True,
                reason="invalid_delivery_request",
                live_receipt=False,
            )

        def _refuse(
            reason: str,
            *,
            target: str | None = None,
            source: str | None = None,
            detail: str | None = None,
            persist_outcome: bool = True,
            transient: bool = False,
        ) -> watchdog.DeliveryOutcome:
            out = watchdog.DeliveryOutcome(
                status="transient_non_send" if transient else "route_unavailable",
                proven_non_send=True,
                reason=reason,
                live_receipt=False,
            )
            if persist_outcome:
                self._persist_h1_producer_outcome(request, out)
            self._record_delivery_event(
                request=request,
                target=target,
                source=source,
                status=out.status,
                reason=out.reason,
                detail=detail,
            )
            return out

        # Pre-check 1: engine stop predicate FIRST, before every other pre-check.
        if self._is_stopped():
            return _refuse(
                "instance_stopped",
                target=self._scope.owner,
                persist_outcome=False,
            )

        # Pre-check 2: scope_ok() (1)-(4) with real reader.
        sres = self._check_scope(check_session=False)
        if not sres.ok or sres.owner is None:
            return _refuse(sres.reason, target=sres.owner or self._scope.owner, detail=sres.detail)
        owner = sres.owner

        # Pre-check 3: self_delivery_* validation.
        sd_cfg, sd_err, sd_detail = _validate_self_delivery_runtime(
            self._self_delivery,
            owner=owner,
        )
        if request.kind == 'h1_reminder' and (sd_err is not None or sd_cfg is None):
            return _refuse(sd_err or "self_delivery_unconfigured", target=owner, detail=sd_detail)

        # Pre-check 4: gateway_injection_not_consented (owner home via ctx._gateway_injection_allowed).
        allow_fn = getattr(self._scope.ctx, "_gateway_injection_allowed", None)
        if not callable(allow_fn):
            return _refuse("gateway_injection_not_consented", target=owner, detail="method_missing")
        try:
            consented = allow_fn() is True
        except Exception as exc:
            return _refuse(
                "gateway_injection_not_consented",
                target=owner,
                detail=f"consent_error:{type(exc).__name__}",
            )
        if not consented:
            return _refuse("gateway_injection_not_consented", target=owner)

        # Pre-check 5: gateway_injection_unavailable (ctx.process_role() == "gateway").
        role_fn = getattr(self._scope.ctx, "process_role", None)
        if not callable(role_fn):
            return _refuse("gateway_injection_unavailable", target=owner, detail="process_role_missing")
        try:
            role = role_fn()
        except Exception as exc:
            return _refuse(
                "gateway_injection_unavailable",
                target=owner,
                detail=f"process_role_error:{type(exc).__name__}",
            )
        if role != "gateway":
            return _refuse(
                "gateway_injection_unavailable",
                target=owner,
                detail=f"process_role={role!r}",
            )

        # Pre-check 6: target decision & revalidation.
        target: str
        orch: str | None = None
        src: str | None = None
        payload_kind: str
        canonical: str
        card_assignee: str | None = None

        session = None
        if request.kind == "stale_card":
            if request.recipient_id != owner:
                return _refuse('target_not_owner', target=request.recipient_id)
            policy = self._load_policy().policy
            if not policy or card_predicate.ApprovedBoardScope(request.board_identity, request.tenant) not in policy.approved_scopes():
                return _refuse('unapproved_board_or_tenant', target=owner)
            try:
                session = self._claim_session(request.board_identity, request.tenant, request.task_id, request.run_id, owner)
            except (sqlite3.OperationalError, host_board.HostBoardError) as exc:
                error = exc
                if isinstance(exc, host_board.HostBoardError):
                    if exc.code != 'snapshot_unavailable':
                        raise
                    error = exc.__cause__
                # Extended SQLite codes keep the primary result in the low byte.
                if (not isinstance(error, sqlite3.OperationalError)
                        or getattr(error, 'sqlite_errorcode', 0) & 0xff not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)):
                    raise
                return _refuse('claim_session_busy', target=owner, transient=True)
            if session is None:
                return _refuse('claim_session_unavailable', target=owner)
            target = owner
            payload_kind = "stale"
            card_assignee = request.recipient_id
            try:
                canonical = canonical_stale(request.episode_key or "")
            except ValueError as exc:
                return _refuse("invalid_canonical", target=target, source=src, detail=str(exc))
        elif request.kind == "h1_reminder":
            if request.recipient_id != owner:
                return _refuse(
                    "target_not_owner",
                    target=request.recipient_id,
                    detail=f"recipient={request.recipient_id}!=owner={owner}",
                )
            target = owner
            payload_kind = "h1"
            try:
                canonical = canonical_h1(
                    board=request.board_identity,
                    tenant=request.tenant,
                    task=request.task_id,
                    run=request.run_id,
                    handoff_id=request.handoff_id or "",
                    attempt_number=request.attempt_number or 0,
                )
            except ValueError as exc:
                return _refuse("invalid_canonical", target=target, detail=str(exc))
        else:
            return _refuse("invalid_request_kind", target=owner, detail=f"kind={request.kind!r}")

        try:
            nonce = _require_hex32(request.send_nonce, "send_nonce")
            loc = compute_loc(canonical=canonical, target=target, nonce=nonce)
            expected_receipt = compute_receipt(canonical=canonical, target=target, nonce=nonce)
            payload = format_check_payload(
                kind=payload_kind,
                nonce=nonce,
                loc=loc,
                orch=orch,
                src=src,
            )
        except ValueError as exc:
            return _refuse("invalid_wire_payload", target=target, source=src, detail=str(exc))

        platform = session[2] if session is not None else sd_cfg.platform
        if (self._adapters is not None
                and not getattr(self._adapters.get(platform), 'is_connected', False)):
            return _refuse('gateway_injection_unavailable', target=target, source=src, transient=True)
        inject_fn = getattr(self._scope.ctx, "inject_message", None)
        if not callable(inject_fn):
            return _refuse("gateway_injection_unavailable", target=target, source=src, detail="inject_message_missing")

        # Only a pre-call absence proves we did not submit. The host also maps
        # scheduler exceptions to False, even when submission is uncertain.
        manager = getattr(self._scope.ctx, "_manager", None)
        if getattr(manager, "has_gateway_message_injector", None) is False:
            return _refuse("gateway_injection_unavailable", target=target, source=src, transient=True)

        pending = _PendingDelivery(
            nonce=nonce,
            kind=payload_kind,
            request_kind=request.kind,
            board=request.board_identity,
            tenant=request.tenant,
            task_id=request.task_id,
            run_id=request.run_id,
            canonical=canonical,
            target=target,
            card_assignee=card_assignee,
            handoff_id=request.handoff_id,
            attempt_number=request.attempt_number,
            orch=orch,
            src=src,
            payload=payload,
            loc=loc,
            expected_receipt=expected_receipt,
            event=threading.Event(),
            session=session,
        )

        # Step 1: register in this instance's self-pending table.
        with self._lock:
            if nonce in self._pending:
                return _refuse("duplicate_pending_nonce", target=target, source=src)
            self._pending[nonce] = pending

        outcome: watchdog.DeliveryOutcome
        try:
            # Send only the opaque locator. Resolve the card inside the bound turn.
            try:
                if session is not None:
                    injected = inject_fn(payload, session_key=session[0])
                else:
                    injected = inject_fn(payload, origin=dict(sd_cfg.origin))
            except Exception as exc:
                outcome = watchdog.DeliveryOutcome(
                    status="unknown",
                    proven_non_send=False,
                    reason=f"inject_exception:{type(exc).__name__}",
                    live_receipt=False,
                )
            else:
                if injected is False:
                    outcome = watchdog.DeliveryOutcome(
                        status="unknown",
                        proven_non_send=False,
                        reason="inject_returned_false",
                        live_receipt=False,
                    )
                elif injected is True:
                    pending.event.wait(timeout=self._wait_timeout_seconds)
                    with self._lock:
                        if pending.outcome is not None:
                            outcome = pending.outcome
                        else:
                            outcome = watchdog.DeliveryOutcome(
                                status="unknown",
                                proven_non_send=False,
                                reason="local_receipt_timeout",
                                live_receipt=False,
                            )
                else:
                    outcome = watchdog.DeliveryOutcome(
                        status="unknown",
                        proven_non_send=False,
                        reason=f"inject_malformed_return:{type(injected).__name__}",
                        live_receipt=False,
                    )
        finally:
            # Step 3: always clean up self-pending and armed-turn table entries.
            with self._lock:
                self._pending.pop(nonce, None)
                if pending.armed_session_id is not None and pending.armed_turn_id is not None:
                    arm_key = (pending.armed_session_id, pending.armed_turn_id)
                    if self._armed_turns.get(arm_key) == nonce:
                        self._armed_turns.pop(arm_key, None)

        self._persist_h1_producer_outcome(request, outcome)
        self._record_delivery_event(
            request=request,
            target=target,
            source=src,
            status=outcome.status,
            reason=outcome.reason,
        )
        return outcome

    def _persist_h1_producer_outcome(
        self,
        request: watchdog.DeliveryRequest,
        outcome: watchdog.DeliveryOutcome,
    ) -> None:
        """Persist attempt-bound H1 delivery outcome to activity.db before returning."""
        persist_h1_producer_outcome(
            request,
            outcome,
            now_ts=self._safe_now(),
            open_board_store=self._open_board_store,
            held_activity_accessor=self._held_activity_accessor,
        )

    # ── Local guard (pre_llm_call) ──────────────────────────────────────────

    def _insert_receiver_nonce(
        self,
        *,
        board: str,
        nonce: str,
        loc: str,
        target: str,
        session_id: str,
        now_int: int,
    ) -> tuple[bool, str]:
        """Insert single-use nonce into <leaf>/receiver.db with 900 s expiry."""
        try:
            with self._open_board_store(
                board,
                open_ledger=False,
                open_activity=False,
                open_receiver=True,
            ) as store:
                conn = store.receiver_conn
                if conn is None:
                    return (False, "receiver_conn_missing")
                try:
                    conn.execute(
                        """
                        INSERT INTO seen_checks (nonce, loc, assignee, session_id, first_seen, expires_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            nonce,
                            loc,
                            target,
                            session_id,
                            now_int,
                            now_int + RECEIVER_NONCE_TTL_SECONDS,
                        ),
                    )
                    conn.commit()
                    return (True, "ok")
                except sqlite3.IntegrityError:
                    if conn.in_transaction:
                        conn.rollback()
                    return (False, "nonce_already_seen")
                except sqlite3.Error:
                    if conn.in_transaction:
                        conn.rollback()
                    return (False, "receiver_db_error")
        except Exception:
            return (False, "receiver_store_unavailable")

    def _verify_stale_match(
        self,
        *,
        board: str,
        owner: str,
        parsed: ParsedCheckPayload,
        policy: host_policy.HostPolicy,
        fresh_snaps: tuple[card_predicate.CardSnapshot, ...],
        activity_store: handoff.SQLiteHandoffStore | None,
        now_ts: float,
    ) -> tuple[card_predicate.CardSnapshot, card_predicate.CardDecision] | None:
        if activity_store is None:
            return None

        h1_runtimes: tuple[watchdog.OfflineH1Runtime, ...] = ()
        if activity_store is not None:
            eval_service = handoff.OfflineHandoffService(
                activity_store,
                _ClockAdapter(self._clock),
                reminder_recipient=owner,
            )
            h1_runtimes = (
                watchdog.OfflineH1Runtime(
                    service=eval_service,
                    principal_resolver=lambda: None,
                ),
            )

        approved_scopes = policy.approved_scopes()
        matches: list[tuple[card_predicate.CardSnapshot, card_predicate.CardDecision]] = []
        for snap in fresh_snaps:
            dec = watchdog.evaluate_card_with_activity(
                snap,
                now_ts=now_ts,
                approved_scopes=approved_scopes,
                h1_runtimes=h1_runtimes,
            )
            if not dec.eligible or dec.episode is None:
                continue
            cand_loc = compute_loc(
                canonical=dec.episode.key,
                target=owner,
                nonce=parsed.nonce,
            )
            if hmac.compare_digest(cand_loc, parsed.loc):
                matches.append((snap, dec))
        if len(matches) != 1:
            return None
        return matches[0]

    def _verify_h1_match(
        self,
        *,
        board: str,
        owner: str,
        parsed: ParsedCheckPayload,
        policy: host_policy.HostPolicy,
        fresh_snaps: tuple[card_predicate.CardSnapshot, ...],
        activity_store: handoff.SQLiteHandoffStore | None,
    ) -> tuple[card_predicate.CardSnapshot, handoff.ReplayedHandoff, handoff.RetryAttempt] | None:
        if activity_store is None:
            return None
        svc = handoff.OfflineHandoffService(
            activity_store,
            _ClockAdapter(self._clock),
            reminder_recipient=owner,
        )
        matches: list[tuple[card_predicate.CardSnapshot, handoff.ReplayedHandoff, handoff.RetryAttempt]] = []
        for snap in fresh_snaps:
            if snap.board_identity != board or snap.board_archived:
                continue
            task = snap.task
            if task.status != "running":
                continue
            tenant = task.tenant
            if type(tenant) is not str or not tenant.strip():
                continue
            bpol = policy.find_board_entry(board, tenant)
            if bpol is None or bpol.tenant is None:
                continue
            run_id = task.current_run_id
            if type(run_id) is not int or run_id <= 0:
                continue
            assignee = task.assignee
            if type(assignee) is not str or not assignee.strip():
                continue

            read_ctx = handoff.PrincipalContext(
                principal_id=assignee,
                scope=handoff.Scope(
                    board_id=board,
                    tenant_id=tenant,
                    task_id=task.id,
                    manual_run_id=run_id,
                ),
                persona_id=None,
            )
            try:
                pending_handoffs = svc.list_pending_sent_handoffs(read_ctx)
            except handoff.HandoffError:
                continue
            for item in pending_handoffs:
                if item.acked or item.recipient_id != owner or item.manual_run_id != run_id:
                    continue
                try:
                    attempts = activity_store.list_attempts(item.handoff_id)
                except Exception:
                    continue
                for att in attempts:
                    if att.status != "in_flight":
                        continue
                    try:
                        c_h1 = canonical_h1(
                            board=item.board_id,
                            tenant=item.tenant_id,
                            task=item.task_id,
                            run=item.manual_run_id,
                            handoff_id=item.handoff_id,
                            attempt_number=att.attempt_number,
                        )
                        cand_loc = compute_loc(
                            canonical=c_h1,
                            target=owner,
                            nonce=parsed.nonce,
                        )
                    except ValueError:
                        continue
                    if hmac.compare_digest(cand_loc, parsed.loc):
                        matches.append((snap, item, att))
        if len(matches) != 1:
            return None
        return matches[0]

    def _prepare_heartbeat_inspection(
        self,
        *,
        owner: str,
        board: str,
        snap: card_predicate.CardSnapshot,
        dec: card_predicate.CardDecision,
    ) -> tuple[tuple[str, str, str, str, str, int], handoff.SyntheticInspection] | None:
        """Read the assignee's inspection without granting a heartbeat slot."""
        if dec.episode is None or dec.episode.owner != owner:
            return
        tenant = snap.task.tenant
        if type(tenant) is not str or not tenant.strip():
            return
        try:
            sess_id = self._get_session_env(SESSION_ID_ENV, "")
        except Exception:
            return
        if type(sess_id) is not str or not sess_id.strip():
            return
        clean_sess_id = sess_id.strip()

        service = (
            self._held_service_accessor(board)
            if self._held_service_accessor is not None
            else None
        )
        if service is None:
            return

        hb_ctx = handoff.PrincipalContext(
            principal_id=owner,
            scope=handoff.Scope(
                board_id=board,
                tenant_id=tenant,
                task_id=dec.episode.task_id,
                manual_run_id=dec.episode.run_id,
            ),
            persona_id=None,
        )
        try:
            inspection = service.inspect_task_for_heartbeat(
                hb_ctx,
                summary=f"watchdog verified stale check board={board} task={dec.episode.task_id} run={dec.episode.run_id}",
            )
        except Exception:
            logger.debug(
                "local_guard heartbeat inspection skipped: board=%s task=%s owner=%s",
                board,
                dec.episode.task_id,
                owner,
            )
            return

        slot_key = (owner, clean_sess_id, board, tenant, dec.episode.task_id, dec.episode.run_id)
        return slot_key, inspection

    def consume_heartbeat_inspection(
        self,
        *,
        board: str,
        tenant: str,
        task_id: str,
        run_id: int,
    ) -> handoff.SyntheticInspection | None:
        """Consume single-use heartbeat inspection slot for current owner & HERMES_SESSION_ID."""
        sres = self._check_scope(check_session=True)
        if not sres.ok or sres.owner is None:
            return None
        owner = sres.owner
        try:
            sess_id = self._get_session_env(SESSION_ID_ENV, "")
        except Exception:
            return None
        if type(sess_id) is not str or not sess_id.strip():
            return None
        now_ts = self._safe_now()
        if now_ts is None:
            return None

        slot_key = (owner, sess_id.strip(), board, tenant, task_id, run_id)
        with self._lock:
            slot = self._inspection_slots.pop(slot_key, None)
        if slot is None:
            return None
        if now_ts >= slot.expires_at:
            return None
        return slot.inspection

    def make_inspection_resolver(
        self,
        *,
        board: str,
        tenant: str,
        task_id: str,
        run_id: int,
    ) -> Callable[[], handoff.SyntheticInspection | None]:
        """Build an inspection_resolver callable compatible with watchdog.OfflineH1Runtime."""

        def _resolve() -> handoff.SyntheticInspection | None:
            return self.consume_heartbeat_inspection(
                board=board,
                tenant=tenant,
                task_id=task_id,
                run_id=run_id,
            )

        return _resolve

    def on_pre_llm_call(
        self,
        *,
        session_id: Any = "",
        task_id: Any = "",
        turn_id: Any = "",
        user_message: Any = "",
        platform: Any = "",
        **kwargs: Any,
    ) -> dict[str, str] | None:
        """Local guard hook on pre_llm_call. Never returns {'action': 'block'}."""
        del task_id, kwargs
        try:
            # Fast silent exit for normal user turns that are not a v2 check payload.
            parsed = parse_check_payload(user_message)
            if parsed is None:
                return None

            # Condition 1: scope_ok() (1)-(5) including session profile.
            sres = self._check_scope(check_session=True)
            if not sres.ok or sres.owner is None:
                logger.warning("local_guard refused: reason=%s", sres.reason)
                return None
            owner = sres.owner

            # Condition 2: platform == origin.platform.
            sd_cfg, sd_err, _ = _validate_self_delivery_runtime(self._self_delivery, owner=owner)
            if parsed.kind == 'h1' and (sd_err is not None or sd_cfg is None):
                logger.warning("local_guard refused: reason=%s", sd_err or "self_delivery_unconfigured")
                return None
            if parsed.kind == 'h1' and (
                type(platform) is not str
                or not platform.strip()
                or platform.strip().lower() != sd_cfg.platform.strip().lower()
            ):
                logger.warning("local_guard refused: reason=platform_mismatch")
                return None

            # Require valid session_id and turn_id to correlate with post_llm_call.
            clean_sid = str(session_id).strip() if session_id is not None else ""
            clean_tid = str(turn_id).strip() if turn_id is not None else ""
            if not clean_sid or not clean_tid:
                logger.warning("local_guard refused: reason=missing_turn_identity")
                return None

            # Condition 3 & 4: nonce in this instance's self-pending table, not yet armed, exact payload match.
            with self._lock:
                pending = self._pending.get(parsed.nonce)
                if pending is None:
                    logger.warning("local_guard refused: reason=pending_not_found")
                    return None
                if pending.armed:
                    logger.warning("local_guard refused: reason=already_armed")
                    return None
                if pending.payload != user_message or pending.kind != parsed.kind:
                    logger.warning("local_guard refused: reason=payload_mismatch")
                    return None

            # Condition 5: bound target == owner, loc matches target-bound derivation.
            if pending.target != owner:
                logger.warning("local_guard refused: reason=target_not_owner")
                return None
            expected_loc = compute_loc(
                canonical=pending.canonical,
                target=owner,
                nonce=parsed.nonce,
            )
            if not (
                hmac.compare_digest(expected_loc, parsed.loc)
                and hmac.compare_digest(expected_loc, pending.loc)
            ):
                logger.warning("local_guard refused: reason=loc_mismatch")
                return None
            if parsed.kind == 'stale':
                ctx = _gateway_session_context
                bound = (ctx.bound_session_key(), ctx.bound_session_env(SESSION_ID_ENV),
                         ctx.bound_session_env('HERMES_SESSION_PLATFORM'))
                if (self._is_stopped() or pending.session != bound or session_id != bound[1]
                        or platform != bound[2] or self._scope.ctx._gateway_injection_allowed() is not True):
                    return None

            # Condition 6: fresh read-only snapshot + activity evaluation -> exactly one matching loc.
            now_ts = self._safe_now()
            if now_ts is None:
                logger.warning("local_guard refused: reason=invalid_clock")
                return None

            pol_res = self._load_policy()
            if not pol_res.ok or pol_res.policy is None or pol_res.policy.owner != owner:
                logger.warning("local_guard refused: reason=%s", pol_res.reason)
                return None
            policy = pol_res.policy

            fresh_snaps = tuple(self._snapshot_reader(pending.board))

            held_act = (
                self._held_activity_accessor(pending.board)
                if self._held_activity_accessor is not None
                else None
            )
            temp_store: host_store.BoardStore | None = None
            activity_store = held_act
            try:
                if activity_store is None:
                    try:
                        temp_store = self._open_board_store(
                            pending.board,
                            open_ledger=False,
                            open_activity=True,
                            open_receiver=False,
                        )
                        activity_store = temp_store.activity_store
                    except Exception:
                        activity_store = None

                safe_prompt: str
                matched_stale: tuple[card_predicate.CardSnapshot, card_predicate.CardDecision] | None = None
                if parsed.kind == "stale":
                    matched_stale = self._verify_stale_match(
                        board=pending.board,
                        owner=owner,
                        parsed=parsed,
                        policy=policy,
                        fresh_snaps=fresh_snaps,
                        activity_store=activity_store,
                        now_ts=now_ts,
                    )
                    if matched_stale is None:
                        logger.warning("local_guard refused: reason=stale_snapshot_mismatch")
                        return None
                    m_snap, m_dec = matched_stale
                    assert m_dec.episode is not None
                    expiry = m_snap.task.claim_expires_at
                    if (type(expiry) is not int or self._claim_session(
                            pending.board, pending.tenant, pending.task_id, pending.run_id,
                            owner, expected_expiry=expiry) != bound):
                        return None
                    safe_prompt = watchdog.build_safe_watchdog_prompt(
                        board_identity=m_dec.episode.board_identity,
                        task_id=m_dec.episode.task_id,
                        run_id=m_dec.episode.run_id,
                        assignee=m_dec.episode.owner,
                    )
                else:
                    matched_h1 = self._verify_h1_match(
                        board=pending.board,
                        owner=owner,
                        parsed=parsed,
                        policy=policy,
                        fresh_snaps=fresh_snaps,
                        activity_store=activity_store,
                    )
                    if matched_h1 is None:
                        logger.warning("local_guard refused: reason=h1_snapshot_mismatch")
                        return None
                    _m_snap, m_handoff, _m_att = matched_h1
                    safe_prompt = watchdog.build_safe_h1_reminder_prompt(
                        board_identity=m_handoff.board_id,
                        task_id=m_handoff.task_id,
                        run_id=m_handoff.manual_run_id,
                        handoff_id=m_handoff.handoff_id,
                        recipient_id=m_handoff.recipient_id,
                        report_kind=m_handoff.report_kind,
                    )
            finally:
                if temp_store is not None:
                    temp_store.close()

            # Condition 7: single-use nonce insert into <leaf>/receiver.db (900 s expiry).
            rec_ok, rec_reason = self._insert_receiver_nonce(
                board=pending.board,
                nonce=parsed.nonce,
                loc=parsed.loc,
                target=owner,
                session_id=clean_sid,
                now_int=int(now_ts),
            )
            if not rec_ok:
                logger.warning("local_guard refused: reason=%s", rec_reason)
                return None

            prepared = None
            if matched_stale is not None:
                now_ts = self._safe_now()
                if now_ts is None:
                    logger.warning("local_guard refused: reason=invalid_clock")
                    return None
                if expiry > now_ts:
                    prepared = self._prepare_heartbeat_inspection(
                        owner=owner, board=pending.board, snap=matched_stale[0], dec=matched_stale[1],
                    )

            # Arm (session_id, turn_id) -> nonce atomically.
            with self._lock:
                cur_pending = self._pending.get(parsed.nonce)
                if cur_pending is not pending or cur_pending.armed:
                    logger.warning("local_guard refused: reason=arm_race_lost")
                    return None
                if matched_stale is not None:
                    # Even a failed inspection may have waited on SQLite past expiry.
                    final_now = self._safe_now()
                    if final_now is None:
                        logger.warning("local_guard refused: reason=invalid_clock")
                        return None
                    if expiry <= max(now_ts, final_now):
                        safe_prompt = (
                            f'Manual Kanban watchdog check for board={pending.board} '
                            f'task_id={pending.task_id} run_id={pending.run_id} assignee={owner}.\n'
                            'Read-only: this claim expired. Inspect the card and current run only. '
                            'Do not continue, renew, reclaim, reassign, dispatch or change anything.'
                        )
                    elif prepared is not None:
                        slot_key, inspection = prepared
                        self._inspection_slots[slot_key] = _InspectionSlot(
                            inspection=inspection,
                            expires_at=min(expiry, final_now + HEARTBEAT_INSPECTION_TTL_SECONDS),
                        )
                cur_pending.armed = True
                cur_pending.armed_session_id = clean_sid
                cur_pending.armed_turn_id = clean_tid
                self._armed_turns[(clean_sid, clean_tid)] = parsed.nonce

                if parsed.kind == "stale" and matched_stale is not None:
                    # The hook has inspected the current episode. This is a local
                    # delivery receipt, not evidence of subsequent model actions.
                    pending.outcome = watchdog.DeliveryOutcome(
                        status='accepted', receipt_id=pending.expected_receipt,
                        send_nonce=pending.nonce, live_receipt=True, reason='owner_turn',
                    )
                    pending.event.set()
                    return {'context': safe_prompt}

            receipt = compute_receipt(
                canonical=pending.canonical,
                target=owner,
                nonce=parsed.nonce,
            )
            return {
                "context": f"{safe_prompt}\nReply with this exact line: {format_receipt_line(receipt)}"
            }
        except Exception:
            logger.warning("local_guard refused: reason=internal_error")
            return None

    # ── Receipt observer (post_llm_call) ────────────────────────────────────

    def on_post_llm_call(
        self,
        *,
        session_id: Any = "",
        turn_id: Any = "",
        assistant_response: Any = None,
        **kwargs: Any,
    ) -> None:
        """Receipt observer hook on post_llm_call: accepts ONLY on single exact KMW-RECEIPT/2 line."""
        del kwargs
        try:
            clean_sid = str(session_id).strip() if session_id is not None else ""
            clean_tid = str(turn_id).strip() if turn_id is not None else ""
            if not clean_sid or not clean_tid:
                return None

            with self._lock:
                nonce = self._armed_turns.pop((clean_sid, clean_tid), None)
                pending = self._pending.get(nonce) if nonce is not None else None
            if nonce is None or pending is None:
                return None

            sres = self._check_scope(check_session=True)
            if not sres.ok or sres.owner is None or sres.owner != pending.target:
                outcome = watchdog.DeliveryOutcome(
                    status="unknown",
                    proven_non_send=False,
                    reason=sres.reason if not sres.ok else "scope_owner_mismatch",
                    live_receipt=False,
                )
            else:
                expected_receipt = compute_receipt(
                    canonical=pending.canonical,
                    target=sres.owner,
                    nonce=nonce,
                )
                outcome = verify_receipt_response(
                    assistant_response,
                    expected_receipt=expected_receipt,
                    nonce=nonce,
                )

            with self._lock:
                if pending.outcome is None:
                    pending.outcome = outcome
                pending.event.set()
            return None
        except Exception:
            logger.warning("receipt_observer failed: reason=internal_error")
            return None


# ── Compat detectors for delivery host couplings ──────────────────────────────


def check_gateway_injection_allowed_compat(ctx: Any = None) -> tuple[bool, str]:
    """Verify private ctx._gateway_injection_allowed() seam."""
    if ctx is None:
        from hermes_cli import plugins_context as _pc

        fn = getattr(_pc.PluginContext, "_gateway_injection_allowed", None)
        if not callable(fn):
            return (False, "gateway_injection_allowed_incompatible")
        return (True, "ok")
    fn = getattr(ctx, "_gateway_injection_allowed", None)
    if not callable(fn):
        return (False, "gateway_injection_allowed_incompatible")
    try:
        inspect.signature(fn).bind()
        val = fn()
        if type(val) is not bool:
            return (False, "gateway_injection_allowed_incompatible")
    except Exception:
        return (False, "gateway_injection_allowed_incompatible")
    return (True, "ok")


def check_hooks_and_inject_compat(
    ctx: Any = None,
    plugins_module: Any = None,
) -> tuple[bool, str]:
    """Verify pre_llm_call/post_llm_call in VALID_HOOKS and publish_gateway_message_host/inject_message."""
    mod = _hermes_plugins if plugins_module is None else plugins_module
    valid_hooks = getattr(mod, "VALID_HOOKS", None)
    pub_fn = getattr(mod, "publish_gateway_message_host", None)
    if (
        not isinstance(valid_hooks, (set, frozenset))
        or "pre_llm_call" not in valid_hooks
        or "post_llm_call" not in valid_hooks
        or not callable(pub_fn)
    ):
        return (False, "hooks_or_inject_incompatible")
    if ctx is not None:
        if not callable(getattr(ctx, "inject_message", None)) or not callable(
            getattr(ctx, "register_hook", None)
        ):
            return (False, "ctx_hooks_or_inject_incompatible")
    return (True, "ok")


def check_redaction_compat(redact_module: Any = None) -> tuple[bool, str]:
    """Verify agent.redact.redact_for_egress and _KEY_KEYWORD_RE."""
    mod = _agent_redact if redact_module is None else redact_module
    fn = getattr(mod, "redact_for_egress", None)
    kw_re = getattr(mod, "_KEY_KEYWORD_RE", None)
    if not callable(fn) or kw_re is None or not callable(getattr(kw_re, "search", None)):
        return (False, "redaction_incompatible")
    sample = "KMW-CHECK/2 kind=stale nonce=0123456789abcdef0123456789abcdef loc=0123456789abcdef0123456789abcdef orch=orch src=base"
    try:
        if fn(sample) != sample:
            return (False, "redaction_altered_payload")
    except Exception:
        return (False, "redaction_incompatible")
    return (True, "ok")


def check_delivery_host_compat(ctx: Any = None) -> dict[str, tuple[bool, str]]:
    """Run all delivery host-coupling compat detectors."""
    return {
        "gateway_injection_allowed": check_gateway_injection_allowed_compat(ctx),
        "hooks_and_inject": check_hooks_and_inject_compat(ctx),
        "redaction": check_redaction_compat(),
    }
