"""Host driver engine and async cadence runner.

Implements one engine and async driver per plugin instance with explicit injectable
dependencies and zero module-global mutable state:
- Synchronous `HostDriverEngine.run_boards()` tick:
  * Re-checks `scope_ok()` before any config, policy, resolver, board, or lock read.
  * Runner path for boards mapped to `owner`: per-board `runner.lock` + `runner.json`,
    board identity verification, `task_state` projection (preserving stored run IDs
    for cards that left running), card-scoped `OfflineH1Runtime` minting (assignee gate
    built only after the dispatcher guard passes), `H1Coordinator.scan_once(respect_cadence=False)`,
    observation of `lease_lost` deferral, and per-held-board `scan-status.json`
    with orchestrator, source, and read-only `h1_recipient_not_served` entries.
  * Unheld H1 recipient path for policy slugs with a non-null tenant scope where
    this instance does not hold `runner.lock`: board read and identity checks,
    `sync_task_state` projection, narrow `NarrowH1ScanRuntime`, and
    `H1Coordinator.scan_h1_once(...)` with no runner lock, no ledger lease, no ledger
    connection, and no resolver call.
- `drain(slug)` and `shutdown()` delegate cleanly to `H1Coordinator.shutdown(...)`
  passing caller `now_ts` through unchanged and release `runner.lock` and close
  store connections only after a non-deferred drain.
- `HostAsyncDriver` executes cadence alignment and shutdown semantics: immediate first tick
  at `t0`, aligned 600 s cadence (`t0 + 600*k > now`) with no catch-up and no overlap,
  skip+log on scope/estop/overlap/disconnected, `asyncio.to_thread(engine.run_boards)`
  with owner contextvar propagation, and idempotent fence + unload drain.
- `wire_host_driver(ctx)` implements the platform-handler factory and single `host_unload`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
import inspect
import logging
import math
import sqlite3
import threading
import time
from typing import Any
import uuid

from gateway import status as _gateway_status

from . import card_predicate, handoff, host_board, host_delivery, host_policy, host_store, watchdog


logger = logging.getLogger(__name__)

CADENCE_SECONDS: float = 600.0
DRIVER_TASK_NAME: str = "kmw-runner"


def _is_positive_finite(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        numeric = float(value)
    except OverflowError:
        return False
    return math.isfinite(numeric) and numeric > 0.0


def _read_default_served_profiles() -> tuple[str, ...] | None:
    try:
        status = _gateway_status.read_runtime_status()
    except Exception:
        return None
    if not isinstance(status, Mapping):
        return None
    raw_served = status.get("served_profiles")
    if not isinstance(raw_served, (list, tuple)):
        return None
    out: list[str] = []
    for item in raw_served:
        if type(item) is str and item.strip():
            norm = item.strip().lower()
            if norm != "custom" and norm not in out:
                out.append(norm)
    return tuple(out)


class _ClockAdapter:
    """Adapter presenting a callable clock as an object with .now() -> int for OfflineHandoffService."""

    def __init__(self, clock_fn: Callable[[], int | float]) -> None:
        self._clock_fn = clock_fn

    def now(self) -> int:
        val = self._clock_fn()
        if not _is_positive_finite(val):
            raise ValueError(f"Clock returned invalid timestamp: {val!r}")
        return int(val)


@dataclass(frozen=True)
class CardH1MintResult:
    """Outcome of per-card OfflineH1Runtime minting for one board scan."""

    runtimes: tuple[watchdog.OfflineH1Runtime, ...]
    card_reasons: dict[str, str]
    gate_reason: str


@dataclass(frozen=True)
class ProjectionResult:
    """Outcome of task_state projection preserving stored run IDs for cards that left running."""

    projected_running: tuple[str, ...]
    projected_left_running: tuple[str, ...]
    refused_cards: dict[str, str]
    diagnostics: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "projected_running": list(self.projected_running),
            "projected_left_running": list(self.projected_left_running),
            "refused_cards": dict(self.refused_cards),
            "diagnostics": [dict(d) for d in self.diagnostics],
        }


class NarrowH1ScanRuntime:
    """Narrow scan runtime for H1Coordinator.scan_h1_once without ledger, lock, or resolver."""

    def __init__(
        self,
        *,
        clock: Callable[[], int | float],
        dispatcher_guard: Callable[[], tuple[bool, str]],
        route_resolver: Callable[
            [str, str, str | None, str, int], watchdog.VerifiedAssigneeRoute | None
        ]
        | None = None,
        delivery_sink: Callable[[watchdog.DeliveryRequest], watchdog.DeliveryOutcome]
        | None = None,
    ) -> None:
        if not callable(clock):
            raise TypeError("clock must be callable")
        if not callable(dispatcher_guard):
            raise TypeError("dispatcher_guard must be callable")
        if route_resolver is not None and not callable(route_resolver):
            raise TypeError("route_resolver must be callable or None")
        if delivery_sink is not None and not callable(delivery_sink):
            raise TypeError("delivery_sink must be callable or None")
        self._clock = clock
        self._dispatcher_guard = dispatcher_guard
        self._route_resolver = route_resolver
        self._delivery_sink = delivery_sink

    @property
    def has_delivery_sink(self) -> bool:
        return self._delivery_sink is not None

    def read_clock(self) -> float | None:
        try:
            now = self._clock()
        except Exception:
            return None
        if not _is_positive_finite(now):
            return None
        return float(now)

    def check_dispatcher_guard(self) -> tuple[bool, str]:
        try:
            res = self._dispatcher_guard()
        except Exception:
            return (False, "dispatcher_guard_error")
        if (
            not isinstance(res, tuple)
            or len(res) != 2
            or type(res[0]) is not bool
            or type(res[1]) is not str
        ):
            return (False, "dispatcher_guard_malformed")
        return res

    def resolve_verified_route(
        self,
        *,
        expected_assignee: str,
        board_identity: str,
        tenant: str | None,
        task_id: str,
        run_id: int,
    ) -> tuple[watchdog.VerifiedAssigneeRoute | None, str]:
        return watchdog.resolve_verified_route(
            self._route_resolver,
            expected_assignee=expected_assignee,
            board_identity=board_identity,
            tenant=tenant,
            task_id=task_id,
            run_id=run_id,
        )

    def deliver(self, request: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
        if self._delivery_sink is None:
            return watchdog.DeliveryOutcome(
                status="route_unavailable",
                proven_non_send=True,
                reason=watchdog.ROUTE_UNAVAILABLE_DETAIL,
                live_receipt=False,
            )
        return self._delivery_sink(request)


def _extract_hold_reason(
    snap: card_predicate.CardSnapshot,
    *,
    now_ts: float,
    approved_scopes: frozenset[card_predicate.ApprovedBoardScope],
) -> str | None:
    if snap.task.status == "running":
        dec = card_predicate.evaluate_card_predicate(
            snap,
            now_ts=now_ts,
            approved_scopes=approved_scopes,
        )
        if type(dec.wait_kind) is str and dec.wait_kind:
            return dec.wait_kind
        if snap.task.scheduled_until is not None:
            return "scheduled"
        return None
    if snap.task.status == "scheduled" or snap.task.scheduled_until is not None:
        return "scheduled"
    if snap.task.status in ("blocked", "paused"):
        return snap.task.status
    return None


def project_board_task_states(
    *,
    slug: str,
    policy: host_policy.HostPolicy,
    activity_store: handoff.SQLiteHandoffStore,
    running_snapshots: Sequence[card_predicate.CardSnapshot],
    revalidator: Callable[[str, str | None, str], card_predicate.CardSnapshot | None],
    now_ts: float,
) -> ProjectionResult:
    """Project running cards and previously-projected left-running cards into activity.db."""
    if slug == "default":
        return ProjectionResult((), (), {}, ())

    approved_scopes = frozenset(policy.approved_scopes())
    projected_running: list[str] = []
    projected_left: list[str] = []
    refused_cards: dict[str, str] = {}
    diagnostics: list[dict[str, Any]] = []
    seen_running_keys: set[tuple[str, str]] = set()

    # 1. Approved running cards with a non-null tenant: validate authoritative board state inside write txn.
    for snap in running_snapshots:
        if snap.board_identity != slug or snap.board_archived:
            continue
        task = snap.task
        if task.status != "running":
            continue
        tenant = task.tenant
        if type(tenant) is not str or not tenant.strip():
            continue
        board_policy = policy.find_board_entry(slug, tenant)
        if board_policy is None or board_policy.tenant is None:
            continue
        run_id = task.current_run_id
        if type(run_id) is not int or run_id <= 0:
            continue
        assignee = task.assignee
        if type(assignee) is not str or not assignee.strip():
            continue

        claim_token = (
            task.claim_lock
            if (type(task.claim_lock) is str and task.claim_lock.strip())
            else None
        )
        hold_reason = _extract_hold_reason(
            snap,
            now_ts=now_ts,
            approved_scopes=approved_scopes,
        )
        still_running_in_board = [False]

        def _running_snap_is_current(
            _slug: str = slug,
            _tenant: str = tenant,
            _task_id: str = task.id,
            _run_id: int = run_id,
            _assignee: str = assignee,
            _status: str = task.status,
            _claim_token: str | None = claim_token,
            _still_running: list[bool] = still_running_in_board,
        ) -> bool:
            fresh_snap = revalidator(_slug, _tenant, _task_id)
            if (
                fresh_snap is None
                or not isinstance(fresh_snap, card_predicate.CardSnapshot)
                or fresh_snap.board_archived
                or fresh_snap.board_identity != _slug
                or fresh_snap.task.id != _task_id
                or fresh_snap.task.tenant != _tenant
                or (fresh_snap.tenant is not None and fresh_snap.tenant != _tenant)
            ):
                return False
            if fresh_snap.task.status == "running":
                _still_running[0] = True
            fresh_claim = (
                fresh_snap.task.claim_lock
                if (
                    type(fresh_snap.task.claim_lock) is str
                    and fresh_snap.task.claim_lock.strip()
                )
                else None
            )
            return (
                fresh_snap.task.status == _status
                and fresh_snap.task.current_run_id == _run_id
                and fresh_snap.task.assignee == _assignee
                and fresh_claim == _claim_token
            )

        try:
            applied = activity_store._sync_task_state_if_current(
                slug,
                tenant,
                task.id,
                run_id,
                assignee,
                task.status,
                claim_token,
                hold_reason,
                is_current=_running_snap_is_current,
            )
            if applied:
                seen_running_keys.add((tenant, task.id))
                projected_running.append(task.id)
            else:
                if still_running_in_board[0]:
                    seen_running_keys.add((tenant, task.id))
                diagnostics.append(
                    {
                        "code": "task_state_stale_snapshot",
                        "board": slug,
                        "tenant_id": tenant,
                        "task_id": task.id,
                    }
                )
        except handoff.ValidationError as exc:
            seen_running_keys.add((tenant, task.id))
            refused_cards[task.id] = str(exc)
            diagnostics.append(
                {
                    "code": "task_state_sync_refused",
                    "board": slug,
                    "tenant_id": tenant,
                    "task_id": task.id,
                    "detail": str(exc),
                }
            )

    # 2. Cards that left running: only rows already present in task_state (via list_task_states).
    existing_states = activity_store.list_task_states(board_id=slug)
    for stored in existing_states:
        if (stored.tenant_id, stored.task_id) in seen_running_keys:
            continue
        board_policy = policy.find_board_entry(slug, stored.tenant_id)
        if board_policy is None or board_policy.tenant is None:
            continue

        try:
            with activity_store.transaction(write=True) as cur:
                fresh_snap = revalidator(slug, stored.tenant_id, stored.task_id)
                if fresh_snap is None:
                    diagnostics.append(
                        {
                            "code": "task_state_card_missing",
                            "board": slug,
                            "tenant_id": stored.tenant_id,
                            "task_id": stored.task_id,
                        }
                    )
                    continue
                if (
                    not isinstance(fresh_snap, card_predicate.CardSnapshot)
                    or fresh_snap.board_archived
                    or fresh_snap.board_identity != slug
                    or fresh_snap.task.id != stored.task_id
                    or fresh_snap.task.tenant != stored.tenant_id
                    or (
                        fresh_snap.tenant is not None
                        and fresh_snap.tenant != stored.tenant_id
                    )
                    or fresh_snap.task.status == "running"
                ):
                    continue

                cur_row = cur.execute(
                    """
                    SELECT current_manual_run_id, owner_id
                    FROM task_state
                    WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                    """,
                    (slug, stored.tenant_id, stored.task_id),
                ).fetchone()
                if cur_row is None:
                    continue
                fresh_task = fresh_snap.task
                owner_id = (
                    fresh_task.assignee
                    if (type(fresh_task.assignee) is str and fresh_task.assignee.strip())
                    else cur_row["owner_id"]
                )
                hold_reason = _extract_hold_reason(
                    fresh_snap,
                    now_ts=now_ts,
                    approved_scopes=approved_scopes,
                )
                activity_store._prepare_sync_task_state_args(
                    slug,
                    stored.tenant_id,
                    stored.task_id,
                    cur_row["current_manual_run_id"],
                    owner_id,
                    fresh_task.status,
                    None,
                    hold_reason,
                )
                activity_store._apply_sync_task_state_in_cursor(
                    cur,
                    board_id=slug,
                    tenant_id=stored.tenant_id,
                    task_id=stored.task_id,
                    current_manual_run_id=cur_row["current_manual_run_id"],
                    owner_id=owner_id,
                    status=fresh_task.status,
                    claim_token=None,
                    hold_reason=hold_reason,
                )
            projected_left.append(stored.task_id)
        except handoff.ValidationError as exc:
            refused_cards[stored.task_id] = str(exc)
            diagnostics.append(
                {
                    "code": "task_state_sync_refused",
                    "board": slug,
                    "tenant_id": stored.tenant_id,
                    "task_id": stored.task_id,
                    "detail": str(exc),
                }
            )

    return ProjectionResult(
        projected_running=tuple(projected_running),
        projected_left_running=tuple(projected_left),
        refused_cards=refused_cards,
        diagnostics=tuple(diagnostics),
    )


def build_card_h1_runtimes(
    *,
    slug: str,
    scope: host_policy.PluginScope,
    policy: host_policy.HostPolicy,
    board_service: handoff.OfflineHandoffService,
    running_snapshots: Sequence[card_predicate.CardSnapshot],
    is_runner: bool,
    dispatcher_guard: Callable[[], tuple[bool, str]],
    assignee_gate_builder: Callable[[], host_board.AssigneeGate],
    scope_checker: Callable[[host_policy.PluginScope], host_policy.ScopeCheckResult],
) -> CardH1MintResult:
    """Mint per-card OfflineH1Runtimes (assignee gate built only after dispatcher guard passes)."""
    if slug == "default":
        return CardH1MintResult((), {}, "invalid_board")

    # Condition 1: scope_ok must hold for the owner.
    sres = scope_checker(scope)
    if not sres.ok or sres.owner is None or sres.owner != policy.owner:
        return CardH1MintResult((), {}, sres.reason)
    owner = sres.owner

    # Ordering invariant: construct assignee gate ONLY after the dispatcher guard passes.
    try:
        guard_ok, guard_reason = dispatcher_guard()
    except Exception:
        guard_ok, guard_reason = (False, "dispatcher_guard_error")
    if not guard_ok:
        return CardH1MintResult((), {}, guard_reason)

    # Filter candidate approved running cards with non-null tenant eligible under Condition 2.
    del is_runner
    candidates: list[tuple[card_predicate.CardSnapshot, str, int, str]] = []
    for snap in running_snapshots:
        if snap.board_identity != slug or snap.board_archived:
            continue
        task = snap.task
        if task.status != "running":
            continue
        tenant = task.tenant
        if type(tenant) is not str or not tenant.strip():
            continue
        board_policy = policy.find_board_entry(slug, tenant)
        if board_policy is None or board_policy.tenant is None:
            continue
        run_id = task.current_run_id
        if type(run_id) is not int or run_id <= 0:
            continue
        assignee = task.assignee
        if type(assignee) is not str or not assignee.strip():
            continue
        candidates.append((snap, tenant, run_id, assignee))

    # Build the native assignee gate in the owner's scope (Condition 3).
    try:
        gate = assignee_gate_builder()
    except Exception:
        gate = host_board.AssigneeGate(
            predicate=None,
            reason="assignee_gate_unavailable",
            detail="builder_exception",
        )

    runtimes: list[watchdog.OfflineH1Runtime] = []
    card_reasons: dict[str, str] = {}

    for snap, tenant, run_id, assignee in candidates:
        task_id = snap.task.id
        if not gate.available:
            card_reasons[task_id] = "assignee_gate_unavailable"
            continue
        decision = gate.check(assignee)
        if not decision.allowed:
            if decision.reason == "assignee_gate_unavailable":
                card_reasons[task_id] = "assignee_gate_unavailable"
            else:
                card_reasons[task_id] = "h1_scan_unauthorized"
            continue

        card_ctx = handoff.PrincipalContext(
            principal_id=assignee,
            scope=handoff.Scope(
                board_id=slug,
                tenant_id=tenant,
                task_id=task_id,
                manual_run_id=run_id,
            ),
            persona_id=None,
        )

        def _resolve_card_principal(
            bound_ctx: handoff.PrincipalContext = card_ctx,
        ) -> handoff.PrincipalContext:
            return bound_ctx

        runtimes.append(
            watchdog.OfflineH1Runtime(
                service=board_service,
                principal_resolver=_resolve_card_principal,
            )
        )

    return CardH1MintResult(
        runtimes=tuple(runtimes),
        card_reasons=card_reasons,
        gate_reason=gate.reason,
    )


@dataclass
class _HeldBoardState:
    slug: str
    runner_lease: host_board.BoardRunnerLease
    board_store: host_store.BoardStore
    board_service: handoff.OfflineHandoffService
    scan_runtime: watchdog.OfflineScanRuntime
    coordinator: watchdog.H1Coordinator
    scanner_id: str
    snapshot_provider: Callable[[], tuple[card_predicate.CardSnapshot, ...]]
    snapshot_revalidator: Callable[[str, str | None, str], card_predicate.CardSnapshot | None]
    tick_box: dict[str, Any]


def _monitor_allowed(ctx: Any) -> bool:
    try:
        return ctx.process_role() == "gateway" and ctx._gateway_injection_allowed() is True
    except Exception:
        return False


class HostDriverEngine:
    """Synchronous per-board driver engine (one instance per plugin instance, injectable deps)."""

    def __init__(
        self,
        *,
        scope: host_policy.PluginScope,
        policy: host_policy.HostPolicy | None = None,
        registered_policy: host_policy.HostPolicy | None = None,
        policy_loader: Callable[[], host_policy.PolicyLoadResult] | None = None,
        orchestrator_resolver: Any | None = None,
        clock: Callable[[], int | float] | None = None,
        list_boards: Callable[[Iterable[str]], tuple[str, ...]] | None = None,
        acquire_runner_lock: Callable[..., host_board.RunnerLockResult] | None = None,
        open_board_store: Callable[..., host_store.BoardStore] | None = None,
        snapshot_provider_factory: Callable[
            [str], Callable[[], tuple[card_predicate.CardSnapshot, ...]]
        ]
        | None = None,
        snapshot_revalidator_factory: Callable[
            [str], Callable[[str, str | None, str], card_predicate.CardSnapshot | None]
        ]
        | None = None,
        dispatcher_guard: Callable[[], tuple[bool, str]] | None = None,
        assignee_gate_builder: Callable[[], host_board.AssigneeGate] | None = None,
        route_resolver: Callable[
            [str, str, str | None, str, int], watchdog.VerifiedAssigneeRoute | None
        ]
        | None = None,
        delivery_sink: Callable[[watchdog.DeliveryRequest], watchdog.DeliveryOutcome]
        | None = None,
        delivery_records_provider: Callable[[str], Sequence[Mapping[str, Any]]]
        | None = None,
        served_profiles_reader: Callable[[], Iterable[str] | None] | None = None,
        scope_checker: Callable[[host_policy.PluginScope], host_policy.ScopeCheckResult]
        | None = None,
        instance_id: str | None = None,
        coordinator_factory: Callable[..., watchdog.H1Coordinator] | None = None,
    ) -> None:
        if not isinstance(scope, host_policy.PluginScope):
            raise TypeError("scope must be a host_policy.PluginScope")
        if policy is not None and not isinstance(policy, host_policy.HostPolicy):
            raise TypeError("policy must be a host_policy.HostPolicy or None")
        if policy_loader is not None and not callable(policy_loader):
            raise TypeError("policy_loader must be callable or None")
        if instance_id is None:
            clean_instance = uuid.uuid4().hex
        elif type(instance_id) is str and instance_id.strip():
            clean_instance = instance_id.strip()
        else:
            raise ValueError("instance_id must be a non-empty string or None")

        self._scope = scope
        self._policy = policy
        self._registered_policy = registered_policy
        self._policy_loader = policy_loader
        self._orchestrator_resolver = (
            host_policy.build_root_orchestrator_resolver()
            if orchestrator_resolver is None
            else orchestrator_resolver
        )
        self._clock: Callable[[], int | float] = time.time if clock is None else clock
        self._list_boards = (
            host_board.list_approved_boards if list_boards is None else list_boards
        )
        self._acquire_runner_lock = (
            host_board.acquire_board_runner_lock
            if acquire_runner_lock is None
            else acquire_runner_lock
        )
        self._open_board_store = (
            host_store.open_board_store if open_board_store is None else open_board_store
        )
        self._snapshot_provider_factory = (
            host_board.make_snapshot_provider
            if snapshot_provider_factory is None
            else snapshot_provider_factory
        )
        self._snapshot_revalidator_factory = (
            (lambda slug: host_board.make_snapshot_revalidator(expected_slug=slug))
            if snapshot_revalidator_factory is None
            else snapshot_revalidator_factory
        )
        self._dispatcher_guard = (
            host_board.check_dispatcher_guard
            if dispatcher_guard is None
            else dispatcher_guard
        )
        self._assignee_gate_builder = (
            host_board.build_assignee_gate
            if assignee_gate_builder is None
            else assignee_gate_builder
        )
        self._route_resolver = route_resolver
        self._delivery_sink = delivery_sink
        self._delivery_records_provider = delivery_records_provider
        self._served_profiles_reader = (
            _read_default_served_profiles
            if served_profiles_reader is None
            else served_profiles_reader
        )
        self._scope_checker = (
            host_policy.scope_ok if scope_checker is None else scope_checker
        )
        self._instance_id = clean_instance
        self._coordinator_factory = (
            watchdog.H1Coordinator if coordinator_factory is None else coordinator_factory
        )
        self._held_boards: dict[str, _HeldBoardState] = {}
        self._stopped: bool = False
        self._fence_lock = threading.Lock()

    @property
    def owner(self) -> str | None:
        return self._scope.owner

    @property
    def instance_id(self) -> str:
        return self._instance_id

    @property
    def held_boards(self) -> frozenset[str]:
        return frozenset(self._held_boards.keys())

    @property
    def stopped(self) -> bool:
        return self._stopped

    def stop(self) -> None:
        """Set the engine-level stop fence; blocks further board opens and scans."""
        with self._fence_lock:
            self._stopped = True

    def _safe_now(self) -> float | None:
        try:
            raw = self._clock()
        except Exception:
            return None
        if not _is_positive_finite(raw):
            return None
        return float(raw)

    def _read_served_set(self) -> frozenset[str] | None:
        try:
            raw = self._served_profiles_reader()
        except Exception:
            return None
        if raw is None or isinstance(raw, (str, bytes, bytearray, Mapping)):
            return None
        out: set[str] = set()
        for item in raw:
            if type(item) is str and item.strip():
                out.add(item.strip().lower())
        return frozenset(out)

    def _resolve_policy(self, owner: str) -> host_policy.PolicyLoadResult:
        if self._policy_loader is not None:
            res = self._policy_loader()
            if not res.ok or res.policy is None or res.policy.owner != owner:
                return host_policy.PolicyLoadResult(
                    ok=False,
                    policy=None,
                    code="unqualified_binding",
                    reason=res.reason if not res.ok else "policy_owner_mismatch",
                    detail=res.detail,
                )
            return res
        if self._policy is not None:
            if self._policy.owner != owner:
                return host_policy.PolicyLoadResult(
                    ok=False,
                    policy=None,
                    code="unqualified_binding",
                    reason="policy_owner_mismatch",
                )
            return host_policy.PolicyLoadResult(
                ok=True,
                policy=self._policy,
                code="ok",
                reason="ok",
            )
        return host_policy.load_policy(self._scope)

    def _collect_not_served_h1(
        self,
        board_service: handoff.OfflineHandoffService,
        minted_runtimes: Sequence[watchdog.OfflineH1Runtime],
    ) -> list[dict[str, Any]]:
        served_set = self._read_served_set()
        entries: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        for rt in minted_runtimes:
            ctx = rt.resolve_principal()
            if ctx is None:
                continue
            try:
                pending = board_service.list_pending_sent_handoffs(ctx)
            except handoff.HandoffError:
                continue
            for item in pending:
                if item.handoff_id in seen_ids:
                    continue
                if served_set is None or item.recipient_id not in served_set:
                    seen_ids.add(item.handoff_id)
                    entries.append(
                        {
                            "task_id": item.task_id,
                            "tenant_id": item.tenant_id,
                            "run_id": item.manual_run_id,
                            "handoff_id": item.handoff_id,
                            "recipient_id": item.recipient_id,
                            "reason": "h1_recipient_not_served",
                        }
                    )
        entries.sort(key=lambda e: (e["task_id"], e["handoff_id"]))
        return entries

    def _open_held_board(
        self,
        slug: str,
        *,
        owner: str,
        policy: host_policy.HostPolicy,
    ) -> tuple[_HeldBoardState | None, str | None]:
        if self._stopped:
            return (None, "engine_stopped")
        lock_res = self._acquire_runner_lock(
            slug,
            profile=owner,
            instance=self._instance_id,
            clock=self._clock,
        )
        if not lock_res.acquired or lock_res.lease is None:
            return (None, lock_res.reason)

        runner_lease = lock_res.lease
        try:
            board_store = self._open_board_store(
                slug,
                open_ledger=True,
                open_activity=True,
                open_receiver=False,
            )
        except BaseException:
            runner_lease.release()
            raise

        try:
            if board_store.ledger is None or board_store.activity_store is None:
                raise host_board.HostBoardError(
                    "ledger_error",
                    f"Board store for {slug!r} missing ledger or activity handle",
                )
            board_service = handoff.OfflineHandoffService(
                board_store.activity_store,
                _ClockAdapter(self._clock),
                reminder_recipient=owner,
            )
            snapshot_provider = self._snapshot_provider_factory(slug)
            snapshot_revalidator = self._snapshot_revalidator_factory(slug)
            scanner_id = f"{owner}:{self._instance_id}"
            tick_box: dict[str, Any] = {
                "policy": policy,
                "snapshots": (),
                "mint_result": CardH1MintResult((), {}, "not_evaluated"),
            }

            def _h1_provider() -> tuple[watchdog.OfflineH1Runtime, ...]:
                cur_policy = tick_box["policy"]
                cur_snaps = tick_box["snapshots"]
                minted = build_card_h1_runtimes(
                    slug=slug,
                    scope=self._scope,
                    policy=cur_policy,
                    board_service=board_service,
                    running_snapshots=cur_snaps,
                    is_runner=True,
                    dispatcher_guard=self._dispatcher_guard,
                    assignee_gate_builder=self._assignee_gate_builder,
                    scope_checker=self._scope_checker,
                )
                tick_box["mint_result"] = minted
                return minted.runtimes

            def _runner_route_resolver(
                expected_assignee: str,
                board_identity: str,
                tenant: str | None,
                task_id: str,
                run_id: int,
            ) -> watchdog.VerifiedAssigneeRoute | None:
                if self._route_resolver is None:
                    return None
                reval_orch = self._orchestrator_resolver.resolve(slug)
                if reval_orch.status != "mapped" or reval_orch.profile != owner:
                    return None
                return self._route_resolver(
                    expected_assignee, board_identity, tenant, task_id, run_id
                )

            scan_rt = watchdog.OfflineScanRuntime(
                ledger=board_store.ledger,
                shard_id=f"kmw:{slug}",
                scanner_id=scanner_id,
                approved_scopes=policy.approved_scopes(),
                clock=self._clock,
                snapshot_provider=lambda: tuple(s for s in snapshot_provider()
                                                if s.task.assignee == owner and s.tenant is not None),
                snapshot_revalidator=snapshot_revalidator,
                route_resolver=_runner_route_resolver if self._route_resolver is not None else None,
                delivery_sink=self._delivery_sink,
                dispatcher_guard=self._dispatcher_guard,
                h1_runtime_provider=_h1_provider,
            )
            coord = self._coordinator_factory(scan_runtime=scan_rt)
            state = _HeldBoardState(
                slug=slug,
                runner_lease=runner_lease,
                board_store=board_store,
                board_service=board_service,
                scan_runtime=scan_rt,
                coordinator=coord,
                scanner_id=scanner_id,
                snapshot_provider=snapshot_provider,
                snapshot_revalidator=snapshot_revalidator,
                tick_box=tick_box,
            )
            with self._fence_lock:
                stopped = self._stopped
                if not stopped:
                    self._held_boards[slug] = state
            if stopped:
                board_store.close()
                runner_lease.release()
                return (None, "engine_stopped")
            return (state, None)
        except BaseException:
            board_store.close()
            runner_lease.release()
            raise

    def _run_held_board(
        self,
        slug: str,
        *,
        owner: str,
        policy: host_policy.HostPolicy,
        orch_res: host_policy.OrchestratorResolution,
    ) -> dict[str, Any]:
        state = self._held_boards.get(slug)
        if state is None:
            state, lock_reason = self._open_held_board(slug, owner=owner, policy=policy)
            if state is None:
                return {
                    "ok": False,
                    "held": False,
                    "code": lock_reason or "runner_contended",
                    "reason": lock_reason or "runner_contended",
                    "runner_reason": lock_reason or "runner_contended",
                    "orchestrator": orch_res.profile,
                    "orchestrator_source": orch_res.source,
                }
        else:
            state.board_store.check_board_identity()
            state.scan_runtime.update_approved_scopes(policy.approved_scopes())

        now_ts = self._safe_now()
        if now_ts is None:
            return {
                "ok": False,
                "held": True,
                "code": "invalid_clock",
                "reason": "invalid_clock",
                "orchestrator": orch_res.profile,
                "orchestrator_source": orch_res.source,
            }

        running_snaps = tuple(state.snapshot_provider())
        state.tick_box["policy"] = policy
        state.tick_box["snapshots"] = running_snaps
        state.tick_box["mint_result"] = CardH1MintResult((), {}, "not_evaluated")

        activity_store = state.board_store.activity_store
        if (
            self._stopped
            or getattr(state.board_store, "_closed", False)
            or activity_store is None
        ):
            return {
                "ok": False,
                "held": slug in self._held_boards,
                "code": "engine_stopped",
                "reason": "engine_stopped",
                "orchestrator": orch_res.profile,
                "orchestrator_source": orch_res.source,
            }
        proj = project_board_task_states(
            slug=slug,
            policy=policy,
            activity_store=activity_store,
            running_snapshots=running_snaps,
            revalidator=state.snapshot_revalidator,
            now_ts=now_ts,
        )

        scan_res = state.coordinator.scan_once(respect_cadence=False)
        mint_res: CardH1MintResult = state.tick_box["mint_result"]

        not_served: list[dict[str, Any]] = []
        if scan_res.get("scanned") is True:
            not_served = self._collect_not_served_h1(
                state.board_service,
                mint_res.runtimes,
            )

        is_lease_lost = scan_res.get("code") == "lease_lost"
        deferred_ids = (
            list(scan_res.get("deferred_task_ids", ())) if is_lease_lost else []
        )
        scan_code = (
            "lease_lost"
            if is_lease_lost
            else (
                scan_res.get("code")
                or scan_res.get("skipped_reason")
                or ("ok" if scan_res.get("ok") else "error")
            )
        )
        status_extra: dict[str, Any] = {
            "owner": owner,
            "instance": self._instance_id,
            "orchestrator": orch_res.profile,
            "orchestrator_source": orch_res.source,
            "orchestrator_reason": orch_res.reason,
            "orchestrator_detail": orch_res.detail,
            "scanned_at": scan_res.get("scanned_at", now_ts),
            "scan_code": scan_code,
            "deferred_task_ids": deferred_ids,
            "h1_recipient_not_served": not_served,
            "h1_card_reasons": dict(mint_res.card_reasons),
            "projection_diagnostics": [dict(d) for d in proj.diagnostics],
        }
        if self._delivery_records_provider is not None:
            status_extra["deliveries"] = [
                dict(entry) for entry in self._delivery_records_provider(slug)
            ]
        state.board_store.write_scan_status(status_extra)

        if is_lease_lost:
            return {
                "ok": False,
                "held": True,
                "code": "lease_lost",
                "reason": scan_res.get("reason", "lease_lost"),
                "deferred_task_ids": deferred_ids,
                "orchestrator": orch_res.profile,
                "orchestrator_source": orch_res.source,
                "scan": scan_res,
                "projection": proj.to_dict(),
                "h1_card_reasons": dict(mint_res.card_reasons),
                "h1_recipient_not_served": not_served,
            }

        return {
            "ok": bool(scan_res.get("ok")),
            "held": True,
            "code": scan_code,
            "reason": scan_res.get("skipped_reason") or ("ok" if scan_res.get("ok") else scan_res.get("code", "error")),
            "orchestrator": orch_res.profile,
            "orchestrator_source": orch_res.source,
            "scan": scan_res,
            "projection": proj.to_dict(),
            "h1_card_reasons": dict(mint_res.card_reasons),
            "h1_recipient_not_served": not_served,
        }

    def _run_unheld_h1_board(
        self,
        slug: str,
        *,
        owner: str,
        policy: host_policy.HostPolicy,
    ) -> dict[str, Any]:
        """Scan the claimant's own episodes independently of board-wide H1 routing."""
        now_ts = self._safe_now()
        if now_ts is None:
            return {
                "h1_scan": {
                    "ok": False,
                    "scanned": False,
                    "code": "invalid_clock",
                    "error": "Scan clock returned an invalid timestamp",
                },
                "projection": ProjectionResult((), (), {}, ()).to_dict(),
                "h1_card_reasons": {},
            }

        snapshot_provider = self._snapshot_provider_factory(slug)
        running_snaps = tuple(snapshot_provider())
        owned = ()
        if self._orchestrator_resolver.resolve(slug).status == 'mapped':
            owned = tuple(s for s in running_snaps if s.task.assignee == owner and s.tenant is not None)
        if not owned and policy.self_delivery is None:
            return {}
        board_store = self._open_board_store(
            slug,
            open_ledger=False,
            open_activity=True,
            open_receiver=False,
        )
        try:
            board_store.check_board_identity()
            assert board_store.activity_store is not None
            snapshot_revalidator = self._snapshot_revalidator_factory(slug)
            proj = project_board_task_states(
                slug=slug,
                policy=policy,
                activity_store=board_store.activity_store,
                running_snapshots=running_snaps,
                revalidator=snapshot_revalidator,
                now_ts=now_ts,
            )
            board_service = handoff.OfflineHandoffService(
                board_store.activity_store,
                _ClockAdapter(self._clock),
                reminder_recipient=owner,
            )
            mint_holder: list[CardH1MintResult] = [
                CardH1MintResult((), {}, "not_evaluated")
            ]

            def _h1_provider() -> tuple[watchdog.OfflineH1Runtime, ...]:
                minted = build_card_h1_runtimes(
                    slug=slug,
                    scope=self._scope,
                    policy=policy,
                    board_service=board_service,
                    running_snapshots=running_snaps,
                    is_runner=False,
                    dispatcher_guard=self._dispatcher_guard,
                    assignee_gate_builder=self._assignee_gate_builder,
                    scope_checker=self._scope_checker,
                )
                mint_holder[0] = minted
                return minted.runtimes

            owner_result = {}
            if owned:
                # The board lock may be held by another profile. The shared
                # ledger fences this owner's scan and deduplicates by episode.
                try:
                    with self._open_board_store(
                        slug, open_ledger=True, open_activity=False, open_receiver=False
                    ) as ledger_store:
                        ledger_store.check_board_identity()
                        runtime = watchdog.OfflineScanRuntime(
                            ledger=ledger_store.ledger, shard_id=f"kmw:{slug}:{owner}",
                            scanner_id=f"{owner}:{self._instance_id}", approved_scopes=policy.approved_scopes(),
                            clock=self._clock, snapshot_provider=lambda: owned,
                            snapshot_revalidator=snapshot_revalidator, route_resolver=self._route_resolver,
                            delivery_sink=self._delivery_sink, dispatcher_guard=self._dispatcher_guard,
                            h1_runtimes=(watchdog.OfflineH1Runtime(service=board_service, principal_resolver=lambda: None),),
                        )
                        coord = self._coordinator_factory(scan_runtime=runtime)
                        try:
                            owner_result['owner_scan'] = coord.scan_once(respect_cadence=False)
                        finally:
                            coord.shutdown(blocking=True)
                except Exception:
                    logger.exception('Owner scan failed for board=%s', slug)
                    owner_result['owner_scan'] = {'ok': False, 'code': 'owner_scan_failed'}
            if policy.self_delivery is None:
                return owner_result
            narrow_rt = NarrowH1ScanRuntime(
                clock=self._clock,
                dispatcher_guard=self._dispatcher_guard,
                route_resolver=self._route_resolver,
                delivery_sink=self._delivery_sink,
            )
            h1_coord = self._coordinator_factory()
            h1_res = h1_coord.scan_h1_once(
                narrow_rt,
                h1_runtime_provider=_h1_provider,
            )
            return {
                **owner_result,
                "h1_scan": h1_res,
                "projection": proj.to_dict(),
                "h1_card_reasons": dict(mint_holder[0].card_reasons),
            }
        finally:
            board_store.close()

    def _monitor_board(
        self, slug: str, *, owner: str, policy: host_policy.HostPolicy,
        orch_res: host_policy.OrchestratorResolution,
    ) -> dict[str, Any]:
        """Read activity without projecting task state or admitting any notices."""
        guard_ok, reason = self._dispatcher_guard()
        if not guard_ok:
            return {"ok": False, "held": False, "code": reason}
        lock = self._acquire_runner_lock(slug, profile=owner, instance=self._instance_id, clock=self._clock)
        if not lock.acquired or lock.lease is None:
            return {"ok": False, "held": False, "code": lock.reason}
        try:
            now = self._safe_now()
            if now is None:
                return {"ok": False, "held": False, "code": "invalid_clock"}
            with self._open_board_store(slug, open_ledger=False, open_activity=True, open_receiver=False) as store:
                service = handoff.OfflineHandoffService(store.activity_store, _ClockAdapter(self._clock))
                runtime = watchdog.OfflineH1Runtime(service=service, principal_resolver=lambda: None)
                scopes = frozenset(s for s in policy.approved_scopes() if s.tenant is not None)
                stale = 0
                for snap in self._snapshot_provider_factory(slug)():
                    decision = watchdog.evaluate_card_with_activity(
                        snap, now_ts=now, approved_scopes=scopes, h1_runtimes=(runtime,),
                    )
                    if decision.reason in ("activity_store_error", "ambiguous_activity_state"):
                        return {"ok": False, "held": False, "code": decision.reason}
                    stale += decision.eligible
                if (self._stopped or self._resolve_policy(owner).policy != policy
                        or not _monitor_allowed(self._scope.ctx)
                        or self._orchestrator_resolver.resolve(slug) != orch_res):
                    return {"ok": False, "held": False, "code": "monitor_interrupted"}
                code = "self_delivery_unconfigured"
                store.write_scan_status({
                    "owner": owner, "instance": self._instance_id, "orchestrator": owner,
                    "orchestrator_source": orch_res.source, "scanned_at": now,
                    "scan_code": code, "deliveries": [],
                })
                logger.info("self_delivery_unconfigured: board=%s stale=%d", slug, stale)
                return {"ok": True, "held": False, "code": code}
        finally:
            lock.lease.release()

    def run_boards(self) -> dict[str, Any]:
        """Run one synchronous tick across approved boards."""
        if self._stopped:
            return {
                "ok": False,
                "reason": "engine_stopped",
                "detail": "engine_stopped",
                "owner": self._scope.owner,
                "boards": {},
            }
        # Re-check scope_ok() FIRST before any config, policy, resolver, board, or lock read.
        scope_res = self._scope_checker(self._scope)
        if not scope_res.ok or scope_res.owner is None:
            for held_slug in list(self._held_boards.keys()):
                self.drain(held_slug, blocking=False)
            return {
                "ok": False,
                "reason": scope_res.reason,
                "detail": scope_res.detail,
                "owner": scope_res.owner or self._scope.owner,
                "boards": {},
            }
        owner = scope_res.owner

        pol_res = self._resolve_policy(owner)
        if not pol_res.ok or pol_res.policy is None:
            for held_slug in list(self._held_boards.keys()):
                self.drain(held_slug, blocking=False)
            return {
                "ok": False,
                "reason": pol_res.reason,
                "detail": pol_res.detail,
                "owner": owner,
                "boards": {},
            }
        policy = pol_res.policy

        registered = self._registered_policy
        monitoring = registered is not None and registered.self_delivery is None
        if (registered is not None and policy.self_delivery != registered.self_delivery) or (
            monitoring and (policy != registered or not _monitor_allowed(self._scope.ctx))
        ):
            for held_slug in list(self._held_boards):
                self.drain(held_slug, blocking=False)
            return {"ok": False, "reason": "driver_policy_changed", "owner": owner, "boards": {}}

        try:
            raw_slugs = self._list_boards(policy.board_names())
        except host_board.HostBoardError as exc:
            return {
                "ok": False,
                "reason": exc.code,
                "detail": str(exc),
                "owner": owner,
                "boards": {},
            }

        enumerated_slugs = tuple(
            slug for slug in raw_slugs if type(slug) is str and slug != "default"
        )
        enumerated_set = set(enumerated_slugs)

        # Drain any previously held board that disappeared or left the active enumeration.
        board_results: dict[str, dict[str, Any]] = {}
        for held_slug in list(self._held_boards.keys()):
            if held_slug not in enumerated_set:
                drain_res = self.drain(held_slug, blocking=False)
                board_results[held_slug] = {
                    "ok": False,
                    "held": held_slug in self._held_boards,
                    "code": "board_archived_or_replaced",
                    "reason": "board_archived_or_replaced",
                    "drain": drain_res,
                }

        # Phase 1: Runner eligibility and unified scan_once for boards mapped to owner.
        for slug in enumerated_slugs:
            if self._stopped:
                break
            if monitoring and not any(entry.tenant is not None for entry in policy.entries_for_board(slug)):
                continue
            orch_res = self._orchestrator_resolver.resolve(slug)
            if orch_res.status != "mapped" or orch_res.profile != owner:
                skip_reason = (
                    "not_orchestrator"
                    if orch_res.status == "mapped"
                    else orch_res.reason
                )
                drain_res = None
                if slug in self._held_boards:
                    drain_res = self.drain(slug, blocking=False)
                board_results[slug] = {
                    "ok": True,
                    "held": slug in self._held_boards,
                    "code": skip_reason,
                    "reason": skip_reason,
                    "runner_reason": skip_reason,
                    "orchestrator": orch_res.profile,
                    "orchestrator_source": orch_res.source,
                    "orchestrator_detail": orch_res.detail,
                    "drain": drain_res,
                }
                continue

            try:
                scan = self._monitor_board if monitoring else self._run_held_board
                board_results[slug] = scan(
                    slug,
                    owner=owner,
                    policy=policy,
                    orch_res=orch_res,
                )
            except host_board.HostBoardError as exc:
                if slug in self._held_boards and exc.code in (
                    "board_archived",
                    "board_replaced",
                    "board_archived_or_replaced",
                    "board_unavailable",
                ):
                    self.drain(slug, blocking=False)
                board_results[slug] = {
                    "ok": False,
                    "held": slug in self._held_boards,
                    "code": exc.code,
                    "reason": exc.code,
                    "error": str(exc),
                    "orchestrator": orch_res.profile,
                    "orchestrator_source": orch_res.source,
                }
            except Exception as exc:
                logger.exception(
                    "Board scan failed for slug=%s owner=%s",
                    slug,
                    owner,
                )
                raw = getattr(exc, "code", None)
                tick = getattr(exc, "tick_error_code", None)
                code = (
                    tick
                    if type(tick) is str and tick
                    else (
                        raw
                        if type(raw) is str and raw
                        else "snapshot_unavailable"
                    )
                )
                if slug in self._held_boards and raw in (
                    "board_archived",
                    "board_replaced",
                    "board_archived_or_replaced",
                    "board_unavailable",
                ):
                    self.drain(slug, blocking=False)
                board_results[slug] = {
                    "ok": False,
                    "held": slug in self._held_boards,
                    "code": code,
                    "reason": code,
                    "detail": raw,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                    "orchestrator": orch_res.profile,
                    "orchestrator_source": orch_res.source,
                }

        # Phase 2: local claims and independent handoffs on unheld boards.
        for slug in enumerated_slugs:
            if self._stopped:
                break
            if slug in self._held_boards:
                continue
            entries = policy.entries_for_board(slug)
            if not any(entry.tenant is not None for entry in entries):
                continue

            base_entry = dict(board_results.get(slug, {}))
            try:
                h1_out = self._run_unheld_h1_board(slug, owner=owner, policy=policy)
                base_entry.update(h1_out)
                if self._delivery_records_provider is not None:
                    base_entry['deliveries'] = list(self._delivery_records_provider(slug))
                board_results[slug] = base_entry
            except host_board.HostBoardError as exc:
                base_entry["h1_scan"] = {
                    "ok": False,
                    "scanned": False,
                    "code": exc.code,
                    "error": str(exc),
                }
                board_results[slug] = base_entry
            except Exception as exc:
                logger.exception(
                    "Unheld H1 scan failed for slug=%s owner=%s",
                    slug,
                    owner,
                )
                raw = getattr(exc, "code", None)
                tick = getattr(exc, "tick_error_code", None)
                code = (
                    tick
                    if type(tick) is str and tick
                    else (
                        raw
                        if type(raw) is str and raw
                        else "snapshot_unavailable"
                    )
                )
                base_entry["h1_scan"] = {
                    "ok": False,
                    "scanned": False,
                    "code": code,
                    "detail": raw,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                }
                board_results[slug] = base_entry

        return {
            "ok": True,
            "reason": "ok",
            "owner": owner,
            "boards": board_results,
        }

    def drain(
        self,
        slug: str,
        *,
        now_ts: int | float | None = None,
        blocking: bool = False,
    ) -> dict[str, Any]:
        """Drain a held board via coordinator.shutdown; release lock & close only when not deferred."""
        state = self._held_boards.get(slug)
        if state is None:
            return {
                "ok": True,
                "slug": slug,
                "stopped": True,
                "deferred": False,
                "released": False,
                "reason": "not_held",
            }

        shut = state.coordinator.shutdown(now_ts=now_ts, blocking=blocking)
        if shut.get("deferred") is True:
            return {
                "ok": bool(shut.get("ok")),
                "slug": slug,
                "stopped": True,
                "deferred": True,
                "released": False,
                "shutdown": shut,
            }

        self._held_boards.pop(slug, None)
        try:
            state.board_store.close()
        finally:
            state.runner_lease.release()

        return {
            "ok": bool(shut.get("ok")),
            "slug": slug,
            "stopped": True,
            "deferred": False,
            "released": True,
            "shutdown": shut,
        }

    def shutdown(
        self,
        *,
        now_ts: int | float | None = None,
        blocking: bool = False,
    ) -> dict[str, Any]:
        """Drain all held boards via coordinator.shutdown; release locks only when not deferred."""
        per_board: dict[str, dict[str, Any]] = {}
        for slug in list(self._held_boards.keys()):
            per_board[slug] = self.drain(slug, now_ts=now_ts, blocking=blocking)
        return {
            "ok": all(r["ok"] for r in per_board.values()),
            "deferred": any(r["deferred"] for r in per_board.values()),
            "boards": per_board,
        }


def _default_check_paused() -> bool:
    from agent.estop import check_paused

    return bool(check_paused(DRIVER_TASK_NAME, logger))


def _invoke_check_paused(fn: Callable[..., bool]) -> bool:
    try:
        sig = inspect.signature(fn)
        required_pos = [
            p
            for p in sig.parameters.values()
            if p.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
            and p.default is inspect.Parameter.empty
        ]
        if len(required_pos) >= 2:
            return bool(fn(DRIVER_TASK_NAME, logger))
    except (TypeError, ValueError):
        pass
    return bool(fn())


def next_aligned_tick(
    t0: float,
    now: float,
    interval: float = CADENCE_SECONDS,
) -> float:
    """Return the smallest t0 + interval * k strictly greater than now (k >= 1)."""
    if not _is_positive_finite(interval):
        raise ValueError(f"interval must be positive and finite, got {interval!r}")
    elapsed = now - t0
    if elapsed < 0.0:
        k = 1
    else:
        k = int(elapsed // interval) + 1
    candidate = t0 + interval * k
    while candidate <= now:
        k += 1
        candidate = t0 + interval * k
    return candidate


class HostAsyncDriver:
    """Async cadence driver wrapping a HostDriverEngine."""

    def __init__(
        self,
        *,
        engine: Any,
        scope: host_policy.PluginScope,
        scope_checker: Callable[[host_policy.PluginScope], host_policy.ScopeCheckResult]
        | None = None,
        check_paused: Callable[..., bool] | None = None,
        monotonic: Callable[[], float] | None = None,
        sleep: Callable[[float], Any] | None = None,
        cadence_seconds: float = CADENCE_SECONDS,
    ) -> None:
        if not isinstance(scope, host_policy.PluginScope):
            raise TypeError("scope must be a host_policy.PluginScope")
        if scope_checker is not None and not callable(scope_checker):
            raise TypeError("scope_checker must be callable or None")
        if check_paused is not None and not callable(check_paused):
            raise TypeError("check_paused must be callable or None")
        if monotonic is not None and not callable(monotonic):
            raise TypeError("monotonic must be callable or None")
        if sleep is not None and not callable(sleep):
            raise TypeError("sleep must be callable or None")
        if not _is_positive_finite(cadence_seconds):
            raise ValueError(f"cadence_seconds must be positive and finite, got {cadence_seconds!r}")

        self._engine = engine
        self._scope = scope
        self._scope_checker = (
            host_policy.scope_ok if scope_checker is None else scope_checker
        )
        self._check_paused = check_paused
        self._monotonic = time.monotonic if monotonic is None else monotonic
        self._sleep = asyncio.sleep if sleep is None else sleep
        self._cadence_seconds = float(cadence_seconds)
        self._stopped: bool = False
        self._drained: bool = False
        self._last_shutdown_result: Any = None
        self._task: asyncio.Task[Any] | None = None
        self._adapters: dict[str, Any] = {}
        self._tick_lock = threading.Lock()
        self._shutdown_lock = threading.Lock()

    @property
    def owner(self) -> str | None:
        return self._scope.owner

    @property
    def stopped(self) -> bool:
        return self._stopped

    @property
    def drained(self) -> bool:
        return self._drained

    @property
    def task(self) -> asyncio.Task[Any] | None:
        return self._task

    def attach_task(self, task: asyncio.Task[Any]) -> None:
        self._task = task

    def _stop_engine(self) -> None:
        stop_fn = getattr(self._engine, "stop", None)
        if callable(stop_fn):
            stop_fn()

    def _drain_once(self) -> Any:
        with self._shutdown_lock:
            if self._drained:
                return self._last_shutdown_result
            try:
                res = self._engine.shutdown(blocking=False)
            except Exception:
                logger.exception("Host driver shutdown failed for owner=%s", self.owner)
                return {"ok": False, "deferred": False}
            self._last_shutdown_result = res
            if not (isinstance(res, Mapping) and res.get("deferred") is True):
                self._drained = True
            return res

    def _run_boards_in_thread(self) -> Any:
        try:
            return self._engine.run_boards()
        finally:
            try:
                if self._stopped:
                    self._drain_once()
            finally:
                self._tick_lock.release()

    async def tick_once(self, adapter: Any) -> dict[str, Any]:
        """Run one gated tick via asyncio.to_thread(engine.run_boards), skipping+logging if blocked."""
        if self._stopped:
            return {"ok": True, "skipped": True, "reason": "driver_stopped"}

        if not self._tick_lock.acquire(blocking=False):
            logger.info(
                "Skipping tick: reason=previous_tick_running owner=%s",
                self.owner,
            )
            return {"ok": True, "skipped": True, "reason": "previous_tick_running"}

        handed_off = False
        try:
            if self._stopped:
                return {"ok": True, "skipped": True, "reason": "driver_stopped"}

            try:
                sres = self._scope_checker(self._scope)
            except Exception:
                logger.exception(
                    "Skipping tick: reason=scope_check_error owner=%s",
                    self.owner,
                )
                return {"ok": False, "skipped": True, "reason": "scope_check_error"}
            if not getattr(sres, "ok", False):
                reason = getattr(sres, "reason", None) or "scope_failed"
                logger.warning(
                    "Skipping tick: reason=%s owner=%s",
                    reason,
                    self.owner,
                )
                return {"ok": True, "skipped": True, "reason": reason}

            try:
                paused = (
                    _default_check_paused()
                    if self._check_paused is None
                    else _invoke_check_paused(self._check_paused)
                )
            except Exception:
                logger.exception(
                    "Skipping tick: reason=estop_check_error owner=%s",
                    self.owner,
                )
                return {"ok": False, "skipped": True, "reason": "estop_check_error"}
            if paused:
                logger.info(
                    "Skipping tick: reason=estop_engaged owner=%s",
                    self.owner,
                )
                return {"ok": True, "skipped": True, "reason": "estop_engaged"}

            try:
                adapters = self._adapters.values() if self._adapters else (adapter,)
                connected = any(getattr(current, "is_connected", False) for current in adapters)
            except Exception:
                connected = False
            if not connected:
                logger.info(
                    "Skipping tick: reason=adapter_disconnected owner=%s",
                    self.owner,
                )
                return {"ok": True, "skipped": True, "reason": "adapter_disconnected"}

            handed_off = True
            return await asyncio.to_thread(self._run_boards_in_thread)
        finally:
            if not handed_off:
                self._tick_lock.release()

    async def run(self, adapter: Any) -> None:
        """Immediate tick at t0, then sleep to smallest t0 + 600*k > now until cancelled/fenced."""
        try:
            if self._stopped:
                return
            t0 = float(self._monotonic())
            next_expected = t0
            while not self._stopped:
                await self.tick_once(adapter)
                if self._stopped:
                    break
                now = float(self._monotonic())
                next_due = next_aligned_tick(t0, now, self._cadence_seconds)
                if next_due > next_expected + self._cadence_seconds + 1e-9:
                    skipped = (
                        int(round((next_due - next_expected) / self._cadence_seconds)) - 1
                    )
                    if skipped > 0:
                        logger.info(
                            "Skipping %d overdue cadence slot(s) (no catch-up) owner=%s",
                            skipped,
                            self.owner,
                        )
                next_expected = next_due
                await self._sleep(next_due - now)
        finally:
            self._stopped = True
            self._stop_engine()
            self._drain_once()

    def unload(self) -> Any:
        """Idempotent unload callback: fence, cancel driver task, drain engine."""
        self._stopped = True
        self._stop_engine()
        task = self._task
        if task is not None and not task.done():
            task.cancel()
        return self._drain_once()


@dataclass(frozen=True)
class HostDriverRegistration:
    """Result of per-instance host driver wiring during plugin register(ctx)."""

    registered: bool
    owner: str | None
    platform: str | None
    reason: str
    driver: HostAsyncDriver | None = None
    factory: Callable[[Any, Any], None] | None = None
    unload: Callable[[], Any] | None = None
    delivery: host_delivery.HostDelivery | None = None
    tool_runtime: watchdog.OfflineH1Runtime | None = None


class _TransientBoardActivityStore:
    """Per-transaction host_store-backed adapter for unheld board tool calls (closes deterministically)."""

    def __init__(
        self,
        slug: str,
        open_board_store: Callable[..., Any],
    ) -> None:
        self._slug = slug
        self._open_board_store = open_board_store

    @contextmanager
    def transaction(self, *, write: bool):
        try:
            board_store = self._open_board_store(
                self._slug,
                open_ledger=False,
                open_activity=True,
                open_receiver=False,
            )
        except Exception as exc:
            if (
                getattr(exc, "tool_error_code", None) == "storage_unavailable"
                or isinstance(exc, sqlite3.Error)
            ):
                raise handoff.HandoffError(
                    f"Board storage unavailable for {self._slug!r}: {exc}",
                    code="storage_unavailable",
                ) from exc
            raise
        try:
            try:
                board_store.check_board_identity()
            except Exception as exc:
                if (
                    getattr(exc, "tool_error_code", None) == "storage_unavailable"
                    or isinstance(exc, sqlite3.Error)
                ):
                    raise handoff.HandoffError(
                        f"Board storage unavailable for {self._slug!r}: {exc}",
                        code="storage_unavailable",
                    ) from exc
                raise
            activity_store = board_store.activity_store
            if activity_store is None:
                raise handoff.HandoffError(
                    f"Activity store unavailable for {self._slug!r}",
                    code="storage_unavailable",
                )
            with activity_store.transaction(write=write) as cur:
                yield cur
        finally:
            board_store.close()


def _resolve_authorized_card(
    scope: host_policy.PluginScope,
    *,
    board: str,
    task_id: str,
    run_id: int,
    revalidator: Callable[[str, str | None, str], card_predicate.CardSnapshot | None],
    expected_bound: handoff.PrincipalContext | None,
    operation: str | None,
    raise_on_revalidator_error: bool,
) -> tuple[
    host_policy.HostPolicy,
    host_policy.BoardPolicy,
    card_predicate.CardSnapshot,
    str,
] | None:
    pol_res = host_policy.load_policy(scope, at_register=False, check_session=True)
    if not pol_res.ok or pol_res.policy is None:
        return None
    policy = pol_res.policy
    auth = host_policy._resolve_card_auth(
        scope,
        policy,
        board=board,
        task_id=task_id,
        run_id=run_id,
        snapshot_revalidator=revalidator,
        raise_on_revalidator_error=raise_on_revalidator_error,
    )
    enforced = host_policy._enforce_bound_card_auth(
        auth,
        expected_bound=expected_bound,
        operation=operation,
    )
    if enforced is None:
        return None
    board_policy, snap, tenant = enforced
    return (policy, board_policy, snap, tenant)


def build_host_tool_runtime(
    *,
    scope: host_policy.PluginScope,
    engine: HostDriverEngine | None = None,
    delivery: host_delivery.HostDelivery | None = None,
    clock: Callable[[], int | float] | None = None,
    open_board_store: Callable[..., Any] | None = None,
    snapshot_revalidator: Callable[[str, str | None, str], card_predicate.CardSnapshot | None] | None = None,
) -> watchdog.OfflineH1Runtime | None:
    """Build per-instance OfflineH1Runtime resolving board service, task_state sync, and single-delivery inspection."""
    store_opener = host_store.open_board_store if open_board_store is None else open_board_store
    revalidator = (
        host_board.revalidate_card_snapshot
        if snapshot_revalidator is None
        else snapshot_revalidator
    )

    def _read_clock() -> int | float:
        if clock is not None:
            return clock()
        if engine is not None:
            return engine._clock()
        return time.time()

    def _check_held_board_identity(board: str, held_state: Any) -> None:
        try:
            held_state.board_store.check_board_identity()
        except handoff.HandoffError:
            raise
        except Exception as exc:
            if (
                getattr(exc, "tool_error_code", None) == "storage_unavailable"
                or isinstance(exc, sqlite3.Error)
            ):
                raise handoff.HandoffError(
                    f"Board storage unavailable for {board!r}: {exc}",
                    code="storage_unavailable",
                ) from exc
            raise

    def _active_held_state(board: str) -> Any | None:
        held_state = (
            engine._held_boards.get(board)
            if (engine is not None and not engine.stopped)
            else None
        )
        if (
            held_state is not None
            and not getattr(held_state.board_store, "_closed", False)
            and held_state.board_store.activity_store is not None
        ):
            return held_state
        return None

    def _sync_resolved_card_in_cursor(
        cur: sqlite3.Cursor,
        *,
        board: str,
        task_id: str,
        run_id: int,
        policy: host_policy.HostPolicy,
        board_policy: host_policy.BoardPolicy,
        snap: card_predicate.CardSnapshot,
        tenant: str,
    ) -> None:
        if type(snap.task.assignee) is not str or not snap.task.assignee.strip():
            raise handoff.HandoffError(
                "Qualified persistent H1 storage service is unavailable",
                code="unqualified_binding",
            )
        raw_now = _read_clock()
        if not _is_positive_finite(raw_now):
            raise handoff.HandoffError(
                "Qualified persistent H1 storage service is unavailable",
                code="unqualified_binding",
            )
        now_ts = float(raw_now)
        claim_token = (
            snap.task.claim_lock
            if (type(snap.task.claim_lock) is str and snap.task.claim_lock.strip())
            else None
        )
        eval_snap = (
            snap
            if snap.tenant == tenant
            else card_predicate.CardSnapshot(
                board_identity=snap.board_identity,
                tenant=tenant,
                task=snap.task,
                runs=snap.runs,
                comments=snap.comments,
                unsatisfied_parents=snap.unsatisfied_parents,
                board_archived=snap.board_archived,
            )
        )
        hold_reason = _extract_hold_reason(
            eval_snap,
            now_ts=now_ts,
            approved_scopes=frozenset(policy.approved_scopes()),
        )
        del board_policy
        handoff.SQLiteHandoffStore._sync_task_state_in_cursor(
            cur,
            board,
            tenant,
            task_id,
            run_id,
            snap.task.assignee,
            snap.task.status,
            claim_token,
            hold_reason,
        )

    def _resolve_service_impl(
        board: str,
        task_id: str,
        run_id: int,
        *,
        expected_bound: handoff.PrincipalContext | None,
        operation: str | None,
    ) -> handoff.OfflineHandoffService | None:
        resolved = _resolve_authorized_card(
            scope,
            board=board,
            task_id=task_id,
            run_id=run_id,
            revalidator=revalidator,
            expected_bound=expected_bound,
            operation=operation,
            raise_on_revalidator_error=True,
        )
        if resolved is None:
            return None
        _policy, _board_policy, snap, _tenant = resolved
        if type(snap.task.assignee) is not str or not snap.task.assignee.strip():
            return None

        raw_now = _read_clock()
        if not _is_positive_finite(raw_now):
            return None

        held_state = _active_held_state(board)
        if held_state is not None:
            _check_held_board_identity(board, held_state)
            return held_state.board_service

        return handoff.OfflineHandoffService(
            _TransientBoardActivityStore(board, store_opener),
            _ClockAdapter(_read_clock),
        )

    def _resolve_service(
        board: str,
        task_id: str,
        run_id: int,
    ) -> handoff.OfflineHandoffService | None:
        return _resolve_service_impl(
            board,
            task_id,
            run_id,
            expected_bound=None,
            operation=None,
        )

    def _resolve_service_bound(
        bound: handoff.PrincipalContext,
        operation: str,
    ) -> handoff.OfflineHandoffService | None:
        return _resolve_service_impl(
            bound.scope.board_id,
            bound.scope.task_id,
            bound.scope.manual_run_id,
            expected_bound=bound,
            operation=operation,
        )

    def _make_bound_write_preparer(
        bound: handoff.PrincipalContext,
        operation: str,
    ) -> Callable[[sqlite3.Cursor], None]:
        board = bound.scope.board_id
        task_id = bound.scope.task_id
        run_id = bound.scope.manual_run_id

        def _prepare_write(cur: sqlite3.Cursor) -> None:
            held_state = _active_held_state(board)
            if held_state is not None:
                _check_held_board_identity(board, held_state)
            resolved = _resolve_authorized_card(
                scope,
                board=board,
                task_id=task_id,
                run_id=run_id,
                revalidator=revalidator,
                expected_bound=bound,
                operation=operation,
                raise_on_revalidator_error=True,
            )
            if resolved is None:
                raise handoff.HandoffError(
                    "Qualified persistent H1 storage service is unavailable",
                    code="unqualified_binding",
                )
            policy, board_policy, snap, tenant = resolved
            _sync_resolved_card_in_cursor(
                cur,
                board=board,
                task_id=task_id,
                run_id=run_id,
                policy=policy,
                board_policy=board_policy,
                snap=snap,
                tenant=tenant,
            )

        return _prepare_write

    scoped_inspection: Callable[[str, str, int], handoff.SyntheticInspection | None] | None = None
    bound_inspection: Callable[[handoff.PrincipalContext, str], handoff.SyntheticInspection | None] | None = None
    verified_inspection_consumer: Callable[[handoff.PrincipalContext, str], handoff.SyntheticInspection | None] | None = None
    if delivery is not None:

        def _resolve_inspection_impl(
            board: str,
            task_id: str,
            run_id: int,
            *,
            expected_bound: handoff.PrincipalContext | None,
            operation: str,
            raise_on_unavailable: bool,
        ) -> handoff.SyntheticInspection | None:
            resolved = _resolve_authorized_card(
                scope,
                board=board,
                task_id=task_id,
                run_id=run_id,
                revalidator=revalidator,
                expected_bound=expected_bound,
                operation=operation,
                raise_on_revalidator_error=False,
            )
            if resolved is None:
                if raise_on_unavailable:
                    raise handoff.HandoffError(
                        "Qualified bound inspection context is unavailable",
                        code="unqualified_binding",
                    )
                return None
            _, _, _, tenant = resolved
            return delivery.consume_heartbeat_inspection(
                board=board,
                tenant=tenant,
                task_id=task_id,
                run_id=run_id,
            )

        def _resolve_inspection(
            board: str,
            task_id: str,
            run_id: int,
        ) -> handoff.SyntheticInspection | None:
            return _resolve_inspection_impl(
                board,
                task_id,
                run_id,
                expected_bound=None,
                operation=watchdog.OP_MANUAL_HEARTBEAT,
                raise_on_unavailable=False,
            )

        def _resolve_inspection_bound(
            bound: handoff.PrincipalContext,
            operation: str,
        ) -> handoff.SyntheticInspection | None:
            return _resolve_inspection_impl(
                bound.scope.board_id,
                bound.scope.task_id,
                bound.scope.manual_run_id,
                expected_bound=bound,
                operation=operation,
                raise_on_unavailable=True,
            )

        def _consume_inspection_verified(
            bound: handoff.PrincipalContext,
            operation: str,
        ) -> handoff.SyntheticInspection | None:
            del operation
            return delivery.consume_heartbeat_inspection(
                board=bound.scope.board_id,
                tenant=bound.scope.tenant_id,
                task_id=bound.scope.task_id,
                run_id=bound.scope.manual_run_id,
            )

        scoped_inspection = _resolve_inspection
        bound_inspection = _resolve_inspection_bound
        verified_inspection_consumer = _consume_inspection_verified

    runtime = host_policy.build_host_h1_runtime(
        scope,
        scoped_service_resolver=_resolve_service,
        initial_policy_loader=lambda: host_policy.load_policy(
            scope,
            at_register=True,
            check_session=False,
            read_status=lambda: None,
        ),
        snapshot_revalidator=revalidator,
        scoped_inspection_resolver=scoped_inspection,
    )
    if runtime is not None:
        runtime._set_bound_resolvers(
            bound_service_resolver=_resolve_service_bound,
            bound_inspection_resolver=bound_inspection,
            bound_write_preparer=_make_bound_write_preparer,
            verified_inspection_consumer=verified_inspection_consumer,
        )
        runtime._enable_immediate_route_unavailable()
    return runtime


def wire_host_driver(ctx: Any) -> HostDriverRegistration:
    """Wire per-instance platform handler factory, delivery hooks, and single host_unload on ctx."""
    scope = host_policy.PluginScope.capture_at_register(ctx)
    sres = host_policy.scope_ok(
        scope,
        at_register=True,
        check_session=False,
        read_status=lambda: None,
    )
    if not sres.ok or sres.owner is None:
        logger.warning(
            "Host driver not wired at register: reason=%s owner=%s",
            sres.reason,
            scope.owner,
        )
        return HostDriverRegistration(
            registered=False,
            owner=scope.owner,
            platform=None,
            reason=sres.reason,
        )
    owner = sres.owner

    pol_res = host_policy.load_policy(
        scope,
        at_register=True,
        check_session=False,
        read_status=lambda: None,
    )
    if not pol_res.ok or pol_res.policy is None:
        logger.info(
            "Host driver not wired at register: reason=%s owner=%s",
            pol_res.reason,
            owner,
        )
        return HostDriverRegistration(
            registered=False,
            owner=owner,
            platform=None,
            reason=pol_res.reason,
        )
    policy = pol_res.policy

    if policy.self_delivery is None:
        has_tenant = any(entry.tenant is not None for entry in policy.boards)
        if not has_tenant or not _monitor_allowed(ctx):
            if has_tenant:
                logger.warning('self_delivery_unconfigured: no Gateway injection consent for owner=%s', owner)
            tool_runtime = build_host_tool_runtime(scope=scope, engine=None, delivery=None)
            return HostDriverRegistration(
                registered=False, owner=owner, platform=None,
                reason="self_delivery_unconfigured", tool_runtime=tool_runtime,
            )

    platform = policy.self_delivery.platform if policy.self_delivery else None
    engine_ref: list[HostDriverEngine] = []

    def _engine_stopped() -> bool:
        return bool(engine_ref and engine_ref[0].stopped)

    def _held_service_for(slug: str) -> handoff.OfflineHandoffService | None:
        if not engine_ref:
            return None
        st = engine_ref[0]._held_boards.get(slug)
        return None if st is None else st.board_service

    def _held_activity_for(slug: str) -> handoff.SQLiteHandoffStore | None:
        if not engine_ref:
            return None
        st = engine_ref[0]._held_boards.get(slug)
        return None if st is None else st.board_store.activity_store

    delivery = host_delivery.HostDelivery(
        scope=scope,
        self_delivery=policy.self_delivery,
        stop_predicate=_engine_stopped,
        held_service_accessor=_held_service_for,
        held_activity_accessor=_held_activity_for,
    )
    engine = HostDriverEngine(
        scope=scope,
        registered_policy=policy,
        route_resolver=delivery.resolve_route if delivery else None,
        delivery_sink=delivery.deliver if delivery else None,
        delivery_records_provider=delivery.drain_board_deliveries if delivery else None,
    )
    engine_ref.append(engine)
    driver = HostAsyncDriver(engine=engine, scope=scope)

    def _kmw_platform_factory(native: Any, adapter: Any, *, connected_platform: str | None = None) -> None:
        del native
        if driver.stopped:
            return
        if connected_platform is None:
            transport = getattr(adapter, 'platform', None)
            connected_platform = getattr(transport, 'value', transport) or platform
            if not connected_platform:
                return
        connect_scope = host_policy.scope_ok(
            scope,
            at_register=True,
            check_session=False,
            read_status=lambda: None,
        )
        if not connect_scope.ok or connect_scope.owner != owner:
            logger.warning(
                "Refusing driver spawn at connect: reason=%s owner=%s",
                connect_scope.reason,
                owner,
            )
            return
        driver._adapters[connected_platform] = adapter
        delivery._adapters = driver._adapters
        if driver.task is not None:
            return
        coro = driver.run(adapter)
        try:
            task = ctx.spawn_task(coro, name=DRIVER_TASK_NAME)
        except Exception:
            coro.close()
            logger.exception(
                "Failed to spawn %s task for owner=%s platform=%s",
                DRIVER_TASK_NAME,
                owner,
                platform,
            )
            return
        driver.attach_task(task)

    def host_unload() -> None:
        driver.unload()

    # Host connect callbacks are registered by name, not by wildcard. Include
    # deferred plugin transports without loading their SDKs.
    from gateway.config import Platform
    from gateway.platform_registry import platform_registry

    names = {p.value for p in Platform} | platform_registry.registered_names()
    for target in dict.fromkeys((platform, *sorted(names))):
        if target:
            ctx.register_platform_handler(target, partial(_kmw_platform_factory, connected_platform=target))
    register_hook = getattr(ctx, "register_hook", None)
    if delivery is not None and callable(register_hook):
        register_hook("pre_llm_call", delivery.on_pre_llm_call)
        register_hook("post_llm_call", delivery.on_post_llm_call)
    elif delivery is not None:
        logger.warning(
            "Host driver context lacks register_hook; delivery hooks not registered for owner=%s",
            owner,
        )
    ctx.on_unload(host_unload)
    tool_runtime = build_host_tool_runtime(
        scope=scope,
        engine=engine,
        delivery=delivery,
    )
    return HostDriverRegistration(
        registered=True,
        owner=owner,
        platform=platform,
        reason="ok",
        driver=driver,
        factory=_kmw_platform_factory,
        unload=host_unload,
        delivery=delivery,
        tool_runtime=tool_runtime,
    )
