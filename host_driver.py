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
import json
import logging
import math
import secrets
import sqlite3
import threading
import time
from typing import Any
import uuid

from gateway import status as _gateway_status

from . import card_predicate, handoff, host_board, host_delivery, host_policy, host_store, watchdog


logger = logging.getLogger(__name__)

CADENCE_SECONDS: float = 600.0
RECIPIENT_POLL_INTERVAL_SECONDS: float = 0.25
DRIVER_TASK_NAME: str = "kmw-runner"
HANDOFF_WAKE_PREFIX: str = "KMW-HANDOFF/1 "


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


def _with_tenant(
    snap: card_predicate.CardSnapshot,
    tenant_id: str,
) -> card_predicate.CardSnapshot:
    if snap.tenant == tenant_id:
        return snap
    return card_predicate.CardSnapshot(
        board_identity=snap.board_identity,
        tenant=tenant_id,
        task=snap.task,
        runs=snap.runs,
        comments=snap.comments,
        unsatisfied_parents=snap.unsatisfied_parents,
        board_archived=snap.board_archived,
    )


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
        recipient_handoff: RecipientHandoffCoordinator | None = None,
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
        self._recipient_handoff = recipient_handoff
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

    def _policy_drifted(self, policy: host_policy.HostPolicy) -> bool:
        registered = self._registered_policy
        if registered is None:
            return False
        monitoring = registered.self_delivery is None
        return (
            policy.self_delivery != registered.self_delivery
            or (monitoring and (policy != registered or not _monitor_allowed(self._scope.ctx)))
        )

    def _make_board_handoff_service(
        self,
        activity_store: handoff.SQLiteHandoffStore,
        owner: str,
    ) -> handoff.OfflineHandoffService:
        rh = self._recipient_handoff
        return handoff.OfflineHandoffService(
            activity_store,
            _ClockAdapter(self._clock),
            reminder_recipient=owner,
            allow_immediate=rh.allow_immediate if rh is not None else None,
            recipient_eligibility=rh.check_admissibility if rh is not None else None,
        )

    def _run_narrow_h1_scan(
        self,
        *,
        slug: str,
        policy: host_policy.HostPolicy,
        board_service: handoff.OfflineHandoffService,
        running_snapshots: Sequence[card_predicate.CardSnapshot],
    ) -> tuple[dict[str, Any], dict[str, str]]:
        mint_holder: list[CardH1MintResult] = [
            CardH1MintResult((), {}, "not_evaluated")
        ]

        def _h1_provider() -> tuple[watchdog.OfflineH1Runtime, ...]:
            minted = build_card_h1_runtimes(
                slug=slug,
                scope=self._scope,
                policy=policy,
                board_service=board_service,
                running_snapshots=running_snapshots,
                is_runner=False,
                dispatcher_guard=self._dispatcher_guard,
                assignee_gate_builder=self._assignee_gate_builder,
                scope_checker=self._scope_checker,
            )
            mint_holder[0] = minted
            return minted.runtimes

        rh = self._recipient_handoff
        narrow_rt = NarrowH1ScanRuntime(
            clock=self._clock,
            dispatcher_guard=self._dispatcher_guard,
            route_resolver=rh.resolve_route if rh is not None else self._route_resolver,
            delivery_sink=rh.deliver if rh is not None else self._delivery_sink,
        )
        h1_coord = self._coordinator_factory()
        h1_res = h1_coord.scan_h1_once(
            narrow_rt,
            h1_runtime_provider=_h1_provider,
        )
        return h1_res, dict(mint_holder[0].card_reasons)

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
            board_service = self._make_board_handoff_service(
                board_store.activity_store, owner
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
                h1_route_resolver=(
                    self._recipient_handoff.resolve_route
                    if self._recipient_handoff is not None
                    else None
                ),
                h1_delivery_sink=(
                    self._recipient_handoff.deliver
                    if self._recipient_handoff is not None
                    else None
                ),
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
            board_service = self._make_board_handoff_service(
                board_store.activity_store, owner
            )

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
            h1_res, card_reasons = self._run_narrow_h1_scan(
                slug=slug,
                policy=policy,
                board_service=board_service,
                running_snapshots=running_snaps,
            )
            return {
                **owner_result,
                "h1_scan": h1_res,
                "projection": proj.to_dict(),
                "h1_card_reasons": card_reasons,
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

        monitoring = self._registered_policy is not None and self._registered_policy.self_delivery is None
        if self._policy_drifted(policy):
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

    def run_recipient_handoffs(self) -> dict[str, Any]:
        """Bounded check of shared committed activity.db for tasks with trusted recipient bindings."""
        if self._stopped:
            return {
                "ok": False,
                "reason": "engine_stopped",
                "owner": self._scope.owner,
                "boards": {},
            }
        if self._recipient_handoff is None:
            return {
                "ok": True,
                "reason": "recipient_handoff_disabled",
                "owner": self._scope.owner,
                "boards": {},
            }

        scope_res = self._scope_checker(self._scope)
        if not scope_res.ok or scope_res.owner is None:
            return {
                "ok": False,
                "reason": scope_res.reason,
                "owner": scope_res.owner or self._scope.owner,
                "boards": {},
            }
        owner = scope_res.owner
        if owner != self._recipient_handoff.owner:
            return {
                "ok": False,
                "reason": "scope_owner_mismatch",
                "owner": owner,
                "boards": {},
            }

        pol_res = self._resolve_policy(owner)
        if not pol_res.ok or pol_res.policy is None:
            return {
                "ok": False,
                "reason": pol_res.reason,
                "owner": owner,
                "boards": {},
            }
        policy = pol_res.policy

        if self._policy_drifted(policy):
            return {
                "ok": False,
                "reason": "driver_policy_changed",
                "owner": owner,
                "boards": {},
            }
        if not _monitor_allowed(self._scope.ctx):
            return {
                "ok": False,
                "reason": "gateway_injection_not_consented",
                "owner": owner,
                "boards": {},
            }

        guard_ok, guard_reason = self._dispatcher_guard()
        if not guard_ok:
            return {
                "ok": True,
                "reason": guard_reason,
                "owner": owner,
                "boards": {},
            }

        bindings = self._recipient_handoff.bindings.snapshot_bindings()
        if not bindings:
            return {
                "ok": True,
                "reason": "no_bindings",
                "owner": owner,
                "boards": {},
            }

        now_ts = self._safe_now()
        if now_ts is None:
            return {
                "ok": False,
                "reason": "invalid_clock",
                "owner": owner,
                "boards": {},
            }

        try:
            raw_slugs = self._list_boards(policy.board_names())
        except host_board.HostBoardError as exc:
            return {
                "ok": False,
                "reason": exc.code,
                "owner": owner,
                "boards": {},
            }
        approved_slugs = {
            slug for slug in raw_slugs if type(slug) is str and slug != "default"
        }

        by_board: dict[str, list[TrustedRecipientBinding]] = {}
        for binding in bindings:
            if binding.recipient_id != owner:
                continue
            if binding.board_id not in approved_slugs:
                continue
            entry = policy.find_board_entry(binding.board_id, binding.tenant_id)
            if (
                entry is None
                or entry.board != binding.board_id
                or entry.tenant != binding.tenant_id
            ):
                continue
            if not self._recipient_handoff.is_platform_connected(binding.platform):
                continue
            by_board.setdefault(binding.board_id, []).append(binding)

        if not by_board:
            return {
                "ok": True,
                "reason": "no_connected_bindings",
                "owner": owner,
                "boards": {},
            }

        approved_scopes = frozenset(policy.approved_scopes())
        board_results: dict[str, dict[str, Any]] = {}

        for slug, board_bindings in by_board.items():
            if self._stopped:
                break
            running_candidates: list[
                tuple[TrustedRecipientBinding, card_predicate.CardSnapshot]
            ] = []
            for binding in board_bindings:
                try:
                    persisted = self._recipient_handoff._persisted_task_reader(
                        slug, binding.tenant_id, binding.task_id
                    )
                except Exception:
                    continue
                if persisted is None:
                    continue
                snap, created_by, persisted_session_id = persisted
                if (
                    not isinstance(snap, card_predicate.CardSnapshot)
                    or snap.board_archived
                    or snap.board_identity != slug
                    or snap.task.id != binding.task_id
                    or snap.task.tenant != binding.tenant_id
                    or (snap.tenant is not None and snap.tenant != binding.tenant_id)
                    or snap.task.status != "running"
                    or type(snap.task.current_run_id) is not int
                    or snap.task.current_run_id <= 0
                    or not _is_raw_nonempty_str(snap.task.assignee)
                    or snap.task.assignee == owner
                    or created_by != owner
                    or persisted_session_id != binding.session_id
                ):
                    continue
                running_candidates.append((binding, snap))

            if not running_candidates:
                continue

            held_state = self._held_boards.get(slug)
            transient_store: host_store.BoardStore | None = None
            try:
                if (
                    held_state is not None
                    and not getattr(held_state.board_store, "_closed", False)
                    and held_state.board_store.activity_store is not None
                ):
                    held_state.board_store.check_board_identity()
                    activity_store = held_state.board_store.activity_store
                else:
                    transient_store = self._open_board_store(
                        slug,
                        open_ledger=False,
                        open_activity=True,
                        open_receiver=False,
                    )
                    transient_store.check_board_identity()
                    activity_store = transient_store.activity_store
                if activity_store is None:
                    continue

                active_snaps: list[card_predicate.CardSnapshot] = []
                snapshot_revalidator = self._snapshot_revalidator_factory(slug)
                for binding, snap in running_candidates:
                    try:
                        existing_state = activity_store.get_task_snapshot(
                            board_id=slug,
                            tenant_id=binding.tenant_id,
                            task_id=binding.task_id,
                        )
                    except handoff.ScopeMismatchError:
                        continue
                    if existing_state is None:
                        continue
                    task = snap.task
                    run_id = task.current_run_id
                    assert type(run_id) is int and run_id > 0
                    assert _is_raw_nonempty_str(task.assignee)
                    claim_token = (
                        task.claim_lock
                        if (type(task.claim_lock) is str and task.claim_lock.strip())
                        else None
                    )
                    eval_snap = _with_tenant(snap, binding.tenant_id)
                    hold_reason = _extract_hold_reason(
                        eval_snap,
                        now_ts=now_ts,
                        approved_scopes=approved_scopes,
                    )

                    def _is_still_current(
                        _slug: str = slug,
                        _tenant: str = binding.tenant_id,
                        _task_id: str = binding.task_id,
                        _run_id: int = run_id,
                        _assignee: str = task.assignee,
                        _claim: str | None = claim_token,
                    ) -> bool:
                        fresh = snapshot_revalidator(_slug, _tenant, _task_id)
                        if (
                            fresh is None
                            or not isinstance(fresh, card_predicate.CardSnapshot)
                            or fresh.board_archived
                            or fresh.board_identity != _slug
                            or fresh.task.id != _task_id
                            or fresh.task.tenant != _tenant
                            or (fresh.tenant is not None and fresh.tenant != _tenant)
                        ):
                            return False
                        fresh_claim = (
                            fresh.task.claim_lock
                            if (
                                type(fresh.task.claim_lock) is str
                                and fresh.task.claim_lock.strip()
                            )
                            else None
                        )
                        return (
                            fresh.task.status == "running"
                            and fresh.task.current_run_id == _run_id
                            and fresh.task.assignee == _assignee
                            and fresh_claim == _claim
                        )

                    try:
                        applied = activity_store._sync_task_state_if_current(
                            slug,
                            binding.tenant_id,
                            binding.task_id,
                            run_id,
                            task.assignee,
                            task.status,
                            claim_token,
                            hold_reason,
                            is_current=_is_still_current,
                        )
                    except handoff.ValidationError:
                        continue
                    if applied:
                        active_snaps.append(snap)

                if not active_snaps:
                    continue

                board_service = self._make_board_handoff_service(
                    activity_store, owner
                )
                h1_res, card_reasons = self._run_narrow_h1_scan(
                    slug=slug,
                    policy=policy,
                    board_service=board_service,
                    running_snapshots=tuple(active_snaps),
                )
                board_results[slug] = {
                    "h1_scan": h1_res,
                    "h1_card_reasons": card_reasons,
                }
            except host_board.HostBoardError as exc:
                board_results[slug] = {
                    "h1_scan": {
                        "ok": False,
                        "scanned": False,
                        "code": exc.code,
                        "error": str(exc),
                    }
                }
            except Exception as exc:
                logger.exception(
                    "Recipient handoff check failed for slug=%s owner=%s",
                    slug,
                    owner,
                )
                board_results[slug] = {
                    "h1_scan": {
                        "ok": False,
                        "scanned": False,
                        "code": "recipient_handoff_scan_error",
                        "error": str(exc),
                    }
                }
            finally:
                if transient_store is not None:
                    try:
                        transient_store.close()
                    except Exception:
                        pass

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
        recipient_handoff: RecipientHandoffCoordinator | None = None,
        recipient_poll_interval: float = RECIPIENT_POLL_INTERVAL_SECONDS,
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
        if not _is_positive_finite(recipient_poll_interval):
            raise ValueError(
                f"recipient_poll_interval must be positive and finite, got {recipient_poll_interval!r}"
            )

        self._engine = engine
        self._scope = scope
        self._scope_checker = (
            host_policy.scope_ok if scope_checker is None else scope_checker
        )
        self._check_paused = check_paused
        self._monotonic = time.monotonic if monotonic is None else monotonic
        self._sleep = asyncio.sleep if sleep is None else sleep
        self._cadence_seconds = float(cadence_seconds)
        self._recipient_handoff = recipient_handoff
        self._recipient_poll_interval = float(recipient_poll_interval)
        self._stopped: bool = False
        self._drained: bool = False
        self._last_shutdown_result: Any = None
        self._task: asyncio.Task[Any] | None = None
        self._adapters: dict[str, Any] = {}
        self._tick_lock = threading.Lock()
        self._shutdown_lock = threading.Lock()
        self._wake_lock = threading.Lock()
        self._wake_loop: asyncio.AbstractEventLoop | None = None
        self._wake_event: asyncio.Event | None = None
        self._wake_pending: bool = False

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

    def _run_in_thread(self, worker_fn: Callable[[], Any]) -> Any:
        try:
            return worker_fn()
        finally:
            try:
                if self._stopped:
                    self._drain_once()
            finally:
                self._tick_lock.release()

    def _run_recipient_handoffs(self) -> Any:
        fn = getattr(self._engine, "run_recipient_handoffs", None)
        if callable(fn):
            return fn()
        return {"ok": True, "reason": "recipient_handoff_disabled", "boards": {}}

    def notify_recipient_binding(self) -> None:
        """Thread-safely wake the async driver sleep loop when a trusted binding or reconnect arrives."""
        with self._wake_lock:
            self._wake_pending = True
            loop = self._wake_loop
            event = self._wake_event
        if loop is not None and event is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(event.set)
            except RuntimeError:
                pass

    async def _run_gated_tick(
        self,
        adapter: Any,
        worker_fn: Callable[[], Any],
        *,
        log_skips: bool,
    ) -> dict[str, Any]:
        if self._stopped:
            return {"ok": True, "skipped": True, "reason": "driver_stopped"}

        if not self._tick_lock.acquire(blocking=False):
            if log_skips:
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
                if log_skips:
                    logger.exception(
                        "Skipping tick: reason=scope_check_error owner=%s",
                        self.owner,
                    )
                return {"ok": False, "skipped": True, "reason": "scope_check_error"}
            if not getattr(sres, "ok", False):
                reason = getattr(sres, "reason", None) or "scope_failed"
                if log_skips:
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
                if log_skips:
                    logger.exception(
                        "Skipping tick: reason=estop_check_error owner=%s",
                        self.owner,
                    )
                return {"ok": False, "skipped": True, "reason": "estop_check_error"}
            if paused:
                if log_skips:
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
                if log_skips:
                    logger.info(
                        "Skipping tick: reason=adapter_disconnected owner=%s",
                        self.owner,
                    )
                return {"ok": True, "skipped": True, "reason": "adapter_disconnected"}

            handed_off = True
            return await asyncio.to_thread(self._run_in_thread, worker_fn)
        finally:
            if not handed_off:
                self._tick_lock.release()

    async def tick_recipient_handoffs(self, adapter: Any) -> dict[str, Any]:
        """Run one gated bounded recipient-handoff check via asyncio.to_thread."""
        return await self._run_gated_tick(
            adapter, self._run_recipient_handoffs, log_skips=False
        )

    async def _sleep_or_wake(self, delay: float, wake_event: asyncio.Event) -> bool:
        """Sleep for `delay` seconds unless woken early by `wake_event`. Returns True if woken early."""
        sleep_task = asyncio.create_task(self._sleep(delay))
        wake_task = asyncio.create_task(wake_event.wait())
        try:
            done, pending = await asyncio.wait(
                {sleep_task, wake_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            for task in (sleep_task, wake_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(sleep_task, wake_task, return_exceptions=True)
            raise

        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        if sleep_task in done:
            sleep_task.result()
            return False

        with self._wake_lock:
            self._wake_pending = False
            wake_event.clear()
        return True

    async def tick_once(self, adapter: Any) -> dict[str, Any]:
        """Run one gated tick via asyncio.to_thread(engine.run_boards), skipping+logging if blocked."""
        return await self._run_gated_tick(
            adapter, self._engine.run_boards, log_skips=True
        )

    async def run(self, adapter: Any) -> None:
        """Immediate tick at t0, then sleep to smallest t0 + 600*k > now until cancelled/fenced."""
        wake_event: asyncio.Event | None = None
        if self._recipient_handoff is not None:
            loop = asyncio.get_running_loop()
            wake_event = asyncio.Event()
            with self._wake_lock:
                self._wake_loop = loop
                self._wake_event = wake_event
                if self._wake_pending:
                    self._wake_pending = False
                    wake_event.set()
        try:
            if self._stopped:
                return
            t0 = float(self._monotonic())
            next_expected = t0
            while not self._stopped:
                await self.tick_once(adapter)
                if self._stopped:
                    break
                if (
                    self._recipient_handoff is not None
                    and self._recipient_handoff.bindings.has_bindings()
                ):
                    await self.tick_recipient_handoffs(adapter)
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
                if wake_event is None or self._recipient_handoff is None:
                    await self._sleep(next_due - now)
                else:
                    while not self._stopped:
                        cur = float(self._monotonic())
                        remaining = next_due - cur
                        if remaining <= 0.0:
                            break
                        if self._recipient_handoff.bindings.has_bindings():
                            delay = min(self._recipient_poll_interval, remaining)
                            await self._sleep_or_wake(delay, wake_event)
                            if self._stopped:
                                break
                            if float(self._monotonic()) < next_due:
                                await self.tick_recipient_handoffs(adapter)
                            else:
                                break
                        else:
                            woke_early = await self._sleep_or_wake(remaining, wake_event)
                            if not woke_early:
                                break
                            if not self._stopped and self._recipient_handoff.bindings.has_bindings():
                                await self.tick_recipient_handoffs(adapter)
        finally:
            if wake_event is not None:
                with self._wake_lock:
                    self._wake_loop = None
                    self._wake_event = None
            self._stopped = True
            self._stop_engine()
            self._drain_once()

    def unload(self) -> Any:
        """Idempotent unload callback: fence, cancel driver task, drain engine."""
        self._stopped = True
        self._stop_engine()
        self.notify_recipient_binding()
        task = self._task
        if task is not None and not task.done():
            task.cancel()
        return self._drain_once()


def _is_raw_nonempty_str(value: Any) -> bool:
    return type(value) is str and bool(value) and not value.isspace()


@dataclass(frozen=True)
class TrustedRecipientBinding:
    """Per-instance verified recipient-owned session binding for one task."""

    recipient_id: str
    board_id: str
    tenant_id: str
    task_id: str
    session_key: str
    platform: str
    session_id: str
    captured_at: float


def _default_session_context_reader() -> tuple[str | None, str | None, str | None, str | None]:
    try:
        from gateway import session_context
    except Exception:
        return (None, None, None, None)
    return (
        session_context.bound_session_key(),
        session_context.bound_session_env("HERMES_SESSION_PLATFORM"),
        session_context.bound_session_env("HERMES_SESSION_ID"),
        session_context.bound_session_env("HERMES_SESSION_PROFILE"),
    )


def _default_read_persisted_task(
    board: str,
    tenant: str,
    task_id: str,
) -> tuple[card_predicate.CardSnapshot, str | None, str | None] | None:
    snap = host_board.revalidate_card_snapshot(board, tenant, task_id)
    if snap is None or not isinstance(snap, card_predicate.CardSnapshot):
        return None
    created_by = getattr(snap.task, "created_by", None)
    session_id = getattr(snap.task, "session_id", None)
    if not (_is_raw_nonempty_str(created_by) and _is_raw_nonempty_str(session_id)):
        try:
            from hermes_cli import kanban_db
        except Exception:
            return None
        try:
            with host_board.open_readonly_board_connection(board) as conn:
                task_row = kanban_db.get_task(conn, task_id)
        except Exception:
            return None
        if (
            task_row is None
            or getattr(task_row, "id", None) != task_id
            or getattr(task_row, "tenant", None) != tenant
        ):
            return None
        created_by = getattr(task_row, "created_by", None)
        session_id = getattr(task_row, "session_id", None)
    return (snap, created_by, session_id)


def _is_registered_create_call(tool_name: Any, args: Mapping[str, Any]) -> bool:
    if tool_name == "kanban_create":
        return True
    if tool_name == "kanban":
        action_keys = [key for key in ("action", "command", "operation") if key in args]
        return bool(action_keys) and all(args.get(key) == "create" for key in action_keys)
    return False


class RecipientBindingRegistry:
    """In-memory, recipient-owned task->session bindings captured from verified create turns."""

    def __init__(
        self,
        *,
        scope: host_policy.PluginScope,
        owner: str,
        stop_predicate: Callable[[], bool] | None = None,
        policy_loader: Callable[[], host_policy.PolicyLoadResult] | None = None,
        session_context_reader: Callable[
            [], tuple[str | None, str | None, str | None, str | None]
        ]
        | None = None,
        persisted_task_reader: Callable[
            [str, str, str],
            tuple[card_predicate.CardSnapshot, str | None, str | None] | None,
        ]
        | None = None,
        clock: Callable[[], int | float] | None = None,
    ) -> None:
        self._scope = scope
        self._owner = owner
        self._stop_predicate = (lambda: False) if stop_predicate is None else stop_predicate
        self._policy_loader = (
            (lambda: host_policy.load_policy(scope, at_register=False, check_session=False))
            if policy_loader is None
            else policy_loader
        )
        self._session_context_reader = (
            _default_session_context_reader
            if session_context_reader is None
            else session_context_reader
        )
        self._persisted_task_reader = (
            _default_read_persisted_task
            if persisted_task_reader is None
            else persisted_task_reader
        )
        self._clock: Callable[[], int | float] = time.time if clock is None else clock
        self._lock = threading.Lock()
        self._bindings: dict[tuple[str, str, str], TrustedRecipientBinding] = {}
        self._invalidated_generations: dict[tuple[str, str, str], None] = {}
        self._on_binding_added: Callable[[], None] | None = None

    def set_on_binding_added(self, callback: Callable[[], None] | None) -> None:
        with self._lock:
            self._on_binding_added = callback

    def has_bindings(self) -> bool:
        with self._lock:
            return any(
                (b.platform, b.session_key, b.session_id) not in self._invalidated_generations
                for b in self._bindings.values()
            )

    def get(
        self,
        board_id: str,
        tenant_id: str,
        task_id: str,
    ) -> TrustedRecipientBinding | None:
        if not (
            _is_raw_nonempty_str(board_id)
            and _is_raw_nonempty_str(tenant_id)
            and _is_raw_nonempty_str(task_id)
        ):
            return None
        with self._lock:
            binding = self._bindings.get((board_id, tenant_id, task_id))
            if binding is None:
                return None
            if (
                binding.platform,
                binding.session_key,
                binding.session_id,
            ) in self._invalidated_generations:
                return None
            return binding

    def snapshot_bindings(self) -> tuple[TrustedRecipientBinding, ...]:
        with self._lock:
            return tuple(
                b
                for b in self._bindings.values()
                if (b.platform, b.session_key, b.session_id) not in self._invalidated_generations
            )

    def invalidate_session_generation(
        self,
        *,
        platform: str,
        session_key: str,
        obsolete_session_id: str,
    ) -> int:
        """Invalidate bindings pinned to a provably obsolete session_id generation on (platform, session_key)."""
        if not (
            _is_raw_nonempty_str(platform)
            and _is_raw_nonempty_str(session_key)
            and _is_raw_nonempty_str(obsolete_session_id)
        ):
            return 0
        gen_key = (platform, session_key, obsolete_session_id)
        removed = 0
        with self._lock:
            self._invalidated_generations[gen_key] = None
            while len(self._invalidated_generations) > 512:
                oldest = next(iter(self._invalidated_generations))
                self._invalidated_generations.pop(oldest, None)
            stale_keys = [
                key
                for key, existing in self._bindings.items()
                if (
                    existing.recipient_id == self._owner
                    and existing.platform == platform
                    and existing.session_key == session_key
                    and existing.session_id == obsolete_session_id
                )
            ]
            for key in stale_keys:
                self._bindings.pop(key, None)
                removed += 1
        return removed

    def clear(self) -> None:
        with self._lock:
            self._bindings.clear()
            self._invalidated_generations.clear()

    def on_post_tool_call(self, **kwargs: Any) -> None:
        if self._stop_predicate():
            return
        if kwargs.get("status") != "ok":
            return
        if kwargs.get("error_type") is not None or kwargs.get("error_message") is not None:
            return
        args = kwargs.get("args")
        if not isinstance(args, Mapping):
            return
        if not _is_registered_create_call(kwargs.get("tool_name"), args):
            return

        raw_result = kwargs.get("result")
        parsed: Any = None
        if type(raw_result) is str:
            try:
                parsed = json.loads(raw_result)
            except ValueError:
                return
        elif isinstance(raw_result, Mapping):
            parsed = raw_result
        if not isinstance(parsed, Mapping):
            return
        if parsed.get("ok") is False or parsed.get("error") is not None:
            return

        board = args.get("board")
        tenant = args.get("tenant")
        task_id = parsed.get("task_id")
        if not (
            _is_raw_nonempty_str(board)
            and board != "default"
            and _is_raw_nonempty_str(tenant)
            and _is_raw_nonempty_str(task_id)
        ):
            return
        if parsed.get("board") is not None and parsed.get("board") != board:
            return
        if parsed.get("tenant") is not None and parsed.get("tenant") != tenant:
            return

        try:
            bound_key, bound_platform, bound_session_id, bound_profile = (
                self._session_context_reader()
            )
        except Exception:
            return
        if not (
            _is_raw_nonempty_str(bound_key)
            and _is_raw_nonempty_str(bound_platform)
            and _is_raw_nonempty_str(bound_session_id)
            and _is_raw_nonempty_str(bound_profile)
        ):
            return
        if bound_profile != self._owner:
            return
        hook_session_id = kwargs.get("session_id")
        if hook_session_id is not None and (
            type(hook_session_id) is not str or hook_session_id != bound_session_id
        ):
            return

        try:
            pol_res = self._policy_loader()
        except Exception:
            return
        if not pol_res.ok or pol_res.policy is None or pol_res.policy.owner != self._owner:
            return
        board_entry = pol_res.policy.find_board_entry(board, tenant)
        if (
            board_entry is None
            or board_entry.board != board
            or board_entry.tenant != tenant
        ):
            return

        try:
            persisted = self._persisted_task_reader(board, tenant, task_id)
        except Exception:
            return
        if persisted is None:
            return
        snap, created_by, persisted_session_id = persisted
        if (
            not isinstance(snap, card_predicate.CardSnapshot)
            or snap.board_archived
            or snap.board_identity != board
            or snap.task.id != task_id
            or snap.task.tenant != tenant
            or (snap.tenant is not None and snap.tenant != tenant)
        ):
            return
        if created_by != self._owner or persisted_session_id != bound_session_id:
            return
        if args.get("assignee") is not None and snap.task.assignee != args.get("assignee"):
            return

        raw_now = self._clock()
        if not _is_positive_finite(raw_now):
            return

        binding = TrustedRecipientBinding(
            recipient_id=self._owner,
            board_id=board,
            tenant_id=tenant,
            task_id=task_id,
            session_key=bound_key,
            platform=bound_platform,
            session_id=bound_session_id,
            captured_at=float(raw_now),
        )
        key = (board, tenant, task_id)
        gen_key = (bound_platform, bound_key, bound_session_id)
        notify_cb: Callable[[], None] | None = None
        with self._lock:
            if gen_key in self._invalidated_generations:
                logger.warning(
                    "Ignoring recipient binding for invalidated session generation board=%s task=%s owner=%s",
                    board,
                    task_id,
                    self._owner,
                )
                return
            existing = self._bindings.get(key)
            if existing is not None:
                if existing != binding:
                    logger.warning(
                        "Ignoring conflicting recipient binding replay for board=%s task=%s owner=%s",
                        board,
                        task_id,
                        self._owner,
                    )
                return
            self._bindings[key] = binding
            notify_cb = self._on_binding_added
        if callable(notify_cb):
            try:
                notify_cb()
            except Exception:
                logger.debug("Recipient binding wake callback failed", exc_info=True)


@dataclass(frozen=True)
class _PendingHandoffWake:
    recipient_id: str
    board_id: str
    tenant_id: str
    task_id: str
    run_id: int
    handoff_id: str
    attempt_id: int
    attempt_number: int
    binding: TrustedRecipientBinding


class RecipientHandoffCoordinator:
    """Recipient-owned opaque one-use wake delivery and fresh pre_llm_call verifier for H1 handoffs."""

    def __init__(
        self,
        *,
        scope: host_policy.PluginScope,
        owner: str,
        bindings: RecipientBindingRegistry,
        stop_predicate: Callable[[], bool] | None = None,
        scope_checker: Callable[..., host_policy.ScopeCheckResult] | None = None,
        policy_loader: Callable[[], host_policy.PolicyLoadResult] | None = None,
        dispatcher_guard: Callable[[], tuple[bool, str]] | None = None,
        session_context_reader: Callable[
            [], tuple[str | None, str | None, str | None, str | None]
        ]
        | None = None,
        persisted_task_reader: Callable[
            [str, str, str],
            tuple[card_predicate.CardSnapshot, str | None, str | None] | None,
        ]
        | None = None,
        open_board_store: Callable[..., host_store.BoardStore] | None = None,
        held_activity_accessor: Callable[[str], handoff.SQLiteHandoffStore | None]
        | None = None,
        clock: Callable[[], int | float] | None = None,
        adapters: Mapping[str, Any] | None = None,
        max_pending_wakes: int = 256,
    ) -> None:
        self._scope = scope
        self._owner = owner
        self._bindings = bindings
        self._stop_predicate = (lambda: False) if stop_predicate is None else stop_predicate
        self._scope_checker = (
            host_policy.scope_ok if scope_checker is None else scope_checker
        )
        self._policy_loader = (
            (lambda: host_policy.load_policy(scope, at_register=False, check_session=False))
            if policy_loader is None
            else policy_loader
        )
        self._dispatcher_guard = (
            host_board.check_dispatcher_guard
            if dispatcher_guard is None
            else dispatcher_guard
        )
        self._session_context_reader = (
            _default_session_context_reader
            if session_context_reader is None
            else session_context_reader
        )
        self._persisted_task_reader = (
            _default_read_persisted_task
            if persisted_task_reader is None
            else persisted_task_reader
        )
        self._open_board_store = (
            host_store.open_board_store
            if open_board_store is None
            else open_board_store
        )
        self._held_activity_accessor = held_activity_accessor
        self._clock: Callable[[], int | float] = time.time if clock is None else clock
        self._adapters: Mapping[str, Any] | None = adapters
        self._max_pending_wakes = max(1, int(max_pending_wakes))
        self._lock = threading.Lock()
        self._pending_wakes: dict[str, _PendingHandoffWake] = {}
        self._events: list[dict[str, Any]] = []

    @property
    def owner(self) -> str:
        return self._owner

    @property
    def bindings(self) -> RecipientBindingRegistry:
        return self._bindings

    def set_adapters_ref(self, adapters: Mapping[str, Any] | None) -> None:
        self._adapters = adapters

    def is_platform_connected(self, platform: str) -> bool:
        if not _is_raw_nonempty_str(platform):
            return False
        adapters = self._adapters
        if adapters is None:
            return False
        adapter = adapters.get(platform)
        if adapter is None:
            return False
        try:
            return getattr(adapter, "is_connected", False) is True
        except Exception:
            return False

    def clear(self) -> None:
        with self._lock:
            self._pending_wakes.clear()

    def _safe_now(self) -> float | None:
        try:
            raw = self._clock()
        except Exception:
            return None
        if not _is_positive_finite(raw):
            return None
        return float(raw)

    def _persist_producer_outcome(
        self,
        request: watchdog.DeliveryRequest,
        outcome: watchdog.DeliveryOutcome,
        *,
        fallback_now: float | None = None,
    ) -> None:
        now_ts = self._safe_now()
        if now_ts is None:
            now_ts = fallback_now
        host_delivery.persist_h1_producer_outcome(
            request,
            outcome,
            now_ts=now_ts,
            open_board_store=self._open_board_store,
            held_activity_accessor=self._held_activity_accessor,
        )

    def _invalidate_obsolete_generation(
        self,
        *,
        platform: str,
        session_key: str,
        obsolete_session_id: str,
    ) -> int:
        removed_bindings = self._bindings.invalidate_session_generation(
            platform=platform,
            session_key=session_key,
            obsolete_session_id=obsolete_session_id,
        )
        with self._lock:
            stale_markers = [
                marker
                for marker, pending in self._pending_wakes.items()
                if (
                    pending.recipient_id == self._owner
                    and pending.binding.recipient_id == self._owner
                    and pending.binding.platform == platform
                    and pending.binding.session_key == session_key
                    and pending.binding.session_id == obsolete_session_id
                )
            ]
            for marker in stale_markers:
                self._pending_wakes.pop(marker, None)
        return removed_bindings

    def pending_wake_count(self) -> int:
        with self._lock:
            return len(self._pending_wakes)

    def snapshot_events(self) -> tuple[dict[str, Any], ...]:
        with self._lock:
            return tuple(dict(item) for item in self._events)

    def _record_event(
        self,
        event_kind: str,
        reason: str,
        *,
        board_id: str | None = None,
        task_id: str | None = None,
        run_id: int | None = None,
        handoff_id: str | None = None,
        attempt_id: int | None = None,
        attempt_number: int | None = None,
    ) -> None:
        entry = {
            "event": event_kind,
            "reason": reason,
            "owner": self._owner,
            "board": board_id,
            "task": task_id,
            "run": run_id,
            "handoff_id": handoff_id,
            "attempt_id": attempt_id,
            "attempt_number": attempt_number,
        }
        with self._lock:
            self._events.append(entry)
            if len(self._events) > 512:
                del self._events[:-512]

    def _check_scope(self, *, check_session: bool) -> host_policy.ScopeCheckResult:
        try:
            return self._scope_checker(
                self._scope,
                at_register=False,
                check_session=check_session,
            )
        except TypeError:
            return self._scope_checker(self._scope)

    def _verify_persisted_running_card(
        self,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        run_id: int,
        binding: TrustedRecipientBinding,
    ) -> tuple[card_predicate.CardSnapshot | None, str]:
        try:
            persisted = self._persisted_task_reader(board_id, tenant_id, task_id)
        except Exception:
            return (None, "persisted_task_unreadable")
        if persisted is None:
            return (None, "persisted_task_missing")
        snap, created_by, persisted_session_id = persisted
        if (
            not isinstance(snap, card_predicate.CardSnapshot)
            or snap.board_archived
            or snap.board_identity != board_id
            or snap.task.id != task_id
            or snap.task.tenant != tenant_id
            or (snap.tenant is not None and snap.tenant != tenant_id)
        ):
            return (None, "persisted_card_mismatch")
        if snap.task.status != "running" or snap.task.current_run_id != run_id:
            return (None, "persisted_run_changed")
        if not _is_raw_nonempty_str(snap.task.assignee) or snap.task.assignee == self._owner:
            return (None, "persisted_assignee_invalid")
        if created_by != self._owner or created_by != binding.recipient_id:
            return (None, "persisted_creator_mismatch")
        if persisted_session_id != binding.session_id:
            return (None, "persisted_session_mismatch")
        return (snap, "ok")

    def _validate_delivery_preconditions(
        self,
        *,
        board_id: str,
        tenant_id: str,
        task_id: str,
        run_id: int,
        expected_sender: str | None = None,
    ) -> tuple[TrustedRecipientBinding | None, str | None, str]:
        if self._stop_predicate():
            return (None, "driver_stopped", "transient_non_send")
        binding = self._bindings.get(board_id, tenant_id, task_id)
        if (
            binding is None
            or binding.recipient_id != self._owner
            or binding.board_id != board_id
            or binding.tenant_id != tenant_id
            or binding.task_id != task_id
        ):
            return (None, "recipient_binding_missing", "route_unavailable")
        if not watchdog.SAFE_TOKEN_RE.fullmatch(binding.platform):
            return (None, "route_malformed", "route_unavailable")
        if not self.is_platform_connected(binding.platform):
            return (None, "destination_disconnected", "transient_non_send")

        sres = self._check_scope(check_session=False)
        if not sres.ok or sres.owner != self._owner:
            return (None, sres.reason or "scope_failed", "route_unavailable")
        if not _monitor_allowed(self._scope.ctx):
            return (None, "gateway_injection_not_consented", "route_unavailable")

        try:
            guard_ok, guard_reason = self._dispatcher_guard()
        except Exception:
            guard_ok, guard_reason = (False, "dispatcher_guard_error")
        if not guard_ok:
            return (None, guard_reason, "transient_non_send")

        try:
            pol_res = self._policy_loader()
        except Exception:
            pol_res = None
        if (
            pol_res is None
            or not pol_res.ok
            or pol_res.policy is None
            or pol_res.policy.owner != self._owner
        ):
            return (None, "policy_unavailable", "route_unavailable")
        board_entry = pol_res.policy.find_board_entry(board_id, tenant_id)
        if (
            board_entry is None
            or board_entry.board != board_id
            or board_entry.tenant != tenant_id
        ):
            return (None, "policy_board_revoked", "route_unavailable")

        snap, snap_reason = self._verify_persisted_running_card(
            board_id=board_id,
            tenant_id=tenant_id,
            task_id=task_id,
            run_id=run_id,
            binding=binding,
        )
        if snap is None:
            return (None, snap_reason, "route_unavailable")
        if expected_sender is not None and snap.task.assignee != expected_sender:
            return (None, "persisted_sender_mismatch", "route_unavailable")
        if not callable(getattr(self._scope.ctx, "inject_message", None)):
            return (None, "inject_message_unavailable", "route_unavailable")
        return (binding, None, "ok")

    def check_admissibility(self, item: handoff.ReplayedHandoff) -> str | None:
        """Return None if this recipient may admit an attempt for `item`, else a truthful non-send reason."""
        if item.recipient_id != self._owner:
            return "recipient_mismatch"
        binding, reason, _ = self._validate_delivery_preconditions(
            board_id=item.board_id,
            tenant_id=item.tenant_id,
            task_id=item.task_id,
            run_id=item.manual_run_id,
            expected_sender=item.sender_id,
        )
        return None if binding is not None else (reason or "recipient_binding_missing")

    def allow_immediate(self, item: handoff.ReplayedHandoff) -> bool:
        if self._stop_predicate():
            return False
        if item.recipient_id != self._owner:
            return False
        binding = self._bindings.get(item.board_id, item.tenant_id, item.task_id)
        if binding is None:
            return False
        if (
            binding.recipient_id != self._owner
            or binding.board_id != item.board_id
            or binding.tenant_id != item.tenant_id
            or binding.task_id != item.task_id
        ):
            return False
        return self.is_platform_connected(binding.platform)

    def resolve_route(
        self,
        expected_assignee: str,
        board_identity: str,
        tenant: str | None,
        task_id: str,
        run_id: int,
    ) -> watchdog.VerifiedAssigneeRoute | None:
        if self._stop_predicate():
            return None
        if (
            not _is_raw_nonempty_str(expected_assignee)
            or expected_assignee != self._owner
            or not _is_raw_nonempty_str(board_identity)
            or board_identity == "default"
            or not _is_raw_nonempty_str(tenant)
            or not _is_raw_nonempty_str(task_id)
            or type(run_id) is not int
            or run_id <= 0
        ):
            return None
        binding = self._bindings.get(board_identity, tenant, task_id)
        if (
            binding is None
            or binding.recipient_id != self._owner
            or binding.board_id != board_identity
            or binding.tenant_id != tenant
            or binding.task_id != task_id
        ):
            self._record_event(
                "route_unavailable",
                "recipient_binding_missing",
                board_id=board_identity,
                task_id=task_id,
                run_id=run_id,
            )
            return None
        if not watchdog.SAFE_TOKEN_RE.fullmatch(binding.platform):
            return None
        return watchdog.VerifiedAssigneeRoute(
            assignee_id=self._owner,
            route_id=f"recipient-binding:{binding.platform}",
            channel=binding.platform,
            authority_verified=True,
        )

    def deliver(self, request: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
        if request.kind != "h1_reminder":
            return watchdog.DeliveryOutcome(
                status="route_unavailable",
                proven_non_send=True,
                reason="unsupported_delivery_kind",
                live_receipt=False,
            )
        if self._stop_predicate():
            return watchdog.DeliveryOutcome(
                status="transient_non_send",
                proven_non_send=True,
                reason="driver_stopped",
                live_receipt=False,
            )
        if (
            not _is_raw_nonempty_str(request.recipient_id)
            or request.recipient_id != self._owner
            or not _is_raw_nonempty_str(request.board_identity)
            or request.board_identity == "default"
            or not _is_raw_nonempty_str(request.tenant)
            or not _is_raw_nonempty_str(request.task_id)
            or type(request.run_id) is not int
            or request.run_id <= 0
            or not _is_raw_nonempty_str(request.handoff_id)
            or type(request.attempt_id) is not int
            or request.attempt_id <= 0
            or type(request.attempt_number) is not int
            or request.attempt_number <= 0
            or not _is_raw_nonempty_str(request.send_nonce)
        ):
            return watchdog.DeliveryOutcome(
                status="route_unavailable",
                proven_non_send=True,
                reason="invalid_delivery_request",
                live_receipt=False,
            )

        board_id = request.board_identity
        tenant_id = request.tenant
        task_id = request.task_id
        run_id = request.run_id
        handoff_id = request.handoff_id
        attempt_id = request.attempt_id
        attempt_number = request.attempt_number

        binding, pre_reason, pre_status = self._validate_delivery_preconditions(
            board_id=board_id,
            tenant_id=tenant_id,
            task_id=task_id,
            run_id=run_id,
        )
        if binding is None:
            reason = pre_reason or "recipient_binding_missing"
            outcome = watchdog.DeliveryOutcome(
                status=pre_status,
                proven_non_send=True,
                reason=reason,
                live_receipt=False,
            )
            if reason != "driver_stopped" and not self._stop_predicate():
                self._persist_producer_outcome(request, outcome)
            self._record_event(
                "non_send",
                reason,
                board_id=board_id,
                task_id=task_id,
                run_id=run_id,
                handoff_id=handoff_id,
                attempt_id=attempt_id,
                attempt_number=attempt_number,
            )
            return outcome

        raw_now = self._clock()
        if not _is_positive_finite(raw_now):
            return watchdog.DeliveryOutcome(
                status="transient_non_send",
                proven_non_send=True,
                reason="invalid_clock",
                live_receipt=False,
            )

        inject_fn = getattr(self._scope.ctx, "inject_message", None)
        assert callable(inject_fn)

        wake_nonce = secrets.token_hex(16)
        wake_marker = f"{HANDOFF_WAKE_PREFIX}{wake_nonce}"
        wake = _PendingHandoffWake(
            recipient_id=self._owner,
            board_id=board_id,
            tenant_id=tenant_id,
            task_id=task_id,
            run_id=run_id,
            handoff_id=handoff_id,
            attempt_id=attempt_id,
            attempt_number=attempt_number,
            binding=binding,
        )
        binding_invalidated = False
        with self._lock:
            if self._stop_predicate():
                return watchdog.DeliveryOutcome(
                    status="transient_non_send",
                    proven_non_send=True,
                    reason="driver_stopped",
                    live_receipt=False,
                )
            if self._bindings.get(board_id, tenant_id, task_id) != binding:
                binding_invalidated = True
            else:
                while len(self._pending_wakes) >= self._max_pending_wakes:
                    oldest = next(iter(self._pending_wakes))
                    self._pending_wakes.pop(oldest, None)
                self._pending_wakes[wake_marker] = wake

        if binding_invalidated:
            outcome = watchdog.DeliveryOutcome(
                status="route_unavailable",
                proven_non_send=True,
                reason="recipient_binding_missing",
                live_receipt=False,
            )
            if not self._stop_predicate():
                self._persist_producer_outcome(
                    request, outcome, fallback_now=float(raw_now)
                )
            self._record_event(
                "non_send",
                "recipient_binding_missing",
                board_id=board_id,
                task_id=task_id,
                run_id=run_id,
                handoff_id=handoff_id,
                attempt_id=attempt_id,
                attempt_number=attempt_number,
            )
            return outcome

        try:
            accepted = inject_fn(wake_marker, session_key=binding.session_key)
        except Exception as exc:
            with self._lock:
                self._pending_wakes.pop(wake_marker, None)
            reason = f"inject_exception:{type(exc).__name__}"
            outcome = watchdog.DeliveryOutcome(
                status="unknown",
                proven_non_send=False,
                reason=reason,
                live_receipt=False,
            )
            self._persist_producer_outcome(
                request, outcome, fallback_now=float(raw_now)
            )
            self._record_event(
                "submit_unknown",
                reason,
                board_id=board_id,
                task_id=task_id,
                run_id=run_id,
                handoff_id=handoff_id,
                attempt_id=attempt_id,
                attempt_number=attempt_number,
            )
            return outcome

        if accepted is not True:
            with self._lock:
                self._pending_wakes.pop(wake_marker, None)
            reason = "inject_returned_false" if accepted is False else "inject_non_bool"
            outcome = watchdog.DeliveryOutcome(
                status="unknown",
                proven_non_send=False,
                reason=reason,
                live_receipt=False,
            )
            self._persist_producer_outcome(
                request, outcome, fallback_now=float(raw_now)
            )
            self._record_event(
                "submit_unknown",
                reason,
                board_id=board_id,
                task_id=task_id,
                run_id=run_id,
                handoff_id=handoff_id,
                attempt_id=attempt_id,
                attempt_number=attempt_number,
            )
            return outcome

        outcome = watchdog.DeliveryOutcome(
            status="accepted",
            receipt_id=f"handoff-wake:{wake_nonce}",
            send_nonce=request.send_nonce,
            proven_non_send=False,
            reason="recipient_wake_submitted",
            live_receipt=False,
        )
        self._persist_producer_outcome(
            request, outcome, fallback_now=float(raw_now)
        )
        self._record_event(
            "submitted",
            "recipient_wake_submitted",
            board_id=board_id,
            task_id=task_id,
            run_id=run_id,
            handoff_id=handoff_id,
            attempt_id=attempt_id,
            attempt_number=attempt_number,
        )
        return outcome

    def _read_exact_pending_handoff(
        self,
        *,
        wake: _PendingHandoffWake,
        expected_sender: str,
    ) -> handoff.ReplayedHandoff | None:
        held_store = (
            self._held_activity_accessor(wake.board_id)
            if self._held_activity_accessor is not None
            else None
        )
        transient_store: host_store.BoardStore | None = None
        activity_store = held_store
        try:
            if activity_store is None:
                transient_store = self._open_board_store(
                    wake.board_id,
                    open_ledger=False,
                    open_activity=True,
                    open_receiver=False,
                )
                transient_store.check_board_identity()
                activity_store = transient_store.activity_store
            if activity_store is None:
                return None

            task_snap = activity_store.get_task_snapshot(
                board_id=wake.board_id,
                tenant_id=wake.tenant_id,
                task_id=wake.task_id,
            )
            if (
                task_snap is None
                or task_snap.status != "running"
                or task_snap.current_manual_run_id != wake.run_id
                or task_snap.owner_id != expected_sender
                or task_snap.hold_reason
            ):
                return None

            svc = handoff.OfflineHandoffService(
                activity_store,
                _ClockAdapter(self._clock),
            )
            recip_ctx = handoff.PrincipalContext(
                principal_id=self._owner,
                scope=handoff.Scope(
                    board_id=wake.board_id,
                    tenant_id=wake.tenant_id,
                    task_id=wake.task_id,
                    manual_run_id=wake.run_id,
                ),
                persona_id=None,
            )
            replayed = svc.get_handoff(recip_ctx, wake.handoff_id)
            if (
                replayed.acked
                or replayed.handoff_id != wake.handoff_id
                or replayed.board_id != wake.board_id
                or replayed.tenant_id != wake.tenant_id
                or replayed.task_id != wake.task_id
                or replayed.manual_run_id != wake.run_id
                or replayed.recipient_id != self._owner
                or replayed.sender_id != expected_sender
            ):
                return None
            return replayed
        except Exception:
            return None
        finally:
            if transient_store is not None:
                try:
                    transient_store.close()
                except Exception:
                    pass

    def on_pre_llm_call(self, **kwargs: Any) -> dict[str, str] | None:
        user_message = kwargs.get("user_message")
        if type(user_message) is not str or not user_message.startswith(HANDOFF_WAKE_PREFIX):
            return None

        with self._lock:
            wake = self._pending_wakes.pop(user_message, None)
        if wake is None:
            self._record_event("withheld", "unknown_or_replayed_wake")
            return None

        def _withhold(reason: str) -> None:
            self._record_event(
                "withheld",
                reason,
                board_id=wake.board_id,
                task_id=wake.task_id,
                run_id=wake.run_id,
                handoff_id=wake.handoff_id,
                attempt_id=wake.attempt_id,
                attempt_number=wake.attempt_number,
            )

        if self._stop_predicate():
            _withhold("driver_stopped")
            return None

        sres = self._check_scope(check_session=True)
        if (
            not sres.ok
            or sres.owner != self._owner
            or self._owner != wake.recipient_id
            or wake.binding.recipient_id != self._owner
        ):
            _withhold(sres.reason or "scope_failed")
            return None

        if not _monitor_allowed(self._scope.ctx):
            _withhold("gateway_injection_not_consented")
            return None

        try:
            guard_ok, guard_reason = self._dispatcher_guard()
        except Exception:
            guard_ok, guard_reason = (False, "dispatcher_guard_error")
        if not guard_ok:
            _withhold(guard_reason)
            return None

        try:
            pol_res = self._policy_loader()
        except Exception:
            pol_res = None
        if (
            pol_res is None
            or not pol_res.ok
            or pol_res.policy is None
            or pol_res.policy.owner != self._owner
        ):
            _withhold("policy_unavailable")
            return None
        board_entry = pol_res.policy.find_board_entry(wake.board_id, wake.tenant_id)
        if (
            board_entry is None
            or board_entry.board != wake.board_id
            or board_entry.tenant != wake.tenant_id
        ):
            _withhold("policy_board_revoked")
            return None

        try:
            live_key, live_platform, live_session_id, live_profile = (
                self._session_context_reader()
            )
        except Exception:
            _withhold("session_context_error")
            return None
        if (
            not _is_raw_nonempty_str(live_key)
            or not _is_raw_nonempty_str(live_platform)
            or not _is_raw_nonempty_str(live_session_id)
            or not _is_raw_nonempty_str(live_profile)
            or live_profile != self._owner
            or live_key != wake.binding.session_key
            or live_platform != wake.binding.platform
        ):
            _withhold("session_context_mismatch")
            return None

        hook_session_id = kwargs.get("session_id")
        hook_platform = kwargs.get("platform")
        agent = kwargs.get("agent")
        if live_session_id != wake.binding.session_id:
            hook_matches_live = (
                type(hook_session_id) is str
                and hook_session_id == live_session_id
                and type(hook_platform) is str
                and hook_platform == live_platform
                and (
                    agent is None
                    or (
                        getattr(agent, "session_id", None) == live_session_id
                        and getattr(agent, "platform", None) == live_platform
                    )
                )
            )
            if hook_matches_live:
                self._invalidate_obsolete_generation(
                    platform=wake.binding.platform,
                    session_key=wake.binding.session_key,
                    obsolete_session_id=wake.binding.session_id,
                )
                _withhold("session_generation_mismatch")
            else:
                _withhold("session_context_mismatch")
            return None

        if (
            type(hook_session_id) is not str
            or hook_session_id != wake.binding.session_id
            or type(hook_platform) is not str
            or hook_platform != wake.binding.platform
        ):
            _withhold("agent_mismatch")
            return None

        if agent is not None:
            agent_sid = getattr(agent, "session_id", None)
            agent_plat = getattr(agent, "platform", None)
            if (
                type(agent_sid) is not str
                or agent_sid != wake.binding.session_id
                or type(agent_plat) is not str
                or agent_plat != wake.binding.platform
            ):
                _withhold("agent_mismatch")
                return None

        cur_binding = self._bindings.get(wake.board_id, wake.tenant_id, wake.task_id)
        if cur_binding is None or cur_binding != wake.binding:
            _withhold("binding_changed_or_cleared")
            return None

        snap, snap_reason = self._verify_persisted_running_card(
            board_id=wake.board_id,
            tenant_id=wake.tenant_id,
            task_id=wake.task_id,
            run_id=wake.run_id,
            binding=wake.binding,
        )
        if snap is None:
            _withhold(snap_reason)
            return None

        raw_now = self._clock()
        if not _is_positive_finite(raw_now):
            _withhold("invalid_clock")
            return None
        eval_snap = _with_tenant(snap, wake.tenant_id)
        if (
            _extract_hold_reason(
                eval_snap,
                now_ts=float(raw_now),
                approved_scopes=frozenset(pol_res.policy.approved_scopes()),
            )
            is not None
        ):
            _withhold("card_on_hold")
            return None

        assert _is_raw_nonempty_str(snap.task.assignee)
        replayed = self._read_exact_pending_handoff(
            wake=wake,
            expected_sender=snap.task.assignee,
        )
        if replayed is None:
            _withhold("pending_handoff_unavailable")
            return None

        try:
            prompt = watchdog.build_safe_h1_reminder_prompt(
                board_identity=replayed.board_id,
                task_id=replayed.task_id,
                run_id=replayed.manual_run_id,
                handoff_id=replayed.handoff_id,
                recipient_id=replayed.recipient_id,
                report_kind=replayed.report_kind,
                sender_id=replayed.sender_id,
                summary=replayed.summary,
                completed=replayed.completed,
                remaining=replayed.remaining,
                next_action=replayed.next_action,
                artifacts=replayed.artifacts,
            )
        except Exception:
            _withhold("prompt_build_failed")
            return None

        self._record_event(
            "receipt_released",
            "ok",
            board_id=replayed.board_id,
            task_id=replayed.task_id,
            run_id=replayed.manual_run_id,
            handoff_id=replayed.handoff_id,
            attempt_id=wake.attempt_id,
            attempt_number=wake.attempt_number,
        )
        return {"context": prompt}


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
    recipient_bindings: RecipientBindingRegistry | None = None
    recipient_handoff: RecipientHandoffCoordinator | None = None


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
        eval_snap = _with_tenant(snap, tenant)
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
        runtime._enable_deferred_immediate_delivery()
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
        if st is None or getattr(st.board_store, "_closed", False):
            return None
        return st.board_store.activity_store

    def _read_engine_clock() -> int | float:
        if engine_ref:
            return engine_ref[0]._clock()
        return time.time()

    recipient_bindings = RecipientBindingRegistry(
        scope=scope,
        owner=owner,
        stop_predicate=_engine_stopped,
        clock=_read_engine_clock,
    )
    recipient_handoff = RecipientHandoffCoordinator(
        scope=scope,
        owner=owner,
        bindings=recipient_bindings,
        stop_predicate=_engine_stopped,
        held_activity_accessor=_held_activity_for,
        clock=_read_engine_clock,
    )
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
        recipient_handoff=recipient_handoff,
    )
    engine_ref.append(engine)
    driver = HostAsyncDriver(
        engine=engine,
        scope=scope,
        recipient_handoff=recipient_handoff,
    )
    recipient_bindings.set_on_binding_added(driver.notify_recipient_binding)
    recipient_handoff.set_adapters_ref(driver._adapters)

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
        recipient_handoff.set_adapters_ref(driver._adapters)
        if driver.task is not None:
            driver.notify_recipient_binding()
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
        recipient_handoff.clear()
        recipient_bindings.clear()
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
        register_hook("pre_llm_call", recipient_handoff.on_pre_llm_call)
        register_hook("post_llm_call", delivery.on_post_llm_call)
        register_hook("post_tool_call", recipient_bindings.on_post_tool_call)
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
        recipient_bindings=recipient_bindings,
        recipient_handoff=recipient_handoff,
    )
